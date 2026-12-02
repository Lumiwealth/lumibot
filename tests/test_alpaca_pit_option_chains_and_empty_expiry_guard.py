"""TDD tests for point-in-time Alpaca option chains and fast empty-expiry bailout in OptionsHelper.

Covers the production Dec 2 2026 SPY Monday 30-DTE Put Credit Spread failures:
1. AlpacaBacktesting.get_chains() returned unborn mid-week daily expirations (e.g. Wednesday
   30 days out, which SPY only lists ~12-14 days before expiry), causing 30-DTE Monday
   strategies to pick unpriced expirations and skip almost every month.
2. OptionsHelper._walk_strikes() crawled all 126 strikes (21+ API requests at 6 per batch)
   when an expiry had zero priced strikes instead of bailing after probing the liquid ATM zone.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import pandas as pd
import pytz

from lumibot.backtesting.alpaca_backtesting import AlpacaBacktesting
from lumibot.components.options_helper import OptionsHelper
from lumibot.entities import Asset


NY = pytz.timezone("America/New_York")


class _FakeCredentialedOptionBarsClient:
    """Credentialed fake OptionHistoricalDataClient for testing PIT chain probes offline."""

    def __init__(self, first_dates_by_expiry: dict[date, date | None], default_price: float = 5.0):
        self._api_key = "test-alpaca-key"
        self._secret_key = "test-alpaca-secret"
        self.first_dates_by_expiry = dict(first_dates_by_expiry)
        self.default_price = default_price
        self.requests: list[tuple[list[str], datetime, datetime, str]] = []

    def get_option_bars(self, request):
        raw_syms = request.symbol_or_symbols
        syms = [raw_syms] if isinstance(raw_syms, str) else list(raw_syms)
        start = pd.Timestamp(request.start)
        end = pd.Timestamp(request.end)
        if start.tzinfo is None:
            start = start.tz_localize("UTC")
        if end.tzinfo is None:
            end = end.tz_localize("UTC")
        self.requests.append((syms, start.to_pydatetime(), end.to_pydatetime(), str(request.timeframe)))

        rows = []
        for sym in syms:
            # Parse OCC: root + YYMMDD + C/P + 8-digit strike
            tail = sym[-15:]
            exp = datetime.strptime(tail[:6], "%y%m%d").date()
            first_active = self.first_dates_by_expiry.get(exp)
            if first_active is None:
                continue
            first_ts = pd.Timestamp(first_active, tz="UTC")
            if first_ts > end:
                continue
            bar_ts = max(first_ts, start.normalize())
            if bar_ts <= end:
                rows.append(
                    {
                        "symbol": sym,
                        "timestamp": bar_ts,
                        "open": self.default_price,
                        "high": self.default_price + 0.2,
                        "low": max(0.05, self.default_price - 0.2),
                        "close": self.default_price,
                        "volume": 100.0,
                    }
                )
        if not rows:
            df = pd.DataFrame(
                columns=["open", "high", "low", "close", "volume"],
                index=pd.MultiIndex.from_arrays([[], []], names=["symbol", "timestamp"]),
            )
            return SimpleNamespace(df=df)
        df = pd.DataFrame(rows).set_index(["symbol", "timestamp"]).sort_index()
        return SimpleNamespace(df=df)


def _make_pit_source(monkeypatch, tmp_path, contracts_by_month, first_dates_by_expiry, sim_dt):
    from lumibot import constants
    from lumibot.backtesting import alpaca_backtesting as ab_mod

    monkeypatch.setattr(constants, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setattr(ab_mod, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    source = AlpacaBacktesting.__new__(AlpacaBacktesting)
    source.tzinfo = NY
    source._datetime = NY.localize(sim_dt)
    source._data_datetime_start = NY.localize(datetime(2024, 1, 1))
    source._data_datetime_end = NY.localize(datetime(2026, 12, 31))
    source._refresh_cache = False
    source._auto_adjust = True
    source._timestep = "minute"
    source._option_client = _FakeCredentialedOptionBarsClient(first_dates_by_expiry)

    def fake_fetch(symbol, first_exp, last_exp):
        out = []
        for exp, right, strike in contracts_by_month:
            if first_exp <= exp <= last_exp:
                out.append((exp, right, strike, symbol))
        return out

    monkeypatch.setattr(source, "_fetch_option_contracts", fake_fetch)
    monkeypatch.setattr(source, "get_datetime", lambda: source._datetime)
    return source


def _march_2024_contracts():
    rows = []
    expiries = [
        date(2024, 3, 1),   # Fri weekly
        date(2024, 3, 6),   # Wed daily (unborn on Feb 5)
        date(2024, 3, 7),   # Thu daily (unborn on Feb 5)
        date(2024, 3, 8),   # Fri weekly
        date(2024, 3, 15),  # Fri monthly
        date(2024, 3, 28),  # Thu Q1 EOM
    ]
    for exp in expiries:
        for strike in (480.0, 490.0, 495.0, 500.0, 505.0, 510.0):
            rows.append((exp, "PUT", strike))
            rows.append((exp, "CALL", strike))
    return rows


def test_get_chains_excludes_unborn_daily_expirations_using_first_active_dates(monkeypatch, tmp_path):
    first_dates = {
        date(2024, 3, 1): date(2024, 1, 18),
        date(2024, 3, 6): date(2024, 2, 23),
        date(2024, 3, 7): date(2024, 2, 23),
        date(2024, 3, 8): date(2024, 1, 25),
        date(2024, 3, 15): date(2024, 1, 18),
        date(2024, 3, 28): date(2024, 1, 18),
    }
    source = _make_pit_source(
        monkeypatch, tmp_path / "cache", _march_2024_contracts(), first_dates, datetime(2024, 2, 5, 10, 0)
    )

    chains_feb5 = source.get_chains(Asset("SPY"))
    put_expiries_feb5 = sorted(chains_feb5["Chains"]["PUT"].keys())
    assert "2024-03-06" not in put_expiries_feb5
    assert "2024-03-07" not in put_expiries_feb5
    assert "2024-03-08" in put_expiries_feb5
    assert "2024-03-15" in put_expiries_feb5
    assert "2024-03-28" in put_expiries_feb5
    # A 30-DTE Monday lookup (2024-02-05 + 30d = 2024-03-06) must land on 2024-03-08 (Fri)
    first_30d = min(e for e in put_expiries_feb5 if e >= "2024-03-06")
    assert first_30d == "2024-03-08"
    assert len(source._option_client.requests) == 1

    # On Feb 26 (>= Feb 23), those daily expirations are now active and included with 0 extra probes.
    source._datetime = NY.localize(datetime(2024, 2, 26, 10, 0))
    chains_feb26 = source.get_chains(Asset("SPY"))
    put_expiries_feb26 = sorted(chains_feb26["Chains"]["PUT"].keys())
    assert "2024-03-06" in put_expiries_feb26
    assert "2024-03-07" in put_expiries_feb26
    assert len(source._option_client.requests) == 1


def test_get_chains_excludes_unlisted_future_daily_expiry_in_open_month(monkeypatch, tmp_path):
    # Simulates Dec 2026 open month where Dec 16 Wed has 0 bars while Dec 18 Fri & Dec 31 EOM traded.
    today = datetime.now(timezone.utc).date()
    next_month_start = (today.replace(day=1) + timedelta(days=32)).replace(day=1)
    # Pick a Wednesday and a Friday in the open/next month
    wed = next_month_start
    while wed.weekday() != 2:
        wed += timedelta(days=1)
    fri = wed + timedelta(days=2)
    contracts = []
    for exp in (wed, fri):
        for strike in (695.0, 700.0, 705.0):
            contracts.append((exp, "PUT", strike))
            contracts.append((exp, "CALL", strike))

    first_dates = {
        wed: None,  # Not listed yet -> zero bars through today
        fri: today - timedelta(days=20),
    }
    sim_dt = datetime(today.year, today.month, today.day, 10, 0) - timedelta(days=10)
    source = _make_pit_source(monkeypatch, tmp_path / "cache", contracts, first_dates, sim_dt)

    chains = source.get_chains(Asset("SPY"))
    expiries = sorted(chains["Chains"]["PUT"].keys())
    assert wed.isoformat() not in expiries
    assert fri.isoformat() in expiries


def test_get_chains_preserves_sparse_stock_when_probe_returns_no_bars_for_month(monkeypatch, tmp_path):
    first_dates = {
        date(2024, 3, 6): None,
        date(2024, 3, 8): None,
        date(2024, 3, 15): None,
    }
    contracts = [
        (date(2024, 3, 6), "PUT", 50.0),
        (date(2024, 3, 6), "CALL", 50.0),
        (date(2024, 3, 8), "PUT", 50.0),
        (date(2024, 3, 8), "CALL", 50.0),
        (date(2024, 3, 15), "PUT", 50.0),
        (date(2024, 3, 15), "CALL", 50.0),
    ]
    source = _make_pit_source(monkeypatch, tmp_path / "cache", contracts, first_dates, datetime(2024, 2, 5, 10, 0))
    chains = source.get_chains(Asset("ILLIQ"))
    assert sorted(chains["Chains"]["PUT"].keys()) == ["2024-03-06", "2024-03-08", "2024-03-15"]


def test_get_chains_first_dates_shared_across_containers_via_remote_cache(monkeypatch, tmp_path):
    from tests.test_alpaca_shared_history import _shared_remote

    objects = {}
    first_dates = {
        date(2024, 3, 6): date(2024, 2, 23),
        date(2024, 3, 8): date(2024, 1, 25),
    }
    _shared_remote(monkeypatch, tmp_path / "container-a", objects)
    source_a = _make_pit_source(
        monkeypatch, tmp_path / "container-a", _march_2024_contracts(), first_dates, datetime(2024, 2, 5, 10, 0)
    )
    chains_a = source_a.get_chains(Asset("SPY"))
    assert "2024-03-06" not in chains_a["Chains"]["PUT"]
    assert "2024-03-08" in chains_a["Chains"]["PUT"]
    assert len(source_a._option_client.requests) == 1
    assert any("first_dates.json" in k for k in objects)

    _shared_remote(monkeypatch, tmp_path / "container-b", objects)
    source_b = _make_pit_source(
        monkeypatch, tmp_path / "container-b", _march_2024_contracts(), first_dates, datetime(2024, 2, 5, 10, 0)
    )
    chains_b = source_b.get_chains(Asset("SPY"))
    assert "2024-03-06" not in chains_b["Chains"]["PUT"]
    assert "2024-03-08" in chains_b["Chains"]["PUT"]
    assert len(source_b._option_client.requests) == 0


class _DummyEmptyExpiryStrategy:
    def __init__(self, strikes: list[float], priced_deltas: dict[float, float] | None = None):
        self.strikes = strikes
        self.priced_deltas = priced_deltas or {}
        self.prefetch_batches: list[list[float]] = []
        self.delta_calls = 0
        self.is_backtesting = True
        self._dt = NY.localize(datetime(2024, 2, 5, 10, 0))
        self.broker = SimpleNamespace(
            data_source=SimpleNamespace(
                prefetch_option_bars=self._prefetch_option_bars,
            )
        )

    def _prefetch_option_bars(self, assets, **_kwargs):
        self.prefetch_batches.append([float(a.strike) for a in assets])
        return len(assets)

    def get_datetime(self):
        return self._dt

    def get_chains(self, _asset):
        return {
            "Multiplier": 100,
            "Exchange": "SMART",
            "UnderlyingSymbol": "SPY",
            "Chains": {"PUT": {"2024-03-06": list(self.strikes)}, "CALL": {"2024-03-06": list(self.strikes)}},
        }

    def get_last_price(self, asset, **_kwargs):
        if asset.asset_type == Asset.AssetType.OPTION:
            return 2.5 if float(asset.strike) in self.priced_deltas else None
        return 495.0

    def get_quote(self, asset, **_kwargs):
        price = self.get_last_price(asset)
        return SimpleNamespace(bid=price, ask=price, price=price)

    def get_greeks(self, asset, **_kwargs):
        self.delta_calls += 1
        d = self.priced_deltas.get(float(asset.strike))
        return {"delta": d, "implied_volatility": 0.18} if d is not None else None

    def log_message(self, *_args, **_kwargs):
        pass


def test_walk_strikes_bails_early_on_unborn_empty_expiry_instead_of_scanning_all_126_strikes():
    strikes = [float(k) for k in range(325, 600, 2)]  # 138 strikes like SPY
    strat = _DummyEmptyExpiryStrategy(strikes=strikes, priced_deltas={})
    helper = OptionsHelper(strat)

    res = helper.find_strike_for_delta(
        underlying_asset=Asset("SPY"),
        underlying_price=495.0,
        target_delta=-0.30,
        expiry=date(2024, 3, 6),
        right="put",
        chains=strat.get_chains(Asset("SPY")),
    )
    assert res is None
    # Must NOT crawl all 138 strikes in 20+ batches; bounded to target band + ATM band + 1 wide probe (<= 4 batches)
    assert len(strat.prefetch_batches) <= 4, f"Expected <=4 prefetch batches on empty expiry, got {len(strat.prefetch_batches)}"
    total_prefetched = sum(len(b) for b in strat.prefetch_batches)
    assert total_prefetched < len(strikes), f"Should bail early instead of fetching all {len(strikes)} strikes (fetched {total_prefetched})"


def test_walk_strikes_still_finds_target_strike_on_partially_priced_expiry():
    strikes = [float(k) for k in range(325, 600, 2)]
    # Only strikes 471..515 have quotes; target -0.30 delta is at 485.0
    priced = {float(k): max(-0.99, min(-0.01, -0.50 + (495.0 - k) * 0.02)) for k in range(471, 517, 2)}
    strat = _DummyEmptyExpiryStrategy(strikes=strikes, priced_deltas=priced)
    helper = OptionsHelper(strat)

    res = helper.find_strike_for_delta(
        underlying_asset=Asset("SPY"),
        underlying_price=495.0,
        target_delta=-0.30,
        expiry=date(2024, 3, 6),
        right="put",
        chains=strat.get_chains(Asset("SPY")),
    )
    assert res == 485.0
