"""TDD regression tests for >90-DTE Alpaca historical option chains and OptionsHelper extended chain merging.

Covers two root-cause platform bugs:
1. AlpacaBacktesting._get_option_month_first_dates() probed daily bars starting at
   `month - 90d` (`OPTION_CHAIN_MAX_DAYS`), clamping first active dates of >90-DTE
   expirations (120d/180d/365d/LEAPS) in daily-expiry months and causing
   `_expiration_active_on_date()` to drop valid historical contracts.
2. OptionsHelper.get_expiration_on_or_after_date() fetched extended `refreshed_chains`
   via `_chain_hint` without merging them back into the caller's `chains`, and
   `find_strike_for_delta()` fell back directly to `[spot - 20, spot + 30]` `$1`
   strikes whenever `chains.strikes(expiry, side)` was empty instead of refreshing
   the extended chain for `expiry`.
"""

from __future__ import annotations

import json
import os
from datetime import date, datetime, timedelta
from types import SimpleNamespace

import pandas as pd
import pytz

from lumibot.backtesting.alpaca_backtesting import AlpacaBacktesting
from lumibot.components.options_helper import OptionsHelper
from lumibot.entities import Asset, Chains


NY = pytz.timezone("America/New_York")


class _StrikeAwareFakeOptionBarsClient:
    """Offline fake OptionHistoricalDataClient with per-(expiry, strike) first active dates."""

    def __init__(
        self,
        first_dates_by_expiry: dict[date, date | None],
        first_dates_by_expiry_strike: dict[tuple[date, float], date | None] | None = None,
        default_price: float = 12.0,
    ):
        self._api_key = "test-alpaca-key"
        self._secret_key = "test-alpaca-secret"
        self.first_dates_by_expiry = dict(first_dates_by_expiry)
        self.first_dates_by_expiry_strike = dict(first_dates_by_expiry_strike or {})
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
            tail = sym[-15:]
            exp = datetime.strptime(tail[:6], "%y%m%d").date()
            strike = int(tail[7:]) / 1000.0
            if (exp, strike) in self.first_dates_by_expiry_strike:
                first_active = self.first_dates_by_expiry_strike[(exp, strike)]
            else:
                first_active = self.first_dates_by_expiry.get(exp)
            if first_active is None:
                continue
            first_ts = pd.Timestamp(first_active, tz="UTC")
            if first_ts > end:
                continue
            bar_ts = max(first_ts, start.normalize())
            # Simulate weekend shift: if bar_ts falls on Sat/Sun, first trade prints Monday.
            while bar_ts.weekday() >= 5:
                bar_ts += pd.Timedelta(days=1)
            if bar_ts <= end:
                rows.append(
                    {
                        "symbol": sym,
                        "timestamp": bar_ts,
                        "open": self.default_price,
                        "high": self.default_price + 0.5,
                        "low": max(0.05, self.default_price - 0.5),
                        "close": self.default_price,
                        "volume": 50.0,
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


def _make_source(
    monkeypatch,
    tmp_path,
    contracts_by_month,
    first_dates_by_expiry,
    sim_dt: datetime,
    *,
    first_dates_by_expiry_strike=None,
):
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
    source._option_client = _StrikeAwareFakeOptionBarsClient(
        first_dates_by_expiry,
        first_dates_by_expiry_strike=first_dates_by_expiry_strike,
    )

    def fake_fetch(symbol, first_exp, last_exp):
        out = []
        for exp, right, strike in contracts_by_month:
            if first_exp <= exp <= last_exp:
                out.append((exp, right, strike, symbol))
        return out

    monkeypatch.setattr(source, "_fetch_option_contracts", fake_fetch)
    monkeypatch.setattr(source, "get_datetime", lambda: source._datetime)
    return source


def _sept_2025_daily_chain_contracts(strikes=(400.0, 450.0, 500.0, 560.0)):
    expiries = [
        date(2025, 9, 5),   # Fri weekly
        date(2025, 9, 10),  # Wed daily
        date(2025, 9, 11),  # Thu daily
        date(2025, 9, 12),  # Fri weekly
        date(2025, 9, 19),  # 3rd Friday monthly (listed ~1y+ earlier)
        date(2025, 9, 30),  # Tue EOM quarterly (listed ~9m earlier)
    ]
    rows = []
    for exp in expiries:
        for strike in strikes:
            rows.append((exp, "CALL", strike))
            rows.append((exp, "PUT", strike))
    return rows


def test_alpaca_get_chains_preserves_180d_and_365d_monthly_expirations_in_daily_chain_month(
    monkeypatch, tmp_path
):
    first_dates = {
        date(2025, 9, 5): date(2025, 7, 25),
        date(2025, 9, 10): date(2025, 8, 27),
        date(2025, 9, 11): date(2025, 8, 28),
        date(2025, 9, 12): date(2025, 8, 1),
        date(2025, 9, 19): date(2024, 9, 20),  # 364 DTE monthly
        date(2025, 9, 30): date(2024, 12, 20),  # 284 DTE quarterly
    }
    source = _make_source(
        monkeypatch,
        tmp_path / "cache",
        _sept_2025_daily_chain_contracts(),
        first_dates,
        datetime(2025, 3, 15, 10, 0),
    )
    source._chain_constraints = {
        "min_expiration_date": date(2025, 9, 1),
        "max_expiration_date": date(2025, 10, 15),
    }

    chains_mar = source.get_chains(Asset("QQQ"))
    call_expiries = sorted(chains_mar["Chains"]["CALL"].keys())
    put_expiries = sorted(chains_mar["Chains"]["PUT"].keys())
    assert call_expiries == ["2025-09-19", "2025-09-30"]
    assert put_expiries == ["2025-09-19", "2025-09-30"]
    assert len(source._option_client.requests) == 1

    # On 2024-10-15 (~339 DTE): monthly (listed 2024-09-20) is active, quarterly (listed 2024-12-20) is not yet.
    source._datetime = NY.localize(datetime(2024, 10, 15, 10, 0))
    chains_oct = source.get_chains(Asset("QQQ"))
    assert sorted(chains_oct["Chains"]["CALL"].keys()) == ["2025-09-19"]
    assert len(source._option_client.requests) == 1


def test_alpaca_get_chains_preserves_leaps_older_than_probe_window_via_left_censoring(
    monkeypatch, tmp_path
):
    expiries = [
        date(2026, 6, 5),
        date(2026, 6, 10),
        date(2026, 6, 11),
        date(2026, 6, 12),
        date(2026, 6, 19),  # LEAPS active since 2024-06-20 (>365d before 2026-06-01)
        date(2026, 6, 30),
    ]
    contracts = [
        (exp, side, strike)
        for exp in expiries
        for side in ("CALL", "PUT")
        for strike in (450.0, 500.0, 550.0)
    ]
    first_dates = {
        date(2026, 6, 5): date(2026, 4, 24),
        date(2026, 6, 10): date(2026, 5, 27),
        date(2026, 6, 11): date(2026, 5, 28),
        date(2026, 6, 12): date(2026, 5, 1),
        date(2026, 6, 19): date(2024, 6, 20),
        date(2026, 6, 30): date(2025, 9, 30),
    }
    source = _make_source(
        monkeypatch,
        tmp_path / "cache",
        contracts,
        first_dates,
        datetime(2024, 12, 15, 10, 0),  # ~551 DTE, before a 365-day probe_start
    )
    source._chain_constraints = {
        "min_expiration_date": date(2026, 6, 1),
        "max_expiration_date": date(2026, 7, 15),
    }

    chains = source.get_chains(Asset("SPY"))
    assert sorted(chains["Chains"]["CALL"].keys()) == ["2026-06-19"]
    assert sorted(chains["Chains"]["PUT"].keys()) == ["2026-06-19"]


def test_alpaca_reprobes_stale_90d_first_dates_cache_and_handles_legacy_left_censored_meta(
    monkeypatch, tmp_path
):
    # Direct unit test on legacy 90-day metadata left-censoring
    legacy_meta = {
        "v": 1,
        "probed": True,
        "has_any_bars": True,
        "probe_start": "2025-06-03",
        "probe_end": "2025-09-30",
        "first_dates": {
            "2025-09-19": "2025-06-03",  # clamped to probe_start
            "2025-09-10": "2025-08-27",  # genuinely born inside probe window
        },
    }
    assert AlpacaBacktesting._expiration_active_on_date(date(2025, 9, 19), date(2025, 3, 15), legacy_meta) is True
    assert AlpacaBacktesting._expiration_active_on_date(date(2025, 9, 10), date(2025, 3, 15), legacy_meta) is False

    # Stale 90-day cache file on disk must be refreshed to recover true >90-DTE first dates
    first_dates = {
        date(2025, 9, 5): date(2025, 7, 25),
        date(2025, 9, 10): date(2025, 8, 27),
        date(2025, 9, 11): date(2025, 8, 28),
        date(2025, 9, 12): date(2025, 8, 1),
        date(2025, 9, 19): date(2024, 9, 20),
        date(2025, 9, 30): date(2025, 4, 15),  # listed after 2025-03-15, before 2025-06-03
    }
    source = _make_source(
        monkeypatch,
        tmp_path / "cache",
        _sept_2025_daily_chain_contracts(),
        first_dates,
        datetime(2025, 3, 15, 10, 0),
    )
    cache_path = source._option_month_first_dates_file("QQQ", date(2025, 9, 1))
    os.makedirs(os.path.dirname(cache_path), exist_ok=True)
    with open(cache_path, "w", encoding="utf-8") as handle:
        json.dump(
            {
                "v": 1,
                "probed": True,
                "has_any_bars": True,
                "probe_start": "2025-06-03",
                "probe_end": "2025-09-30",
                "first_dates": {
                    "2025-09-19": "2025-06-03",
                    "2025-09-30": "2025-06-03",
                },
            },
            handle,
        )

    source._chain_constraints = {
        "min_expiration_date": date(2025, 9, 1),
        "max_expiration_date": date(2025, 10, 15),
    }
    chains_mar = source.get_chains(Asset("QQQ"))
    assert sorted(chains_mar["Chains"]["CALL"].keys()) == ["2025-09-19"]
    assert len(source._option_client.requests) == 1

    # On 2025-05-01, 2025-09-30 (first active 2025-04-15) is now active with 0 extra requests.
    source._datetime = NY.localize(datetime(2025, 5, 1, 10, 0))
    chains_may = source.get_chains(Asset("QQQ"))
    assert sorted(chains_may["Chains"]["CALL"].keys()) == ["2025-09-19", "2025-09-30"]
    assert len(source._option_client.requests) == 1


def test_alpaca_chain_probe_includes_far_dated_atm_strike_when_underlying_moved(
    monkeypatch, tmp_path
):
    # Underlying rallied from $400 in Mar 2025 to $560 in Aug/Sep 2025.
    # For 2025-09-19 monthly, $400 traded since Sep 2024, while $560 was only listed Jul 2025.
    first_dates = {
        date(2025, 9, 5): date(2025, 7, 25),
        date(2025, 9, 10): date(2025, 8, 27),
        date(2025, 9, 11): date(2025, 8, 28),
        date(2025, 9, 12): date(2025, 8, 1),
        date(2025, 9, 19): date(2025, 7, 10),  # late default for high strikes
        date(2025, 9, 30): date(2025, 7, 10),
    }
    by_strike = {
        (date(2025, 9, 19), 400.0): date(2024, 9, 20),
        (date(2025, 9, 19), 560.0): date(2025, 7, 10),
    }
    source = _make_source(
        monkeypatch,
        tmp_path / "cache",
        _sept_2025_daily_chain_contracts(strikes=(400.0, 480.0, 560.0)),
        first_dates,
        datetime(2025, 3, 15, 10, 0),
        first_dates_by_expiry_strike=by_strike,
    )
    idx = pd.DatetimeIndex(
        [
            pd.Timestamp("2025-03-15 20:00:00+00:00"),
            pd.Timestamp("2025-08-29 20:00:00+00:00"),
            pd.Timestamp("2025-09-19 20:00:00+00:00"),
        ]
    )
    source._data_store = {"QQQ-day": pd.DataFrame({"close": [400.0, 560.0, 565.0]}, index=idx)}
    source._chain_constraints = {
        "min_expiration_date": date(2025, 9, 1),
        "max_expiration_date": date(2025, 10, 15),
    }

    chains = source.get_chains(Asset("QQQ"))
    assert "2025-09-19" in chains["Chains"]["CALL"]
    assert "2025-09-10" not in chains["Chains"]["CALL"]
    # Keep probe compact: <= 4 symbols per expiration -> 1 request for the month.
    assert len(source._option_client.requests) == 1
    assert len(source._option_client.requests[0][0]) <= 24


class _LongDteChainStrategy:
    """Fake strategy whose default get_chains() returns <=90d expiries, and extended chains with _chain_hint."""

    def __init__(self, *, spot: float = 500.0, extended_strikes: list[float] | None = None):
        self.is_backtesting = True
        self.sleeptime = "1D"
        self.spot = spot
        self._dt = NY.localize(datetime(2025, 3, 17, 10, 0))
        self.extended_strikes = (
            list(extended_strikes)
            if extended_strikes is not None
            else [float(k) for k in range(380, 625, 5)]
        )
        self.data_source = SimpleNamespace(IS_BACKTESTING_DATA_SOURCE=True, _timestep="day")
        self.broker = SimpleNamespace(IS_BACKTESTING_BROKER=True, data_source=self.data_source)
        self.get_chains_calls: list[dict | None] = []
        self.probed_strikes: list[tuple[date, str, float]] = []
        self.delta_map: dict[tuple[str, float], float] = {}

    def get_datetime(self):
        return self._dt

    def get_last_price(self, asset, **_kwargs):
        if getattr(asset, "asset_type", None) == Asset.AssetType.OPTION:
            key = (str(asset.right).upper(), float(asset.strike))
            if key in self.delta_map:
                return 25.0
            if float(asset.strike) in self.extended_strikes:
                return 25.0
            return None
        return self.spot

    def get_quote(self, asset, **_kwargs):
        price = self.get_last_price(asset)
        return SimpleNamespace(bid=price, ask=price, price=price)

    def get_greeks(self, asset, **_kwargs):
        right_u = str(asset.right).upper()
        strike_f = float(asset.strike)
        self.probed_strikes.append((asset.expiration, right_u, strike_f))
        if (right_u, strike_f) in self.delta_map:
            return {"delta": self.delta_map[(right_u, strike_f)], "implied_volatility": 0.25}
        return None

    def get_chains(self, asset):
        constraints = getattr(self.data_source, "_chain_constraints", None)
        self.get_chains_calls.append(dict(constraints) if isinstance(constraints, dict) else None)
        min_exp = constraints.get("min_expiration_date") if isinstance(constraints, dict) else None
        if min_exp is not None and min_exp >= date(2025, 9, 1):
            return Chains(
                {
                    "Multiplier": 100,
                    "Exchange": "SMART",
                    "UnderlyingSymbol": asset.symbol,
                    "Chains": {
                        "CALL": {"2025-09-19": list(self.extended_strikes)},
                        "PUT": {"2025-09-19": list(self.extended_strikes)},
                    },
                }
            )
        return Chains(
            {
                "Multiplier": 100,
                "Exchange": "SMART",
                "UnderlyingSymbol": asset.symbol,
                "Chains": {
                    "CALL": {
                        "2025-04-18": [490.0, 500.0, 510.0],
                        "2025-05-16": [490.0, 500.0, 510.0],
                    },
                    "PUT": {
                        "2025-04-18": [490.0, 500.0, 510.0],
                        "2025-05-16": [490.0, 500.0, 510.0],
                    },
                },
            }
        )

    def log_message(self, *_args, **_kwargs):
        pass


def test_get_expiration_on_or_after_date_merges_refreshed_chains_in_place():
    strat = _LongDteChainStrategy()
    helper = OptionsHelper(strat)
    underlying = Asset("QQQ")

    chains = strat.get_chains(underlying)
    assert chains.strikes(date(2025, 9, 19), "CALL") == []

    exp = helper.get_expiration_on_or_after_date(
        date(2025, 9, 11),
        chains,
        "call",
        underlying_asset=underlying,
    )
    assert exp == date(2025, 9, 19)
    # Caller's Chains object must now contain the extended expiry on BOTH sides while keeping near dates.
    assert chains.strikes(exp, "CALL") == strat.extended_strikes
    assert chains.strikes(exp, "PUT") == strat.extended_strikes
    assert chains.strikes(date(2025, 4, 18), "CALL") == [490.0, 500.0, 510.0]

    # Plain dict chains must also be merged in place.
    plain_chains = {
        "Multiplier": 100,
        "Exchange": "SMART",
        "UnderlyingSymbol": "QQQ",
        "Chains": {
            "CALL": {"2025-04-18": [490.0, 500.0, 510.0]},
            "PUT": {"2025-04-18": [490.0, 500.0, 510.0]},
        },
    }
    exp_plain = helper.get_expiration_on_or_after_date(
        date(2025, 9, 11),
        plain_chains,
        "call",
        underlying_asset=underlying,
    )
    assert exp_plain == date(2025, 9, 19)
    assert plain_chains["Chains"]["CALL"]["2025-09-19"] == strat.extended_strikes
    assert plain_chains["Chains"]["PUT"]["2025-09-19"] == strat.extended_strikes

    # Day 2 with a fresh 90-day Chains object (same fingerprint hitting horizon cache) must STILL
    # merge the extended expiry into the caller's new Chains object.
    strat._dt = NY.localize(datetime(2025, 3, 18, 10, 0))
    chains_day2 = strat.get_chains(underlying)
    assert chains_day2.strikes(date(2025, 9, 19), "CALL") == []
    exp_day2 = helper.get_expiration_on_or_after_date(
        date(2025, 9, 12),
        chains_day2,
        "call",
        underlying_asset=underlying,
    )
    assert exp_day2 == date(2025, 9, 19)
    assert chains_day2.strikes(exp_day2, "CALL") == strat.extended_strikes
    assert chains_day2.strikes(exp_day2, "PUT") == strat.extended_strikes


def test_find_strike_for_delta_refreshes_extended_chain_when_expiry_missing_from_passed_chains():
    strikes = [float(k) for k in range(400, 605, 5)]  # $5-wide listed strikes
    strat = _LongDteChainStrategy(spot=500.0, extended_strikes=strikes)
    # Realistic monotonic call/put deltas across 400..600 (0.80 call is at $430, -0.25 put is at $450)
    for k in strikes:
        # Linear monotone approximation centered at 500 (delta 0.50 at 500, 0.80 at 430, 0.25 put at 450)
        call_d = max(0.02, min(0.98, 0.50 + (500.0 - k) * (0.30 / 70.0)))
        put_d = call_d - 1.0
        strat.delta_map[("CALL", k)] = round(call_d, 4)
        strat.delta_map[("PUT", k)] = round(put_d, 4)

    helper = OptionsHelper(strat)
    underlying = Asset("QQQ")
    short_chains = strat.get_chains(underlying)  # Only has 2025-04-18 and 2025-05-16
    assert short_chains.strikes(date(2025, 9, 19), "CALL") == []

    # 0.80 delta call is at $430 (far below the [spot-20, spot+30] = [480, 530] fallback grid!)
    call_strike = helper.find_strike_for_delta(
        underlying_asset=underlying,
        underlying_price=500.0,
        target_delta=0.80,
        expiry=date(2025, 9, 19),
        right="call",
        chains=short_chains,
    )
    assert call_strike == 430.0
    # Must never have probed unlisted $1 strikes (all listed strikes are multiples of $5)
    assert all(s % 5.0 == 0.0 for _, _, s in strat.probed_strikes)
    assert short_chains.strikes(date(2025, 9, 19), "CALL") == strikes

    # -0.25 delta put is at $440/$445 (also below $480!)
    strat.probed_strikes.clear()
    put_strike = helper.find_strike_for_delta(
        underlying_asset=underlying,
        underlying_price=500.0,
        target_delta=-0.25,
        expiry=date(2025, 9, 19),
        right="put",
        chains=short_chains,
    )
    assert put_strike in (440.0, 445.0)
    assert all(s % 5.0 == 0.0 for _, _, s in strat.probed_strikes)


def test_find_strike_for_delta_still_falls_back_when_provider_has_no_extended_chain():
    strat = _LongDteChainStrategy(spot=100.0, extended_strikes=[])
    strat.get_chains = lambda _asset: {}
    for k in range(80, 131):
        call_d = max(0.05, min(0.95, 0.50 + (100.0 - k) * 0.02))
        strat.delta_map[("CALL", float(k))] = round(call_d, 4)

    helper = OptionsHelper(strat)
    empty_chains = Chains({"Chains": {"CALL": {}, "PUT": {}}})
    strike = helper.find_strike_for_delta(
        underlying_asset=Asset("NOCHAIN"),
        underlying_price=100.0,
        target_delta=0.30,
        expiry=date(2025, 9, 19),
        right="call",
        chains=empty_chains,
    )
    assert strike == 110.0
