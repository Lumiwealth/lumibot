"""Batched option scans, batched expiry validation, and batched empty-contract backfill/reach-back.

Regression suite for three Production slowdowns observed on live SPY Wheel and SPY Iron Condor
backtests (Dec 1, 2026):
1. A strategy looping ``for strike in strikes: get_last_price/get_greeks(option)`` triggered
   150-250 sequential 1-contract Alpaca requests per roll, hitting the 180/min rate limit and
   sleeping 45-50 s on every roll. Detecting a 2nd single-contract miss on the same
   ``(symbol, expiration, right)`` batches the remaining listed strikes in 1-2 requests.
2. ``OptionsHelper.get_expiration_on_or_after_date`` probed candidate expiries one contract at
   a time (87 single-contract requests + 41.9 s rate-limit sleep on SPY Iron Condor). Prefetching
   candidate expiry probe strikes together collapses that to 1 batched request.
3. Empty contracts in a batched pick triggered individual ``_backfill_option_frame`` and
   ``_reach_back_for_history`` requests one by one. Batching both keeps every answer bit-identical
   while eliminating per-strike single-contract round-trips.
"""

from datetime import date, datetime

import pandas as pd
from alpaca.data.models import BarSet

from lumibot.components.options_helper import OptionsHelper
from lumibot.entities import Asset
from tests.test_alpaca_backtesting_multitimeframe_unit import _NY_TZ, _alpaca_source


def _opt(strike, expiry=date(2026, 8, 21), right="PUT"):
    return Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=expiry, strike=float(strike), right=right)


class _RecordingOptionClient:
    """In-memory multi-symbol Alpaca option bars client."""

    def __init__(self, rows_by_occ):
        self.rows_by_occ = rows_by_occ
        self.requests = []
        self.windows = []

    def get_option_bars(self, request):
        symbols = request.symbol_or_symbols
        symbols = [symbols] if isinstance(symbols, str) else list(symbols)
        self.requests.append(list(symbols))
        start, end = pd.Timestamp(request.start), pd.Timestamp(request.end)
        start = start.tz_localize("UTC") if start.tzinfo is None else start
        end = end.tz_localize("UTC") if end.tzinfo is None else end
        self.windows.append((tuple(symbols), start, end))
        out = {}
        for sym in symbols:
            bars = [
                dict(t=t, o=o, h=h, l=l, c=c, v=v, n=1, vw=c)
                for (t, o, h, l, c, v) in self.rows_by_occ.get(sym, [])
                if start <= pd.Timestamp(t) <= end
            ]
            if bars:
                out[sym] = bars
        return BarSet(out)


def test_sibling_strike_scan_batches_remaining_strikes_with_identical_prices(monkeypatch, tmp_path):
    """A naive 1-by-1 strike loop after get_chains() auto-batches on the 3rd miss (preserving 2-leg spreads)."""
    expiry = date(2026, 8, 21)
    strikes = [600.0, 605.0, 610.0, 615.0, 620.0, 625.0, 630.0, 635.0]
    rows = {
        "SPY260821P00625000": [("2026-08-04T14:00:00Z", 2.10, 2.20, 2.00, 2.15, 10)],
        "SPY260821P00630000": [("2026-08-04T14:00:00Z", 3.40, 3.50, 3.30, 3.45, 12)],
        "SPY260821P00635000": [("2026-06-20T15:00:00Z", 4.10, 4.20, 4.00, 4.15, 5)],
    }

    # Baseline without loaded chain catalog (strict 1-by-1).
    baseline = _alpaca_source(monkeypatch, tmp_path / "base", start=datetime(2026, 6, 1), end=datetime(2026, 8, 31))
    baseline._option_client = _RecordingOptionClient(rows)
    baseline._datetime = _NY_TZ.localize(datetime(2026, 8, 4, 15, 0))
    expected = [baseline.get_last_price(_opt(s, expiry, "PUT")) for s in strikes]
    assert expected[-3:] == [2.15, 3.45, 4.15]
    assert expected[:5] == [None] * 5

    # With option contract month already in memory (as after get_chains()).
    scanned = _alpaca_source(monkeypatch, tmp_path / "scan", start=datetime(2026, 6, 1), end=datetime(2026, 8, 31))
    scanned._option_client = _RecordingOptionClient(rows)
    scanned._state("_option_contract_months", dict)[("SPY", date(2026, 8, 1))] = [
        (expiry, "PUT", s, "SPY") for s in strikes
    ]
    scanned._datetime = _NY_TZ.localize(datetime(2026, 8, 4, 15, 0))
    got = [scanned.get_last_price(_opt(s, expiry, "PUT")) for s in strikes]
    assert got == expected
    # Misses 1 and 2 load 1 contract each (so 2-leg vertical spreads and Iron Condors never trigger
    # a 150-324 strike dump); miss 3 detects a strike scan and batches the remaining 6 contracts,
    # and repeated empty-contract backfills batch together instead of firing 1 request per strike!
    assert len(scanned._option_client.requests) <= 7, scanned._option_client.requests
    assert any(len(req) >= 5 for req in scanned._option_client.requests), scanned._option_client.requests


def test_batched_prefetch_empty_backfill_and_reach_back_stay_batched(monkeypatch, tmp_path):
    """Empty contracts from a prefetch batch backfill and reach-back in batches, not 1-by-1."""
    expiry = date(2026, 8, 21)
    strikes = [580.0, 585.0, 590.0, 595.0, 600.0, 605.0]
    rows = {
        "SPY260821P00605000": [("2026-05-28T15:00:00Z", 1.50, 1.60, 1.40, 1.55, 3)],
    }

    # Day 1 reach-back (history_before_start=True) across 6 empty contracts.
    source = _alpaca_source(monkeypatch, tmp_path / "reach", start=datetime(2026, 6, 1), end=datetime(2026, 8, 31))
    source._history_before_start = True
    source._option_client = _RecordingOptionClient(rows)
    source._datetime = _NY_TZ.localize(datetime(2026, 6, 1, 15, 0))
    assets = [_opt(s, expiry, "PUT") for s in strikes]
    source.prefetch_option_bars(assets, until=source._datetime)
    prices = [source.get_last_price(a) for a in assets]
    assert prices == [None, None, None, None, None, 1.55]
    # 1 initial prefetch + 1 batched reach-back (not 6 separate single-contract requests!).
    assert len(source._option_client.requests) <= 3, source._option_client.requests


def test_get_expiration_on_or_after_date_prefetches_probe_candidates_in_one_batch():
    """Expiry validation prefetches candidate probe strikes together instead of 1-by-1."""
    prefetch_calls = []

    class _Source:
        IS_BACKTESTING_DATA_SOURCE = True
        option_quote_fallback_allowed = True

        def quotes_have_bid_ask(self, _asset):
            return False

        def prefetch_option_bars(self, assets, until=None):
            prefetch_calls.append([(a.expiration, float(a.strike), str(a.right).upper()) for a in assets])
            return len(assets)

    class _Broker:
        def __init__(self):
            self.data_source = _Source()

    class _Strategy:
        is_backtesting = True

        def __init__(self):
            self.broker = _Broker()
            self.logs = []

        def get_datetime(self):
            return datetime(2026, 10, 16, 10, 0)

        def get_last_price(self, asset):
            if getattr(asset, "asset_type", None) == "option":
                return 3.50 if asset.expiration == date(2026, 11, 20) else None
            return 770.0

        def get_quote(self, asset, **_kwargs):
            from lumibot.entities import Quote

            price = self.get_last_price(asset)
            return Quote(asset=asset, price=price)

        def log_message(self, msg, **_kwargs):
            self.logs.append(msg)

    chains = {
        "Chains": {
            "PUT": {
                "2026-11-16": [615.0, 770.0],
                "2026-11-17": [615.0, 770.0],
                "2026-11-18": [615.0, 770.0],
                "2026-11-19": [615.0, 770.0],
                "2026-11-20": [615.0, 770.0],
            }
        }
    }
    strat = _Strategy()
    helper = OptionsHelper(strat)
    chosen = helper.get_expiration_on_or_after_date(
        date(2026, 11, 15),
        chains,
        "put",
        underlying_asset=Asset("SPY"),
    )
    assert chosen == date(2026, 11, 20)
    assert len(prefetch_calls) == 1, f"Expected 1 batched prefetch call, got {prefetch_calls}"
    assert len(prefetch_calls[0]) >= 5
