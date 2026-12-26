"""Comprehensive offline unit tests for black_scholes, yahoo_helper, and polygon_helper."""

import os
import pickle
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pandas_market_calendars as mcal
import pytest
from massive.exceptions import AuthError, BadResponse
from scipy.stats import norm
from urllib3.exceptions import MaxRetryError

from lumibot.constants import LUMIBOT_DEFAULT_PYTZ
from lumibot.entities import Asset
from lumibot.tools import black_scholes, polygon_helper, yahoo_helper
from lumibot.tools.yahoo_helper import INFO_DATA, YahooHelper, _YahooData, _cache_file_name


# =============================================================================
# PART 1: lumibot/tools/black_scholes.py
# =============================================================================


class TestBlackScholesFastNormAndHelpers:
    def test_fast_norm_scalar_array_special_and_fallback(self, monkeypatch):
        fn = black_scholes._FastNorm()
        for val in (-2.5, 0.0, 1.25, np.float64(0.75)):
            assert fn.cdf(val) == pytest.approx(norm.cdf(val), rel=1e-12)
            assert fn.pdf(val) == pytest.approx(norm.pdf(val), rel=1e-12)

        # Special values & non-float inputs go through scipy fallback
        assert fn.cdf(0) == pytest.approx(0.5)
        assert np.allclose(fn.cdf(np.array([-1.0, 0.0, 1.0])), norm.cdf([-1.0, 0.0, 1.0]))
        assert fn.pdf(np.inf) == 0.0
        assert fn.pdf(-np.inf) == 0.0
        assert np.isnan(fn.pdf(np.nan))
        assert fn.pdf(0) == pytest.approx(norm.pdf(0))
        assert np.allclose(fn.pdf(np.array([0.0, 1.0])), norm.pdf([0.0, 1.0]))

        # When ndtr is None, cdf falls back to scipy.stats.norm.cdf
        monkeypatch.setattr(black_scholes, "ndtr", None)
        assert fn.cdf(1.0) == pytest.approx(norm.cdf(1.0))

    def test_bs_call_put_matches_bs_and_handles_edge_cases(self):
        args = [100.0, 105.0, 5.0, 30]
        c_fast, p_fast = black_scholes._bs_call_put(args, 25.0)
        bs_obj = black_scholes.BS(args, volatility=25.0, performance=True)
        assert c_fast == pytest.approx(bs_obj.callPrice, rel=1e-12)
        assert p_fast == pytest.approx(bs_obj.putPrice, rel=1e-12)

        # vol == 0 -> ZeroDivisionError caught internally (d1 = 0)
        c0, p0 = black_scholes._bs_call_put(args, 0.0)
        assert np.isfinite(c0) and np.isfinite(p0)

        # strike == 0 -> raises ZeroDivisionError
        with pytest.raises(ZeroDivisionError, match="strike price cannot be zero"):
            black_scholes._bs_call_put([100.0, 0.0, 5.0, 30], 20.0)

    def test_implied_volatility_bs_scalar_all_branches(self):
        args = [100.0, 100.0, 5.0, 60]
        bs_ref = black_scholes.BS(args, volatility=30.0, performance=True)

        iv_call = black_scholes._implied_volatility_bs(args, callPrice=round(bs_ref.callPrice, 4))
        assert iv_call == pytest.approx(30.0, abs=0.05)

        iv_put = black_scholes._implied_volatility_bs(args, putPrice=round(bs_ref.putPrice, 4))
        assert iv_put == pytest.approx(30.0, abs=0.05)

        # High cap exceeded -> returns high
        assert black_scholes._implied_volatility_bs(args, callPrice=99.9, high=50.0) == 50.0
        assert black_scholes._implied_volatility_bs(args, putPrice=99.9, high=50.0) == 50.0

        # Below discounted intrinsic value -> returns 0.001
        assert black_scholes._implied_volatility_bs([120.0, 100.0, 5.0, 30], callPrice=10.0) == 0.001
        assert black_scholes._implied_volatility_bs([80.0, 100.0, 5.0, 30], putPrice=10.0) == 0.001

        # Strike == 0 -> raises ZeroDivisionError
        with pytest.raises(ZeroDivisionError, match="strike price cannot be zero"):
            black_scholes._implied_volatility_bs([100.0, 0.0, 5.0, 30], callPrice=5.0)

        # Both callPrice and putPrice passed -> uses putPrice branch
        iv_both = black_scholes._implied_volatility_bs(
            args,
            callPrice=round(bs_ref.callPrice, 4),
            putPrice=round(bs_ref.putPrice, 4),
        )
        assert iv_both == pytest.approx(30.0, abs=0.05)

        # days == 0 triggers ZeroDivisionError inside loop and mid == previous break
        iv_zero_days = black_scholes._implied_volatility_bs([100.0, 100.0, 5.0, 0], callPrice=0.0001, high=10.0, low=0.0)
        assert iv_zero_days == pytest.approx(10.0, abs=1e-4)

        # Tiny ATM price with large underlying avoids scientific notation and drives mid < 0.00001 clamp & mid == previous break
        iv_tiny = black_scholes._implied_volatility_bs([100000.0, 100000.0, 0.0, 365], callPrice=0.001, high=0.000018, low=0.0)
        assert iv_tiny == pytest.approx(0.00001)

    def test_bs_iv_and_greeks_call_put_and_edge_cases(self, monkeypatch):
        args = [100.0, 102.0, 4.5, 45]
        ref = black_scholes.BS(args, volatility=28.0)

        call_res = black_scholes.bs_iv_and_greeks(100.0, 102.0, 4.5, 45, ref.callPrice, is_call=True)
        assert call_res is not None
        assert call_res["implied_volatility"] == pytest.approx(28.0, abs=0.05)
        assert call_res["delta"] == pytest.approx(ref.callDelta, abs=1e-3)
        assert call_res["gamma"] == pytest.approx(ref.gamma, abs=1e-4)
        assert call_res["vega"] == pytest.approx(ref.vega, abs=1e-3)
        assert call_res["theta"] == pytest.approx(ref.callTheta, abs=1e-3)
        assert call_res["pv_dividend"] is None

        put_res = black_scholes.bs_iv_and_greeks(100.0, 102.0, 4.5, 45, ref.putPrice, is_call=False)
        assert put_res is not None
        assert put_res["implied_volatility"] == pytest.approx(28.0, abs=0.05)
        assert put_res["delta"] == pytest.approx(ref.putDelta, abs=1e-3)
        assert put_res["theta"] == pytest.approx(ref.putTheta, abs=1e-3)

        # Edge cases returning None
        assert black_scholes.bs_iv_and_greeks(100.0, 0.0, 4.5, 45, 5.0, True) is None
        assert black_scholes.bs_iv_and_greeks(0.0, 100.0, 4.5, 45, 5.0, True) is None
        assert black_scholes.bs_iv_and_greeks(100.0, 100.0, 4.5, 0.0, 5.0, True) is None
        assert black_scholes.bs_iv_and_greeks(100.0, 100.0, 4.5, 45, 0.0, True) is None

        # _implied_volatility_bs returns 0 -> returns None
        monkeypatch.setattr(black_scholes, "_implied_volatility_bs", lambda *a, **k: 0.0)
        assert black_scholes.bs_iv_and_greeks(100.0, 100.0, 4.5, 45, 5.0, True) is None

        # Underflowing IV triggers ZeroDivisionError on d1 -> d1 = 0.0
        monkeypatch.setattr(black_scholes, "_implied_volatility_bs", lambda *a, **k: 1e-322)
        res_tiny = black_scholes.bs_iv_and_greeks(100.0, 100.0, 4.5, 1.0, 5.0, True)
        assert res_tiny is not None and res_tiny["vega"] == 0.0

        # ndtr is None -> returns None
        monkeypatch.setattr(black_scholes, "ndtr", None)
        assert black_scholes.bs_iv_and_greeks(100.0, 100.0, 4.5, 45, 5.0, True) is None

    def test_implied_volatility_bs_many_matches_scalar_and_edge_cases(self):
        ref_call = black_scholes.BS([100.0, 100.0, 5.0, 30], volatility=25.0).callPrice
        ref_put = black_scholes.BS([100.0, 105.0, 5.0, 60], volatility=35.0).putPrice

        und = [100.0, 100.0, 100.0, 120.0, 80.0, 100.0, 100.0]
        k = [100.0, 105.0, 100.0, 100.0, 100.0, 100.0, 100.0]
        r = [5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0]
        d = [30.0, 60.0, 30.0, 30.0, 30.0, 30.0, 0.0]
        p = [round(ref_call, 4), round(ref_put, 3), 99.9, 10.0, 10.0, 1e-5, 0.5]
        is_call = [True, False, True, True, False, True, True]

        out = black_scholes.implied_volatility_bs_many(und, k, r, d, p, is_call, high=50.0, low=0.0)
        assert out[0] == pytest.approx(
            black_scholes._implied_volatility_bs([100.0, 100.0, 5.0, 30.0], callPrice=p[0], high=50.0),
            rel=1e-12,
        )
        assert out[1] == pytest.approx(
            black_scholes._implied_volatility_bs([100.0, 105.0, 5.0, 60.0], putPrice=p[1], high=50.0),
            rel=1e-12,
        )
        assert out[2] == 50.0  # capped high
        assert out[3] == 0.001  # deep ITM call
        assert out[4] == 0.001  # deep ITM put
        assert np.isnan(out[5])  # scientific notation "1e-05" unparsable
        assert out[6] == 50.0  # days=0 capped

        # All elements done before loop -> active.any() is False immediately
        out_done = black_scholes.implied_volatility_bs_many([120.0], [100.0], [5.0], [30.0], [10.0], [True])
        assert out_done[0] == 0.001

        # Tiny ATM price triggers mid < 0.00001 and stopped = active & (m == previous)
        out_tiny = black_scholes.implied_volatility_bs_many(
            [100000.0], [100000.0], [0.0], [365.0], [0.001], [True], high=0.000018, low=0.0
        )
        assert out_tiny[0] == pytest.approx(0.00001)

    def test_resolve_model_and_generic_implied_volatility(self, monkeypatch):
        assert black_scholes._resolve_pricing_model("BS") is black_scholes.BS
        assert black_scholes._resolve_pricing_model("GK") is black_scholes.GK
        assert black_scholes._resolve_pricing_model("Me") is black_scholes.Me
        with pytest.raises(ValueError, match="Unsupported pricing model"):
            black_scholes._resolve_pricing_model("Unknown")

        # Fast BS path
        bs_args = [100.0, 100.0, 5.0, 30]
        bs_ref = black_scholes.BS(bs_args, volatility=25.0)
        assert black_scholes.impliedVolatility("BS", bs_args, callPrice=round(bs_ref.callPrice, 3)) == pytest.approx(25.0, abs=0.1)

        # Force generic loop by setting ndtr = None
        monkeypatch.setattr(black_scholes, "ndtr", None)
        assert black_scholes.impliedVolatility("BS", bs_args, callPrice=round(bs_ref.callPrice, 3)) == pytest.approx(25.0, abs=0.1)
        assert black_scholes.impliedVolatility("BS", bs_args, putPrice=round(bs_ref.putPrice, 3)) == pytest.approx(25.0, abs=0.1)
        assert black_scholes.impliedVolatility("BS", bs_args, callPrice=99.0, high=40.0) == 40.0
        assert black_scholes.impliedVolatility("BS", [120.0, 100.0, 5.0, 30], callPrice=10.0) == 0.001
        assert black_scholes.impliedVolatility("BS", bs_args, putPrice=99.0, high=40.0) == 40.0
        assert black_scholes.impliedVolatility("BS", [80.0, 100.0, 5.0, 30], putPrice=10.0) == 0.001
        # Trigger mid < 0.00001 clamp in generic loop (converges on iteration 1 to round(0.003989, 3) == 0.004)
        iv_clamp = black_scholes.impliedVolatility(
            "BS", [100000.0, 100000.0, 0.0, 365], callPrice=0.004, high=0.000018, low=0.0
        )
        assert iv_clamp == pytest.approx(0.00001)


class TestOptionPricingModels:
    def test_bs_model_all_paths(self):
        # Empty init (no vol/price)
        empty = black_scholes.BS([100, 100, 5, 30])
        assert empty.callPrice is None

        # Normal pricing + Greeks + performance mode
        bs = black_scholes.BS([100, 100, 5, 30], volatility=20)
        bs_perf = black_scholes.BS([100, 100, 5, 30], volatility=20, performance=True)
        assert bs.callPrice == pytest.approx(bs_perf.callPrice)
        assert bs.putPrice == pytest.approx(bs_perf.putPrice)
        assert bs_perf.callDelta is None
        assert 0.5 < bs.callDelta < 0.6
        assert bs.putDelta == pytest.approx(bs.callDelta - 1.0)
        assert bs.gamma > 0 and bs.vega > 0
        assert bs.callTheta < 0
        assert bs.callRho > 0 and bs.putRho < 0
        assert 0 < bs.exerciceProbability < 1

        # IV from callPrice, putPrice, and put-call parity
        bs_iv_c = black_scholes.BS([100, 100, 5, 30], callPrice=bs.callPrice)
        assert bs_iv_c.impliedVolatility == pytest.approx(20.0, abs=0.05)
        bs_iv_p = black_scholes.BS([100, 100, 5, 30], putPrice=bs.putPrice)
        assert bs_iv_p.impliedVolatility == pytest.approx(20.0, abs=0.05)
        bs_par = black_scholes.BS([100, 100, 5, 30], callPrice=bs.callPrice, putPrice=bs.putPrice)
        assert bs_par.putCallParity is not None

        # daysToExpiration == 0 (ITM call, ITM put, ATM)
        bs_exp_itm = black_scholes.BS([110, 100, 5, 0], volatility=20)
        assert bs_exp_itm.callPrice == 10.0 and bs_exp_itm.putPrice == 0.0
        assert bs_exp_itm.callDelta == 1.0 and bs_exp_itm.putDelta == 0.0
        assert bs_exp_itm.callDelta2 == -1.0 and bs_exp_itm.putDelta2 == 0.0
        assert bs_exp_itm.vega == 0.0 and bs_exp_itm.gamma == 0.0
        assert bs_exp_itm.callTheta == 0.0 and bs_exp_itm.callRho == 0.0
        assert bs_exp_itm.exerciceProbability == 1.0

        bs_exp_put = black_scholes.BS([90, 100, 5, 0], volatility=20)
        assert bs_exp_put.putPrice == 10.0 and bs_exp_put.putDelta == -1.0
        assert bs_exp_put.putDelta2 == 1.0 and bs_exp_put.exerciceProbability == 0.0

        # volatility == 0 (forward > strike and forward < strike)
        bs_v0_c = black_scholes.BS([110, 100, 5, 30], volatility=0)
        assert bs_v0_c.callDelta == 1.0 and bs_v0_c.putDelta == 0.0
        assert bs_v0_c.vega == 0.0 and bs_v0_c.gamma == 0.0
        assert bs_v0_c.callRho > 0 and bs_v0_c.putRho == 0.0

        bs_v0_p = black_scholes.BS([90, 100, 5, 30], volatility=0)
        assert bs_v0_p.callDelta == 0.0 and bs_v0_p.putDelta == -1.0
        assert bs_v0_p.putRho < 0 and bs_v0_p.putTheta > 0

        # strikePrice == 0 errors across _price, _delta, _delta2, _vega
        with pytest.raises(ZeroDivisionError):
            black_scholes.BS([100, 0, 5, 30], volatility=20)
        zero_k = black_scholes.BS([100, 0, 5, 30])
        zero_k.volatility = 0.2
        zero_k._d1_ = 0.0
        zero_k._d2_ = 0.0
        for method in (zero_k._price, zero_k._delta, zero_k._delta2, zero_k._vega):
            with pytest.raises(ZeroDivisionError):
                method()

    def test_gk_model_all_paths(self):
        empty = black_scholes.GK([1.45, 1.45, 2, 1, 30])
        assert empty.callPrice is None

        gk = black_scholes.GK([1.4565, 1.45, 1, 2, 30], volatility=20)
        gk_perf = black_scholes.GK([1.4565, 1.45, 1, 2, 30], volatility=20, performance=True)
        assert gk.callPrice == pytest.approx(gk_perf.callPrice)
        assert gk.callDelta > 0 and gk.putDelta < 0
        assert gk.callDelta2 < 0 and gk.putDelta2 > 0
        assert gk.vega > 0 and gk.gamma > 0
        assert gk.callRhoD > 0 and gk.callRhoF < 0

        # IV & parity
        gk_iv_c = black_scholes.GK([1.4565, 1.45, 1, 2, 30], callPrice=round(gk.callPrice, 4))
        assert gk_iv_c.impliedVolatility == pytest.approx(20.0, abs=0.2)
        gk_iv_p = black_scholes.GK([1.4565, 1.45, 1, 2, 30], putPrice=round(gk.putPrice, 4))
        assert gk_iv_p.impliedVolatility == pytest.approx(20.0, abs=0.2)
        gk_par = black_scholes.GK([1.4565, 1.45, 1, 2, 30], callPrice=gk.callPrice, putPrice=gk.putPrice)
        assert gk_par.putCallParity is not None

        # daysToExpiration == 0
        gk_d0_c = black_scholes.GK([1.50, 1.45, 1, 2, 0], volatility=20)
        assert gk_d0_c.callPrice == pytest.approx(0.05) and gk_d0_c.callDelta == 1.0
        assert gk_d0_c.callTheta == 0.0 and gk_d0_c.callRhoD == 0.0 and gk_d0_c.callRhoF == 0.0
        assert gk_d0_c.vega == 0.0 and gk_d0_c.gamma == 0.0

        gk_d0_p = black_scholes.GK([1.40, 1.45, 1, 2, 0], volatility=20)
        assert gk_d0_p.putPrice == pytest.approx(0.05) and gk_d0_p.putDelta == -1.0

        # volatility == 0
        gk_v0_c = black_scholes.GK([1.55, 1.45, 2, 1, 30], volatility=0)
        assert gk_v0_c.callDelta > 0 and gk_v0_c.putDelta == 0.0
        assert gk_v0_c.callRhoD > 0 and gk_v0_c.callRhoF < 0

        gk_v0_p = black_scholes.GK([1.35, 1.45, 2, 1, 30], volatility=0)
        assert gk_v0_p.putDelta < 0 and gk_v0_p.putRhoD < 0 and gk_v0_p.putRhoF > 0

        # strikePrice == 0
        with pytest.raises(ZeroDivisionError):
            black_scholes.GK([1.45, 0, 1, 2, 30], volatility=20)
        zero_k = black_scholes.GK([1.45, 0, 1, 2, 30])
        zero_k.volatility = 0.2
        for method in (zero_k._price, zero_k._delta, zero_k._delta2, zero_k._vega):
            with pytest.raises(ZeroDivisionError):
                method()

    def test_me_model_all_paths(self):
        empty = black_scholes.Me([52, 50, 1, 1, 30])
        assert empty.callPrice is None

        me = black_scholes.Me([52, 50, 1, 1, 30], volatility=20)
        me_perf = black_scholes.Me([52, 50, 1, 1, 30], volatility=20, performance=True)
        assert me.callPrice == pytest.approx(me_perf.callPrice)
        assert me.callDelta > 0 and me.putDelta < 0
        assert me.vega > 0 and me.gamma > 0

        # IV & parity
        me_iv_c = black_scholes.Me([52, 50, 1, 1, 30], callPrice=round(me.callPrice, 4))
        assert me_iv_c.impliedVolatility == pytest.approx(20.0, abs=0.2)
        me_iv_p = black_scholes.Me([52, 50, 1, 1, 30], putPrice=round(me.putPrice, 4))
        assert me_iv_p.impliedVolatility == pytest.approx(20.0, abs=0.2)
        me_par = black_scholes.Me([52, 50, 1, 1, 30], callPrice=me.callPrice, putPrice=me.putPrice)
        assert me_par.putCallParity is not None

        # daysToExpiration == 0
        me_d0_c = black_scholes.Me([55, 50, 1, 1, 0], volatility=20)
        assert me_d0_c.callPrice == 5.0 and me_d0_c.callDelta == 1.0
        assert me_d0_c.vega == 0.0 and me_d0_c.gamma == 0.0 and me_d0_c.callRho == 0.0 and me_d0_c.callTheta == 0.0

        me_d0_p = black_scholes.Me([45, 50, 1, 1, 0], volatility=20)
        assert me_d0_p.putPrice == 5.0 and me_d0_p.putDelta == -1.0

        # volatility == 0
        me_v0_c = black_scholes.Me([55, 50, 2, 1, 30], volatility=0)
        assert me_v0_c.callDelta > 0 and me_v0_c.putDelta == 0.0
        me_v0_p = black_scholes.Me([45, 50, 2, 1, 30], volatility=0)
        assert me_v0_p.putDelta < 0 and me_v0_p.callDelta == 0.0

        # strikePrice == 0
        with pytest.raises(ZeroDivisionError):
            black_scholes.Me([52, 0, 1, 1, 30], volatility=20)
        zero_k = black_scholes.Me([52, 0, 1, 1, 30])
        zero_k.volatility = 0.2
        for method in (zero_k._price, zero_k._delta, zero_k._delta2, zero_k._vega):
            with pytest.raises(ZeroDivisionError):
                method()


# =============================================================================
# PART 2: lumibot/tools/yahoo_helper.py
# =============================================================================


@pytest.fixture
def isolated_yahoo_env(tmp_path, monkeypatch):
    cache_dir = tmp_path / "yahoo_cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(YahooHelper, "LUMIBOT_YAHOO_CACHE_FOLDER", str(cache_dir))
    monkeypatch.setattr(YahooHelper, "CACHING_ENABLED", True)
    monkeypatch.setattr(YahooHelper, "YAHOO_FREE_PROXY_ENABLED", False)
    monkeypatch.setattr(yahoo_helper.time, "sleep", lambda *a, **k: None)
    YahooHelper._PICKLE_MEM_CACHE.clear()
    YahooHelper._FORMATTED_DF_CACHE.clear()
    YahooHelper._RISK_FREE_LIVE_CACHE = None
    YahooHelper._RISK_FREE_INDEX_CACHE = None
    yield cache_dir
    YahooHelper._PICKLE_MEM_CACHE.clear()
    YahooHelper._FORMATTED_DF_CACHE.clear()
    YahooHelper._RISK_FREE_LIVE_CACHE = None
    YahooHelper._RISK_FREE_INDEX_CACHE = None


def _sample_yahoo_df(days=5, start="2025-01-02", tz=LUMIBOT_DEFAULT_PYTZ, with_actions=True):
    idx = pd.date_range(start, periods=days, freq="D", tz=tz)
    data = {
        "Open": [100.0 + i for i in range(days)],
        "High": [102.0 + i for i in range(days)],
        "Low": [99.0 + i for i in range(days)],
        "Close": [101.0 + i for i in range(days)],
        "Volume": [1000 + i * 100 for i in range(days)],
    }
    if with_actions:
        divs = [0.0] * days
        splits = [0.0] * days
        if days >= 3:
            divs[1] = 0.5
            splits[2] = 2.0
        data["Dividends"] = divs
        data["Stock Splits"] = splits
    return pd.DataFrame(data, index=idx)


class TestYahooHelperCore:
    def test_cache_file_name_and_yahoo_data_up_to_date(self, monkeypatch):
        assert _cache_file_name("SPY", "1d", auto_adjust=False) == "SPY_1d.pickle"
        assert _cache_file_name("SPY", "1d", auto_adjust=True) == "SPY_1d_adjusted.pickle"
        assert _cache_file_name("SPY", INFO_DATA, auto_adjust=True) == "SPY_info.pickle"

        df = _sample_yahoo_df(days=3, start="2025-01-02")
        yd = _YahooData("SPY", "1D", df, auto_adjust=True)
        assert yd.is_up_to_date(datetime(2025, 1, 4)) is True
        assert yd.is_up_to_date(datetime(2025, 1, 10)) is False

        monkeypatch.setattr(yahoo_helper, "get_lumibot_datetime", lambda: datetime(2025, 1, 3))
        assert yd.is_up_to_date() is True

        info_ok = _YahooData("SPY", INFO_DATA, {"error": False, "last_update": datetime(2025, 1, 5)})
        assert info_ok.is_up_to_date(datetime(2025, 1, 5)) is True
        assert info_ok.is_up_to_date(datetime(2025, 1, 6)) is False

        info_err = _YahooData("SPY", INFO_DATA, {"error": True, "last_update": datetime(2025, 1, 5)})
        assert info_err.is_up_to_date(datetime(2025, 1, 5)) is False

        intraday = _YahooData("SPY", "1m", df)
        assert intraday.is_up_to_date(datetime(2025, 1, 3)) is False

    def test_sleep_and_get_proxy(self, isolated_yahoo_env, monkeypatch):
        assert YahooHelper.sleep_and_get_proxy() is None
        monkeypatch.setattr(YahooHelper, "YAHOO_FREE_PROXY_ENABLED", True)
        fake_fp = MagicMock()
        fake_fp.get.return_value = "http://1.2.3.4:8080"
        monkeypatch.setattr(yahoo_helper, "FreeProxy", lambda timeout=5: fake_fp)
        assert YahooHelper.sleep_and_get_proxy() == "http://1.2.3.4:8080"

    def test_clone_and_pickle_cache_lifecycle(self, isolated_yahoo_env, monkeypatch):
        assert YahooHelper._clone_yahoo_data(None) is None
        yd_dict = _YahooData("SPY", INFO_DATA, {"a": [1, 2]})
        cloned_dict = YahooHelper._clone_yahoo_data(yd_dict)
        cloned_dict.data["a"].append(3)
        assert yd_dict.data["a"] == [1, 2]

        yd_scalar = _YahooData("SPY", "1d", "plain")
        assert YahooHelper._clone_yahoo_data(yd_scalar).data == "plain"

        # Dump and check (hits mem cache and returns deep copy)
        df = _sample_yahoo_df(days=2)
        YahooHelper.dump_pickle_file("SPY", "1d", df, auto_adjust=False)
        loaded1 = YahooHelper.check_pickle_file("SPY", "1d", auto_adjust=False)
        assert loaded1 is not None and len(loaded1.data) == 2
        loaded1.data["Close"] = 999.0
        loaded2 = YahooHelper.check_pickle_file("SPY", "1d", auto_adjust=False)
        assert loaded2.data["Close"].iloc[0] == pytest.approx(101.0)

        # LRU eviction in _PICKLE_MEM_CACHE
        monkeypatch.setattr(YahooHelper, "_PICKLE_MEM_CACHE_MAX", 2)
        YahooHelper.dump_pickle_file("QQQ", "1d", df)
        YahooHelper.dump_pickle_file("IWM", "1d", df)
        assert len(YahooHelper._PICKLE_MEM_CACHE) == 2

        # Delete file while in mem cache -> OSError evicts and returns None
        iwm_file = isolated_yahoo_env / "IWM_1d.pickle"
        iwm_file.unlink()
        assert YahooHelper.check_pickle_file("IWM", "1d") is None

        # Disk load (clear mem cache first)
        YahooHelper._PICKLE_MEM_CACHE.clear()
        loaded_disk = YahooHelper.check_pickle_file("QQQ", "1d")
        assert loaded_disk is not None and len(loaded_disk.data) == 2

        # Corrupted pickle file -> logs error, deletes file, returns None
        bad_file = isolated_yahoo_env / "BAD_1d.pickle"
        bad_file.write_bytes(b"corrupted")
        assert YahooHelper.check_pickle_file("BAD", "1d") is None
        assert not bad_file.exists()

        # Remote S3 backtest_cache hydration and upload notification
        fake_cache = MagicMock()
        fake_cache.enabled = True

        def hydrate(path: Path):
            with open(path, "wb") as f:
                pickle.dump(_YahooData("S3SYM", "1d", df), f)

        fake_cache.ensure_local_file.side_effect = hydrate
        import lumibot.tools.backtest_cache as bc_mod

        monkeypatch.setattr(bc_mod, "get_backtest_cache", lambda: fake_cache)
        hydrated = YahooHelper.check_pickle_file("S3SYM", "1d")
        assert hydrated is not None and hydrated.symbol == "S3SYM"
        YahooHelper.dump_pickle_file("S3SYM", "1d", df)
        assert fake_cache.on_local_update.called

        # Dump failure cleans up temp file
        with pytest.raises(Exception):
            YahooHelper.dump_pickle_file("UNPICKLABLE", "1d", lambda x: x)

        # Exception in get_backtest_cache is swallowed in both check and dump
        monkeypatch.setattr(bc_mod, "get_backtest_cache", MagicMock(side_effect=RuntimeError("s3 down")))
        assert YahooHelper.check_pickle_file("NEVER_EXISTS", "1d") is None
        YahooHelper.dump_pickle_file("S3ERR", "1d", df)

        # CACHING_ENABLED = False skips everything
        monkeypatch.setattr(YahooHelper, "CACHING_ENABLED", False)
        assert YahooHelper.check_pickle_file("QQQ", "1d") is None
        YahooHelper.dump_pickle_file("NOOP", "1d", df)
        assert not (isolated_yahoo_env / "NOOP_1d.pickle").exists()

    def test_format_and_process_df(self, isolated_yahoo_env, monkeypatch):
        assert YahooHelper.format_df(None, True) is None
        empty = pd.DataFrame()
        assert YahooHelper.format_df(empty, False).empty
        assert YahooHelper._format_df_cached(None, True) is None

        # Legacy Adj Open/High/Low/Close columns
        legacy = pd.DataFrame({
            "Open": [10.0], "High": [12.0], "Low": [9.0], "Close": [11.0],
            "Adj Open": [5.0], "Adj High": [6.0], "Adj Low": [4.5], "Adj Close": [5.5],
        })
        adj = YahooHelper.format_df(legacy, auto_adjust=True)
        assert adj["Close"].iloc[0] == 5.5
        assert "Adj Close" not in adj.columns

        unadj = YahooHelper.format_df(legacy, auto_adjust=False)
        assert unadj["Close"].iloc[0] == 11.0
        assert "Adj Close" in unadj.columns
        assert "Adj Open" not in unadj.columns

        # Modern yfinance columns (no Adj Open/High/Low)
        modern = pd.DataFrame({"Open": [10.0], "High": [12.0], "Low": [9.0], "Close": [11.0]})
        assert YahooHelper.format_df(modern, True)["Close"].iloc[0] == 11.0
        assert YahooHelper.format_df(modern, False)["Close"].iloc[0] == 11.0

        # _format_df_cached hit & LRU eviction
        monkeypatch.setattr(YahooHelper, "_FORMATTED_DF_CACHE_MAX", 1)
        f1 = YahooHelper._format_df_cached(modern, True)
        f2 = YahooHelper._format_df_cached(modern, True)
        assert f1 is f2
        f3 = YahooHelper._format_df_cached(legacy, True)
        assert len(YahooHelper._FORMATTED_DF_CACHE) == 1
        assert f3["Close"].iloc[0] == 5.5

        # process_df: dropna, empty, unsorted, naive & tz-aware
        all_nan = pd.DataFrame({"Close": [np.nan]}, index=pd.DatetimeIndex(["2025-01-02"]))
        assert YahooHelper.process_df(all_nan).empty

        unsorted_naive = pd.DataFrame(
            {"Close": [2.0, 1.0]},
            index=pd.DatetimeIndex(["2025-01-03", "2025-01-02"]),
        )
        proc = YahooHelper.process_df(unsorted_naive)
        assert proc["Close"].tolist() == [1.0, 2.0]
        assert proc.index.tzinfo is not None

        aware = pd.DataFrame(
            {"Close": [1.0]},
            index=pd.DatetimeIndex(["2025-01-02 15:00:00"], tz="UTC"),
        )
        proc_aware = YahooHelper.process_df(aware)
        assert str(proc_aware.index.tz) == str(LUMIBOT_DEFAULT_PYTZ)

    def test_download_info_last_price_and_symbol_data(self, isolated_yahoo_env, monkeypatch):
        proxy_set = []
        monkeypatch.setattr(yahoo_helper.yf, "set_config", lambda proxy=None: proxy_set.append(proxy))
        monkeypatch.setattr(YahooHelper, "sleep_and_get_proxy", staticmethod(lambda: "http://proxy"))

        # download_symbol_info success & failure
        ok_ticker = SimpleNamespace(ticker="SPY", info={"market": "us_market"})
        monkeypatch.setattr(yahoo_helper.yf, "Ticker", lambda sym: ok_ticker)
        info_res = YahooHelper.download_symbol_info("SPY")
        assert info_res["error"] is False and info_res["ticker"] == "SPY"
        assert proxy_set[-1] == "http://proxy"

        class BadInfoTicker:
            ticker = "BAD"
            @property
            def info(self):
                raise RuntimeError("rate limited")

        monkeypatch.setattr(yahoo_helper.yf, "Ticker", lambda sym: BadInfoTicker())
        err_res = YahooHelper.download_symbol_info("BAD")
        assert err_res["error"] is True and err_res["info"] is None

        # get_symbol_last_price normal & empty
        df_hist = _sample_yahoo_df(days=2)
        monkeypatch.setattr(yahoo_helper.yf, "Ticker", lambda sym: SimpleNamespace(history=lambda **k: df_hist))
        assert YahooHelper.get_symbol_last_price("SPY") == pytest.approx(102.0)

        monkeypatch.setattr(yahoo_helper.yf, "Ticker", lambda sym: SimpleNamespace(history=lambda **k: pd.DataFrame()))
        assert YahooHelper.get_symbol_last_price("SPY") is None

        # download_symbol_data: retries on exception & empty, then succeeds, with us_market & ccc_market tz handling
        attempts = {"n": 0}
        naive_df = _sample_yahoo_df(days=2, tz=None)

        def flaky_history(**kwargs):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise RuntimeError("transient")
            if attempts["n"] == 2:
                return pd.DataFrame()
            return naive_df.copy()

        monkeypatch.setattr(yahoo_helper.yf, "Ticker", lambda sym: SimpleNamespace(history=flaky_history))
        monkeypatch.setattr(
            YahooHelper,
            "get_symbol_info",
            staticmethod(lambda sym, caching=True: {"info": {"market": "us_market", "exchangeTimezoneName": "America/New_York"}}),
        )
        dl_us = YahooHelper.download_symbol_data("SPY", interval="1m")
        assert dl_us is not None and dl_us.index[0].hour == 16

        # tz-aware + us_market + 15m
        aware_df = _sample_yahoo_df(days=2, tz="UTC")
        monkeypatch.setattr(yahoo_helper.yf, "Ticker", lambda sym: SimpleNamespace(history=lambda **k: aware_df.copy()))
        dl_15m = YahooHelper.download_symbol_data("SPY", interval="15m")
        assert dl_15m is not None and dl_15m.index[0].hour == 16

        # ccc_market naive & aware + 1d
        monkeypatch.setattr(
            YahooHelper,
            "get_symbol_info",
            staticmethod(lambda sym, caching=True: {"info": {"market": "ccc_market", "exchangeTimezoneName": "UTC"}}),
        )
        monkeypatch.setattr(yahoo_helper.yf, "Ticker", lambda sym: SimpleNamespace(history=lambda **k: naive_df.copy()))
        dl_crypto_naive = YahooHelper.download_symbol_data("BTC-USD", interval="1d")
        assert dl_crypto_naive is not None

        monkeypatch.setattr(yahoo_helper.yf, "Ticker", lambda sym: SimpleNamespace(history=lambda **k: aware_df.copy()))
        dl_crypto_aware = YahooHelper.download_symbol_data("BTC-USD", interval="1d")
        assert dl_crypto_aware is not None

        # get_symbol_info raises -> still returns processed df
        monkeypatch.setattr(YahooHelper, "get_symbol_info", staticmethod(lambda *a, **k: (_ for _ in ()).throw(RuntimeError("no info"))))
        assert YahooHelper.download_symbol_data("SPY", interval="1d") is not None

        # Exhaust retries on exception -> None
        monkeypatch.setattr(
            yahoo_helper.yf,
            "Ticker",
            lambda sym: SimpleNamespace(history=lambda **k: (_ for _ in ()).throw(RuntimeError("down"))),
        )
        assert YahooHelper.download_symbol_data("SPY", interval="1d") is None

        # Exhaust retries on empty -> None
        monkeypatch.setattr(yahoo_helper.yf, "Ticker", lambda sym: SimpleNamespace(history=lambda **k: pd.DataFrame()))
        assert YahooHelper.download_symbol_data("SPY", interval="1d") is None

    def test_download_symbols_data_multi_index_levels(self, isolated_yahoo_env, monkeypatch):
        monkeypatch.setattr(YahooHelper, "sleep_and_get_proxy", staticmethod(lambda: "http://proxy"))
        monkeypatch.setattr(yahoo_helper.yf, "set_config", lambda proxy=None: None)

        # Single symbol delegates to download_symbol_data
        df1 = _sample_yahoo_df(days=2)
        monkeypatch.setattr(YahooHelper, "download_symbol_data", staticmethod(lambda sym, interval="1d", auto_adjust=False: df1))
        assert "SPY" in YahooHelper.download_symbols_data(["SPY"], interval="1d")

        # Empty multi-symbol result
        monkeypatch.setattr(yahoo_helper.yf, "Tickers", lambda s: SimpleNamespace(history=lambda **k: pd.DataFrame()))
        assert YahooHelper.download_symbols_data(["SPY", "QQQ"], interval="1m") == {"SPY": None, "QQQ": None}

        # MultiIndex with symbols at level 0
        idx = pd.date_range("2025-01-02", periods=2, freq="D")
        cols_l0 = pd.MultiIndex.from_product([["SPY", "QQQ"], ["Open", "High", "Low", "Close", "Volume"]])
        df_l0 = pd.DataFrame(np.ones((2, 10)) * 100.0, index=idx, columns=cols_l0)
        monkeypatch.setattr(yahoo_helper.yf, "Tickers", lambda s: SimpleNamespace(history=lambda **k: df_l0))
        res_l0 = YahooHelper.download_symbols_data(["spy", "qqq"], interval="15m")
        assert res_l0["spy"] is not None and res_l0["qqq"] is not None

        # MultiIndex with symbols at level 1 + missing symbol + all-NaN symbol
        cols_l1 = pd.MultiIndex.from_product([["Open", "High", "Low", "Close", "Volume"], ["SPY", "NAN_SYM"]])
        vals_l1 = np.ones((2, 10)) * 200.0
        vals_l1[:, 1::2] = np.nan
        df_l1 = pd.DataFrame(vals_l1, index=idx, columns=cols_l1)
        monkeypatch.setattr(yahoo_helper.yf, "Tickers", lambda s: SimpleNamespace(history=lambda **k: df_l1))
        res_l1 = YahooHelper.download_symbols_data(["SPY", "NAN_SYM", "ABSENT"], interval="1d")
        assert res_l1["SPY"]["Close"].iloc[0] == 200.0
        assert res_l1["NAN_SYM"] is None and res_l1["ABSENT"] is None

        # Non-MultiIndex DataFrame returned for multi-symbol call -> all None
        monkeypatch.setattr(yahoo_helper.yf, "Tickers", lambda s: SimpleNamespace(history=lambda **k: df1))
        assert YahooHelper.download_symbols_data(["SPY", "QQQ"], interval="1d") == {"SPY": None, "QQQ": None}

    def test_fetch_shortcuts_actions_and_readonly(self, isolated_yahoo_env, monkeypatch):
        df = _sample_yahoo_df(days=4, start="2025-01-02")

        # fetch_symbol_info & get_symbol_info
        dl_info_calls = []
        monkeypatch.setattr(
            YahooHelper,
            "download_symbol_info",
            staticmethod(lambda sym: (dl_info_calls.append(sym), {"ticker": sym, "last_update": datetime(2025, 1, 10), "error": False, "info": {"k": 1}})[1]),
        )
        info1 = YahooHelper.get_symbol_info("SPY", caching=True)
        assert info1["ticker"] == "SPY" and len(dl_info_calls) == 1
        info2 = YahooHelper.fetch_symbol_info("SPY", caching=True, last_needed_datetime=datetime(2025, 1, 5))
        assert info2["ticker"] == "SPY" and len(dl_info_calls) == 1  # cache hit

        # fetch_symbol_info: caching=False & stale cache re-download
        info3 = YahooHelper.fetch_symbol_info("SPY", caching=False)
        assert info3["ticker"] == "SPY" and len(dl_info_calls) == 2
        info4 = YahooHelper.fetch_symbol_info("SPY", caching=True, last_needed_datetime=datetime(2025, 2, 1))
        assert info4["ticker"] == "SPY" and len(dl_info_calls) == 3

        # fetch_symbol_data & get_symbol_data (share class normalization BRK.B -> BRK-B)
        dl_calls = []

        def fake_dl(sym, interval="1d", auto_adjust=False):
            dl_calls.append((sym, interval, auto_adjust))
            return df.copy()

        monkeypatch.setattr(YahooHelper, "download_symbol_data", staticmethod(fake_dl))
        res_brk = YahooHelper.get_symbol_data("brk.b", interval="1d", auto_adjust=True, last_needed_datetime=datetime(2025, 1, 4))
        assert dl_calls[-1] == ("BRK-B", "1d", True)
        assert len(res_brk) == 4
        # Second call hits adjusted cache
        YahooHelper.get_symbol_data("BRK.B", interval="1d", auto_adjust=True, last_needed_datetime=datetime(2025, 1, 4))
        assert len(dl_calls) == 1
        # Stale cache re-downloads
        YahooHelper.get_symbol_data("BRK.B", interval="1d", auto_adjust=True, last_needed_datetime=datetime(2025, 2, 1))
        assert len(dl_calls) == 2

        # Unadjusted fetch + empty download returns None/empty without caching
        YahooHelper.get_symbol_data("SPY", interval="1d", auto_adjust=False, last_needed_datetime=datetime(2025, 1, 4))
        monkeypatch.setattr(YahooHelper, "download_symbol_data", staticmethod(lambda *a, **k: None))
        assert YahooHelper.fetch_symbol_data("EMPTY", caching=False) is None

        # Invalid intervals raise ValueError
        with pytest.raises(ValueError, match="Unknown interval"):
            YahooHelper.get_symbol_data("SPY", interval="5m")
        with pytest.raises(ValueError, match="Unknown interval"):
            YahooHelper.get_symbols_data(["SPY"], interval="5m")
        with pytest.raises(ValueError, match="Unknown interval"):
            YahooHelper._get_symbol_data_readonly("SPY", interval="5m")

        # fetch_symbols_data & get_symbols_data (mix of cached & uncached, 100% cache hit, caching=False, stale cache)
        monkeypatch.setattr(yahoo_helper, "get_lumibot_datetime", lambda: datetime(2025, 1, 3))
        monkeypatch.setattr(
            YahooHelper,
            "download_symbols_data",
            staticmethod(lambda syms, interval="1d", auto_adjust=False: {s: (df.copy() if s != "MISSING" else None) for s in syms}),
        )
        multi = YahooHelper.get_symbols_data(["SPY", "NEW", "MISSING"], interval="1d", auto_adjust=False)
        assert multi["SPY"] is not None and multi["NEW"] is not None and multi["MISSING"] is None
        # 100% cache hit (missing_symbols becomes empty)
        multi_all_cached = YahooHelper.fetch_symbols_data(["SPY", "NEW"], interval="1d", caching=True, auto_adjust=False)
        assert len(multi_all_cached) == 2
        # caching=False bypasses cache check
        multi_nocache = YahooHelper.fetch_symbols_data(["SPY"], interval="1d", caching=False, auto_adjust=False)
        assert multi_nocache["SPY"] is not None
        # Stale cache in fetch_symbols_data
        monkeypatch.setattr(yahoo_helper, "get_lumibot_datetime", lambda: datetime(2025, 2, 1))
        multi_stale = YahooHelper.fetch_symbols_data(["SPY"], interval="1d", caching=True, auto_adjust=False)
        assert multi_stale["SPY"] is not None
        monkeypatch.setattr(yahoo_helper, "get_lumibot_datetime", lambda: datetime(2025, 1, 3))

        multi_adj = YahooHelper.get_symbols_data(["BRK-B", "ADJNEW"], interval="1d", auto_adjust=True)
        assert multi_adj["BRK-B"] is not None and multi_adj["ADJNEW"] is not None

        # Dividends, splits, actions (single & multi)
        assert len(YahooHelper.get_symbol_dividends("SPY")) == 1
        assert len(YahooHelper.get_symbol_splits("SPY")) == 1
        assert len(YahooHelper.get_symbol_actions("SPY")) == 2

        divs_m = YahooHelper.get_symbols_dividends(["SPY", "MISSING"])
        assert len(divs_m["SPY"]) == 1 and divs_m["MISSING"] is None
        splits_m = YahooHelper.get_symbols_splits(["SPY", "MISSING"])
        assert len(splits_m["SPY"]) == 1 and splits_m["MISSING"] is None
        acts_m = YahooHelper.get_symbols_actions(["SPY", "MISSING"])
        assert len(acts_m["SPY"]) == 2 and acts_m["MISSING"] is None

        # _get_symbol_data_readonly (cache hit for both auto_adjust=True/False and cache miss)
        ro_adj = YahooHelper._get_symbol_data_readonly("brk.b", interval="1d", auto_adjust=True, last_needed_datetime=datetime(2025, 1, 4))
        assert ro_adj is not None
        ro_unadj = YahooHelper._get_symbol_data_readonly("SPY", interval="1d", auto_adjust=False, last_needed_datetime=datetime(2025, 1, 4))
        assert ro_unadj is not None
        monkeypatch.setattr(YahooHelper, "fetch_symbol_data", staticmethod(lambda *a, **k: df.copy()))
        ro_miss = YahooHelper._get_symbol_data_readonly("UNSEEN", interval="1d", caching=False, auto_adjust=True)
        assert ro_miss is not None

        # append_actions_data (empty & non-empty)
        assert YahooHelper.append_actions_data("SPY", pd.DataFrame()).empty
        appended = YahooHelper.append_actions_data("SPY", df.copy())
        assert appended["dividend"].sum() == pytest.approx(0.5)
        assert appended["stock_splits"].sum() == pytest.approx(2.0)

    def test_get_risk_free_rate_live_and_historical(self, isolated_yahoo_env, monkeypatch):
        # Live path: caching=True miss -> populates TTL cache -> hit -> expired fallback -> None
        monkeypatch.setattr(YahooHelper, "get_symbol_last_price", staticmethod(lambda sym: 4.25))
        r1 = YahooHelper.get_risk_free_rate(with_logging=True, caching=True, dt=None)
        assert r1 == pytest.approx(0.0425)

        # Fast-path TTL cache hit (even if get_symbol_last_price changes)
        monkeypatch.setattr(YahooHelper, "get_symbol_last_price", staticmethod(lambda sym: 9.99))
        r2 = YahooHelper.get_risk_free_rate(with_logging=True, caching=True, dt=None)
        assert r2 == pytest.approx(0.0425)

        # Double-check TTL cache hit inside _RISK_FREE_LIVE_LOCK
        YahooHelper._RISK_FREE_LIVE_CACHE = None

        class _RacePopulatingLock:
            def __enter__(self):
                YahooHelper._RISK_FREE_LIVE_CACHE = (0.0475, time.monotonic())
                return self

            def __exit__(self, *args):
                return False

        orig_lock = YahooHelper._RISK_FREE_LIVE_LOCK
        monkeypatch.setattr(YahooHelper, "_RISK_FREE_LIVE_LOCK", _RacePopulatingLock())
        assert YahooHelper.get_risk_free_rate(with_logging=True, caching=True, dt=None) == pytest.approx(0.0475)
        monkeypatch.setattr(YahooHelper, "_RISK_FREE_LIVE_LOCK", orig_lock)

        # Expire TTL cache and return None from Yahoo -> returns stale cached value
        YahooHelper._RISK_FREE_LIVE_CACHE = (0.0425, time.monotonic() - 10_000.0)
        monkeypatch.setattr(YahooHelper, "get_symbol_last_price", staticmethod(lambda sym: None))
        assert YahooHelper.get_risk_free_rate(caching=True, dt=None) == pytest.approx(0.0425)

        # No prior cache and Yahoo returns None -> returns None
        YahooHelper._RISK_FREE_LIVE_CACHE = None
        assert YahooHelper.get_risk_free_rate(caching=True, dt=None) is None

        # Live path caching=False (normal & None)
        assert YahooHelper.get_risk_free_rate(caching=False, dt=None) is None
        monkeypatch.setattr(YahooHelper, "get_symbol_last_price", staticmethod(lambda sym: 5.0))
        assert YahooHelper.get_risk_free_rate(with_logging=True, caching=False, dt=None) == pytest.approx(0.05)

        # Historical path (default readonly branch)
        irx_df = pd.DataFrame(
            {"Close": [4.0, 5.0, 6.0]},
            index=pd.DatetimeIndex(["2025-01-01", "2025-01-05", "2025-01-03"], tz=LUMIBOT_DEFAULT_PYTZ),  # intentionally unsorted
        )
        monkeypatch.setattr(YahooHelper, "_get_symbol_data_readonly", staticmethod(lambda *a, **k: irx_df))
        # Before first date (pos <= 0), naive dt with tz-aware index
        assert YahooHelper.get_risk_free_rate(dt=datetime(2024, 12, 20), with_logging=True) == pytest.approx(0.04)
        # Cache hit on _RISK_FREE_INDEX_CACHE; after last date (pos >= n)
        assert YahooHelper.get_risk_free_rate(dt=datetime(2025, 1, 20, tzinfo=timezone.utc)) == pytest.approx(0.05)
        # Exact tie between Jan 1 and Jan 3 -> earlier wins (Jan 1 = 4.0%)
        assert YahooHelper.get_risk_free_rate(dt=LUMIBOT_DEFAULT_PYTZ.localize(datetime(2025, 1, 2, 0, 0))) == pytest.approx(0.04)
        # Closer to later date (Jan 4 18:00 -> Jan 5 = 5.0%)
        assert YahooHelper.get_risk_free_rate(dt=LUMIBOT_DEFAULT_PYTZ.localize(datetime(2025, 1, 4, 18, 0))) == pytest.approx(0.05)

        # Patched get_symbol_data branch + string non-DatetimeIndex + tz-aware dt with naive index
        str_idx_df = pd.DataFrame({"Close": [3.5, 4.5]}, index=["2025-02-01", "2025-02-10"])
        monkeypatch.setattr(YahooHelper, "get_symbol_data", staticmethod(lambda *a, **k: str_idx_df))
        assert YahooHelper.get_risk_free_rate(dt=datetime(2025, 2, 8, tzinfo=timezone.utc)) == pytest.approx(0.045)

        # Empty DataFrame -> returns None
        monkeypatch.setattr(YahooHelper, "get_symbol_data", staticmethod(lambda *a, **k: pd.DataFrame()))
        assert YahooHelper.get_risk_free_rate(dt=datetime(2025, 2, 8)) is None


# =============================================================================
# PART 3: lumibot/tools/polygon_helper.py
# =============================================================================


@pytest.fixture
def isolated_polygon_env(tmp_path, monkeypatch):
    cache_root = tmp_path / "lumibot_cache"
    cache_root.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(polygon_helper, "LUMIBOT_CACHE_FOLDER", str(cache_root))
    monkeypatch.setattr(polygon_helper.time, "sleep", lambda *a, **k: None)
    polygon_helper.schedule_cache.clear()
    polygon_helper.buffered_schedules.clear()
    monkeypatch.delenv("LUMIBOT_OPTION_CHAIN_MAX_DAYS", raising=False)
    monkeypatch.delenv("POLYGON_MAX_RETRY_ATTEMPTS", raising=False)
    monkeypatch.delenv("POLYGON_MAX_RETRY_SLEEP_SECONDS", raising=False)
    monkeypatch.delenv("POLYGON_WAIT_SECONDS_RETRY", raising=False)
    yield cache_root
    polygon_helper.schedule_cache.clear()
    polygon_helper.buffered_schedules.clear()


class TestPolygonHelpers:
    def test_get_cached_schedule_and_trading_dates(self, isolated_polygon_env):
        cal = mcal.get_calendar("NYSE")
        d1, d2 = date(2025, 1, 2), date(2025, 1, 10)
        s1 = polygon_helper.get_cached_schedule(cal, d1, d2, buffer_days=20)
        # Exact cache hit
        s2 = polygon_helper.get_cached_schedule(cal, d1, d2, buffer_days=20)
        assert s1 is s2
        # Sub-range inside buffered schedule
        s3 = polygon_helper.get_cached_schedule(cal, date(2025, 1, 3), date(2025, 1, 15), buffer_days=20)
        assert not s3.empty
        # Range outside buffered schedule triggers fresh fetch
        s4 = polygon_helper.get_cached_schedule(cal, date(2025, 3, 3), date(2025, 3, 7), buffer_days=10)
        assert len(s4) == 5

        start_dt = datetime(2025, 1, 2)
        end_dt = datetime(2025, 1, 6)
        assert len(polygon_helper.get_trading_dates(Asset("BTC", asset_type=Asset.AssetType.CRYPTO), start_dt, end_dt)) == 5
        assert len(polygon_helper.get_trading_dates(Asset("SPY", asset_type=Asset.AssetType.STOCK), start_dt, end_dt)) == 3
        assert len(polygon_helper.get_trading_dates(Asset("SPX", asset_type=Asset.AssetType.INDEX), start_dt, end_dt)) == 3
        assert len(polygon_helper.get_trading_dates(Asset("EUR", asset_type=Asset.AssetType.FOREX), start_dt, end_dt)) >= 2
        with pytest.raises(ValueError, match="Unsupported asset type"):
            polygon_helper.get_trading_dates(Asset("ES", asset_type=Asset.AssetType.FUTURE), start_dt, end_dt)

    def test_get_polygon_symbol_and_build_cache_filename(self, isolated_polygon_env):
        client = MagicMock()
        assert polygon_helper.get_polygon_symbol(Asset("BTC", asset_type=Asset.AssetType.CRYPTO), client) == "X:BTCUSD"
        assert polygon_helper.get_polygon_symbol(
            Asset("BTC", asset_type=Asset.AssetType.CRYPTO), client, quote_asset=Asset("EUR")
        ) == "X:BTCEUR"
        assert polygon_helper.get_polygon_symbol(Asset("SPY", asset_type=Asset.AssetType.STOCK), client) == "SPY"
        assert polygon_helper.get_polygon_symbol(Asset("SPX", asset_type=Asset.AssetType.INDEX), client) == "I:SPX"
        assert polygon_helper.get_polygon_symbol(
            Asset("EUR", asset_type=Asset.AssetType.FOREX), client, quote_asset=Asset("USD")
        ) == "C:EURUSD"
        with pytest.raises(ValueError, match="quote_asset is required"):
            polygon_helper.get_polygon_symbol(Asset("EUR", asset_type=Asset.AssetType.FOREX), client)

        # Option found (expired & unexpired) and not found
        opt_old = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2022, 1, 21), strike=450, right="CALL")
        client.list_options_contracts.return_value = iter([SimpleNamespace(ticker="O:SPY220121C00450000")])
        assert polygon_helper.get_polygon_symbol(opt_old, client) == "O:SPY220121C00450000"
        assert client.list_options_contracts.call_args.kwargs["expired"] is True

        opt_future = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date.today() + timedelta(days=30), strike=500, right="PUT")
        client.list_options_contracts.return_value = iter([])
        assert polygon_helper.get_polygon_symbol(opt_future, client) is None
        assert client.list_options_contracts.call_args.kwargs["expired"] is False

        with pytest.raises(ValueError, match="Unsupported asset type"):
            polygon_helper.get_polygon_symbol(Asset("ES", asset_type=Asset.AssetType.FUTURE), client)

        # build_cache_filename
        f_stock = polygon_helper.build_cache_filename(Asset("SPY"), "minute")
        assert f_stock.name == "stock_SPY_minute.parquet"
        f_fx = polygon_helper.build_cache_filename(Asset("EUR", asset_type=Asset.AssetType.FOREX), "day", quote_asset=Asset("USD"))
        assert f_fx.name == "forex_EUR_USD_day.parquet"
        f_opt = polygon_helper.build_cache_filename(opt_old, "minute")
        assert f_opt.name == "option_SPY_220121_450_CALL_minute.parquet"

        opt_no_exp = Asset("SPY", asset_type=Asset.AssetType.OPTION, strike=450, right="CALL")
        with pytest.raises(ValueError, match="Expiration date is required"):
            polygon_helper.build_cache_filename(opt_no_exp, "minute")

    def test_cached_trading_dates_missing_dates_load_update_and_merge(self, isolated_polygon_env, tmp_path):
        stock = Asset("SPY", asset_type=Asset.AssetType.STOCK)
        assert polygon_helper._cached_trading_dates(None, stock) == set()
        assert polygon_helper._cached_trading_dates(pd.DataFrame(), stock) == set()

        # Evening UTC observation (2025-01-03 00:30 UTC == 2025-01-02 19:30 NY) maps to Jan 2,
        # while dummy missing row on 2025-01-06 keeps Jan 6
        df_tz = pd.DataFrame(
            {"close": [500.0, np.nan], "missing": [False, True]},
            index=pd.DatetimeIndex(["2025-01-03 00:30:00", "2025-01-06 05:00:00"], tz="UTC", name="datetime"),
        )
        covered = polygon_helper._cached_trading_dates(df_tz, stock)
        assert covered == {date(2025, 1, 2), date(2025, 1, 6)}
        # Crypto/legacy ignores NY conversion
        assert polygon_helper._cached_trading_dates(df_tz, Asset("BTC", asset_type=Asset.AssetType.CRYPTO)) == {
            date(2025, 1, 3), date(2025, 1, 6)
        }

        # get_missing_dates: None/empty, option expiration cap, partial coverage
        opt = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2025, 1, 3), strike=500, right="CALL")
        assert polygon_helper.get_missing_dates(None, opt, datetime(2025, 1, 2), datetime(2025, 1, 10)) == [
            date(2025, 1, 2), date(2025, 1, 3)
        ]
        assert polygon_helper.get_missing_dates(df_tz, stock, datetime(2025, 1, 2), datetime(2025, 1, 6)) == [
            date(2025, 1, 3)
        ]

        # load_cache: naive, tz-aware, missing 'datetime' column
        p_naive = tmp_path / "naive.parquet"
        pd.DataFrame({"datetime": pd.to_datetime(["2025-01-02 15:00:00"]), "close": [100.0]}).to_parquet(p_naive)
        assert str(polygon_helper.load_cache(p_naive).index.tz) == "UTC"

        p_aware = tmp_path / "aware.parquet"
        pd.DataFrame(
            {"datetime": pd.DatetimeIndex(["2025-01-02 10:00:00"], tz="America/New_York"), "close": [100.0]}
        ).to_parquet(p_aware)
        assert polygon_helper.load_cache(p_aware).index[0].hour == 15

        p_bad = tmp_path / "bad.parquet"
        pd.DataFrame({"close": [100.0]}).to_parquet(p_bad)
        with pytest.raises(KeyError, match="'datetime' column not found"):
            polygon_helper.load_cache(p_bad)

        # update_cache: None with empty missing_dates -> empty, no file written
        p_empty = tmp_path / "never_written.parquet"
        assert polygon_helper.update_cache(p_empty, None, []).empty
        assert not p_empty.exists()

        # update_cache with naive df + new missing date + already-covered date
        naive_df = pd.DataFrame(
            {"close": [100.0]},
            index=pd.DatetimeIndex(["2025-01-02 15:00:00"], name="datetime"),
        )
        p_upd = tmp_path / "upd.parquet"
        updated = polygon_helper.update_cache(p_upd, naive_df, [date(2025, 1, 2), date(2025, 1, 3)], asset=stock)
        assert len(updated) == 2 and p_upd.exists()
        # tz-aware df update
        updated2 = polygon_helper.update_cache(p_upd, updated, [date(2025, 1, 6)], asset=stock)
        assert len(updated2) == 3

        # update_polygon_data: empty result, 't' key, 'timestamp' key, override duplicate & drop all-NaN
        assert polygon_helper.update_polygon_data(None, []) is None
        ts1 = int(datetime(2025, 1, 2, 15, 0, tzinfo=timezone.utc).timestamp() * 1000)
        ts2 = int(datetime(2025, 1, 2, 15, 1, tzinfo=timezone.utc).timestamp() * 1000)
        merged = polygon_helper.update_polygon_data(
            None,
            [{"o": 100.0, "h": 101.0, "l": 99.0, "c": 100.5, "v": 10, "t": ts1}],
        )
        # Add an all-NaN row and override ts1 using 'timestamp' column
        merged.loc[pd.Timestamp("2025-01-02 15:02:00", tz="UTC")] = np.nan
        merged2 = polygon_helper.update_polygon_data(
            merged,
            [
                {"o": 100.0, "h": 102.0, "l": 99.0, "c": 101.5, "v": 20, "timestamp": ts1},
                {"o": 101.5, "h": 103.0, "l": 101.0, "c": 102.5, "v": 30, "timestamp": ts2},
            ],
        )
        assert len(merged2) == 2
        assert merged2.iloc[0]["close"] == 101.5

    def test_validate_cache_all_branches(self, isolated_polygon_env, monkeypatch):
        # Non-stock/option bypassed
        crypto = Asset("BTC", asset_type=Asset.AssetType.CRYPTO)
        cache_file = polygon_helper.build_cache_filename(Asset("SPY"), "day")
        assert polygon_helper.validate_cache(False, crypto, cache_file, "k") is False

        # Missing cache file & force=False -> bypassed
        stock = Asset("SPY")
        assert polygon_helper.validate_cache(False, stock, cache_file, "k") is False

        # Create cache file
        cache_file.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame({"datetime": pd.to_datetime(["2025-01-02"]), "close": [500.0]}).to_parquet(cache_file)
        splits_file = Path(str(cache_file).rpartition(".parquet")[0] + "_splits.parquet")

        fake_client = MagicMock()
        monkeypatch.setattr(polygon_helper.PolygonClient, "create", classmethod(lambda cls, **k: fake_client))

        # 1. list_splits raises exception -> returns force_cache_update unchanged
        fake_client.list_splits.side_effect = RuntimeError("api down")
        assert polygon_helper.validate_cache(False, stock, cache_file, "k") is False

        # 2. list_splits returns non-Iterator -> logs warning and returns False
        fake_client.list_splits.side_effect = None
        fake_client.list_splits.return_value = [{"execution_date": "2020-01-01"}]
        assert polygon_helper.validate_cache(False, stock, cache_file, "k") is False

        # 3. First splits fetch succeeds (Iterator) -> writes splits file
        fake_client.list_splits.return_value = iter([{"execution_date": "2020-01-01", "split_to": 2}])
        assert polygon_helper.validate_cache(False, stock, cache_file, "k") is False
        assert splits_file.exists()

        # 4. Fresh splits file (today's mtime) -> short-circuits without calling API
        fake_client.list_splits.reset_mock()
        assert polygon_helper.validate_cache(False, stock, cache_file, "k") is False
        fake_client.list_splits.assert_not_called()

        # 5. Stale splits file with SAME splits -> touches file, keeps cache_file
        yesterday = time.time() - 86400 * 2
        os.utime(splits_file, (yesterday, yesterday))
        fake_client.list_splits.return_value = iter([{"execution_date": "2020-01-01", "split_to": 2}])
        assert polygon_helper.validate_cache(False, stock, cache_file, "k") is False
        assert cache_file.exists()

        # 6. Stale splits file with CHANGED splits -> invalidates & deletes cache_file, returns True
        os.utime(splits_file, (yesterday, yesterday))
        fake_client.list_splits.return_value = iter([{"execution_date": "2025-01-01", "split_to": 4}])
        assert polygon_helper.validate_cache(False, stock, cache_file, "k") is True
        assert not cache_file.exists()

        # 7. Corrupted stale splits file -> warns, re-writes splits
        pd.DataFrame({"datetime": pd.to_datetime(["2025-01-02"]), "close": [500.0]}).to_parquet(cache_file)
        splits_file.write_bytes(b"corrupt")
        os.utime(splits_file, (yesterday, yesterday))
        fake_client.list_splits.return_value = iter([{"execution_date": "2025-01-01", "split_to": 4}])
        assert polygon_helper.validate_cache(False, stock, cache_file, "k") is False

    def test_get_price_data_from_polygon_end_to_end(self, isolated_polygon_env, monkeypatch):
        stock = Asset("SPY")
        monkeypatch.setattr(polygon_helper, "validate_cache", lambda force, *a, **k: force)

        # 1. Multi-chunk parallel download (>60 days = 3 chunks) with one chunk failing & two returning data
        t_jan2 = int(datetime(2025, 1, 2, 15, 0, tzinfo=timezone.utc).timestamp() * 1000)
        t_feb10 = int(datetime(2025, 2, 10, 15, 0, tzinfo=timezone.utc).timestamp() * 1000)
        chunk_calls = []

        fake_client = MagicMock()

        def fake_get_aggs(ticker, from_, to, multiplier, timespan, limit):
            chunk_calls.append((from_, to))
            if from_.month == 1:
                return [{"o": 500.0, "h": 505.0, "l": 499.0, "c": 504.0, "v": 1000, "t": t_jan2}]
            if from_.month == 2:
                return [{"o": 510.0, "h": 515.0, "l": 509.0, "c": 514.0, "v": 2000, "t": t_feb10}]
            raise RuntimeError("transient chunk fail")

        fake_client.get_aggs.side_effect = fake_get_aggs
        monkeypatch.setattr(polygon_helper.PolygonClient, "create", classmethod(lambda cls, **k: fake_client))

        # Intraday fetch with midnight end datetime (triggers time.min -> time.max)
        df_min = polygon_helper.get_price_data_from_polygon(
            "k", stock, datetime(2025, 1, 2, 9, 30), datetime(2025, 3, 10, 0, 0), timespan="minute", max_workers=2
        )
        assert df_min is not None and len(df_min) == 2

        # 2. Second call is a 100% cache hit (all missing dates now recorded as dummy rows)
        fake_client.get_aggs.reset_mock()
        df_hit = polygon_helper.get_price_data_from_polygon(
            "k", stock, datetime(2025, 1, 2, 9, 30), datetime(2025, 3, 10, 23, 59), timespan="minute"
        )
        fake_client.get_aggs.assert_not_called()
        assert len(df_hit) == 2

        # Cache hit with tz-aware datetimes on intraday timespan
        df_hit_tz = polygon_helper.get_price_data_from_polygon(
            "k",
            stock,
            datetime(2025, 1, 2, 14, 0, tzinfo=timezone.utc),
            datetime(2025, 3, 10, 23, 59, tzinfo=timezone.utc),
            timespan="minute",
        )
        assert len(df_hit_tz) == 2

        # 3. Daily timespan download + cache hit (including cache file without 'missing' column)
        fake_client.get_aggs.side_effect = lambda **k: [{"o": 500.0, "h": 505.0, "l": 499.0, "c": 504.0, "v": 1000, "t": t_jan2}]
        df_day = polygon_helper.get_price_data_from_polygon(
            "k", stock, datetime(2025, 1, 2), datetime(2025, 1, 2), timespan="day"
        )
        assert len(df_day) == 1
        df_day_hit = polygon_helper.get_price_data_from_polygon(
            "k", stock, datetime(2025, 1, 2), datetime(2025, 1, 2), timespan="day"
        )
        assert len(df_day_hit) == 1

        # 4. get_polygon_symbol returns None -> marks trading dates missing and returns cached df
        opt_missing = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=date(2025, 1, 10), strike=999, right="CALL")
        fake_client.list_options_contracts.return_value = iter([])
        df_none_sym = polygon_helper.get_price_data_from_polygon(
            "k", opt_missing, datetime(2025, 1, 2), datetime(2025, 1, 3), timespan="minute"
        )
        assert df_none_sym is not None and df_none_sym["missing"].all()

        # Re-querying opt_missing hits cache with only dummy rows -> returns empty df
        df_opt_empty_hit = polygon_helper.get_price_data_from_polygon(
            "k", opt_missing, datetime(2025, 1, 2), datetime(2025, 1, 3), timespan="minute"
        )
        assert df_opt_empty_hit is not None and df_opt_empty_hit.empty

        # 5. Cache hit with mocked get_missing_dates([]) to cover date->datetime branches on intraday
        monkeypatch.setattr(polygon_helper, "get_missing_dates", lambda *a, **k: [])
        df_date_hit = polygon_helper.get_price_data_from_polygon(
            "k", stock, date(2025, 1, 2), date(2025, 3, 10), timespan="minute"
        )
        assert len(df_date_hit) == 2

    def test_option_chains_cached_and_max_days(self, isolated_polygon_env, monkeypatch):
        # _option_chain_max_days parsing
        assert polygon_helper._option_chain_max_days() is None
        monkeypatch.setenv("LUMIBOT_OPTION_CHAIN_MAX_DAYS", "abc")
        assert polygon_helper._option_chain_max_days() is None
        monkeypatch.setenv("LUMIBOT_OPTION_CHAIN_MAX_DAYS", "0")
        assert polygon_helper._option_chain_max_days() is None
        monkeypatch.setenv("LUMIBOT_OPTION_CHAIN_MAX_DAYS", "-5")
        assert polygon_helper._option_chain_max_days() is None
        monkeypatch.setenv("LUMIBOT_OPTION_CHAIN_MAX_DAYS", "45")
        assert polygon_helper._option_chain_max_days() == 45
        monkeypatch.delenv("LUMIBOT_OPTION_CHAIN_MAX_DAYS")

        stock = Asset("NVDA")
        # current_date is None -> returns None
        assert polygon_helper.get_chains_cached("k", stock, current_date=None) is None

        contracts = [
            SimpleNamespace(shares_per_contract=100, primary_exchange="CBOE", contract_type="call", expiration_date="2025-02-21", strike_price=120.0),
            SimpleNamespace(shares_per_contract=100, primary_exchange="CBOE", contract_type="put", expiration_date="2025-02-21", strike_price=115.0),
            SimpleNamespace(shares_per_contract=10, primary_exchange="CBOE", contract_type="call", expiration_date="2025-02-21", strike_price=125.0),  # skipped
        ]
        fake_client = MagicMock()
        fake_client.list_options_contracts.side_effect = lambda **k: iter(contracts if k["expired"] else [])
        monkeypatch.setattr(polygon_helper.PolygonClient, "create", classmethod(lambda cls, **k: fake_client))

        # Seed decoy files in chain folder to exercise filename filtering branches
        chain_dir = isolated_polygon_env / "polygon" / "option_chains"
        chain_dir.mkdir(parents=True, exist_ok=True)
        (chain_dir / "NVDA_notadate.parquet").write_bytes(b"x")
        (chain_dir / "NVDA_2020-01-01.parquet").write_bytes(b"x")  # too old
        (chain_dir / "NVDA_2026-01-01.parquet").write_bytes(b"x")  # future
        (chain_dir / "NVDAX_2025-01-10.parquet").write_bytes(b"x")  # wrong symbol

        # Fresh download (polygon_client=None triggers create())
        chains = polygon_helper.get_chains_cached("k", stock, current_date=date(2025, 1, 10))
        assert chains["Multiplier"] == 100
        assert chains["Exchange"] == "CBOE"
        assert chains["Chains"]["CALL"]["2025-02-21"] == [120.0]
        assert chains["Chains"]["PUT"]["2025-02-21"] == [115.0]

        # Reuse recent full-chain file within tolerance window (5 days later)
        fake_client.list_options_contracts.reset_mock()
        reused = polygon_helper.get_chains_cached("k", stock, current_date=date(2025, 1, 15), polygon_client=fake_client)
        fake_client.list_options_contracts.assert_not_called()
        assert reused["Chains"]["CALL"]["2025-02-21"] == [120.0]

        # Bounded chain with LUMIBOT_OPTION_CHAIN_MAX_DAYS=30 on a date without a recent full-chain file
        monkeypatch.setenv("LUMIBOT_OPTION_CHAIN_MAX_DAYS", "30")
        bounded_date = date(2025, 3, 1)
        bounded = polygon_helper.get_chains_cached("k", stock, current_date=bounded_date, polygon_client=fake_client)
        assert fake_client.list_options_contracts.called
        assert fake_client.list_options_contracts.call_args.kwargs["expiration_date_lte"] == date(2025, 3, 31)
        assert bounded["Multiplier"] == 100

        # Bounded cache hit on same day
        fake_client.list_options_contracts.reset_mock()
        bounded_hit = polygon_helper.get_chains_cached("k", stock, current_date=bounded_date, polygon_client=fake_client)
        fake_client.list_options_contracts.assert_not_called()
        assert bounded_hit["Chains"]["PUT"]["2025-02-21"] == [115.0]

    def test_polygon_client_init_create_and_get_error_handling(self, isolated_polygon_env, monkeypatch):
        # Missing api_key -> AuthError
        monkeypatch.setattr(polygon_helper, "POLYGON_API_KEY", None)
        with pytest.raises(AuthError):
            polygon_helper.PolygonClient()

        # create() uses POLYGON_API_KEY default and explicit api_key
        monkeypatch.setattr(polygon_helper, "POLYGON_API_KEY", "env_key")
        c_default = polygon_helper.PolygonClient.create()
        assert c_default is not None
        c_explicit = polygon_helper.PolygonClient("pos_key")
        assert c_explicit is not None

        # _get normal return
        monkeypatch.setattr(polygon_helper.RESTClient, "_get", lambda self, *a, **k: {"status": "OK"})
        assert c_explicit._get(path="/v2/aggs/ticker/SPY") == {"status": "OK"}

        # _get MaxRetryError -> retries, logs once (with botspot tip), skips log within cooldown, succeeds on 3rd attempt
        import lumibot.components.agents.botspot_hint as bh

        monkeypatch.setattr(bh, "data_tip_line", lambda key: "Tip: upgrade")
        monkeypatch.setenv("POLYGON_WAIT_SECONDS_RETRY", "1")
        call_count = {"n": 0}

        def flaky_get(self, *a, **k):
            call_count["n"] += 1
            if call_count["n"] <= 2:
                raise MaxRetryError(None, "/v2/aggs", reason="429")
            return {"status": "RECOVERED"}

        monkeypatch.setattr(polygon_helper.RESTClient, "_get", flaky_get)
        assert c_explicit._get(path="/v2/aggs/ticker/SPY?apiKey=secret") == {"status": "RECOVERED"}
        assert call_count["n"] == 3

        # MaxRetryError exceeding POLYGON_MAX_RETRY_ATTEMPTS -> raises
        monkeypatch.setenv("POLYGON_MAX_RETRY_ATTEMPTS", "1")
        monkeypatch.setattr(
            polygon_helper.RESTClient,
            "_get",
            lambda self, *a, **k: (_ for _ in ()).throw(MaxRetryError(None, "/v2/aggs", reason="429")),
        )
        with pytest.raises(MaxRetryError):
            c_explicit._get(path="/v2/aggs/ticker/SPY")

        # MaxRetryError exceeding POLYGON_MAX_RETRY_SLEEP_SECONDS -> raises
        monkeypatch.delenv("POLYGON_MAX_RETRY_ATTEMPTS")
        monkeypatch.setenv("POLYGON_MAX_RETRY_SLEEP_SECONDS", "2")
        monkeypatch.setenv("POLYGON_WAIT_SECONDS_RETRY", "5")
        with pytest.raises(MaxRetryError):
            c_explicit._get(path="/v2/aggs/ticker/SPY")

        # BadResponse: plan timeframe limitation (ASCII & curly apostrophe) -> returns None
        monkeypatch.setattr(
            polygon_helper.RESTClient,
            "_get",
            lambda self, *a, **k: (_ for _ in ()).throw(
                BadResponse("NOT_AUTHORIZED: Your plan doesn't include this data timeframe")
            ),
        )
        assert c_explicit._get(path="/v2/aggs/ticker/SPY") is None

        monkeypatch.setattr(
            polygon_helper.RESTClient,
            "_get",
            lambda self, *a, **k: (_ for _ in ()).throw(
                BadResponse("You are not entitled to this data: plan doesn\u2019t include this data timeframe")
            ),
        )
        assert c_explicit._get(path="/v2/aggs/ticker/SPY") is None

        # BadResponse: true NOT_AUTHORIZED -> re-raises
        monkeypatch.setattr(
            polygon_helper.RESTClient,
            "_get",
            lambda self, *a, **k: (_ for _ in ()).throw(BadResponse("NOT_AUTHORIZED: invalid key")),
        )
        with pytest.raises(BadResponse):
            c_explicit._get(path="/v2/aggs/ticker/SPY")

        # BadResponse: other bad request (without 'path' kwarg) -> re-raises
        monkeypatch.setattr(
            polygon_helper.RESTClient,
            "_get",
            lambda self, *a, **k: (_ for _ in ()).throw(BadResponse("Invalid parameter")),
        )
        with pytest.raises(BadResponse):
            c_explicit._get()

        # Generic Exception -> logs and re-raises
        monkeypatch.setattr(
            polygon_helper.RESTClient,
            "_get",
            lambda self, *a, **k: (_ for _ in ()).throw(RuntimeError("socket reset")),
        )
        with pytest.raises(RuntimeError, match="socket reset"):
            c_explicit._get(path="/v2/aggs/ticker/SPY")
