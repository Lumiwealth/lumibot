"""Regression tests for Black-Scholes ITM put IV bounds, 0DTE/zero-vol payoffs, and safe model lookup."""

import math

import pytest

from lumibot.tools import black_scholes as bs


def test_itm_put_implied_volatility_with_positive_interest_rate_does_not_collapse():
    """ITM European puts with K*exp(-rT) - S < P < K - S must recover true IV and Greeks."""
    cases = [
        # (S, K, r_pct, days, true_iv)
        (500.0, 560.0, 5.0, 180.0, 20.0),
        (500.0, 540.0, 5.0, 30.0, 15.0),
        (100.0, 120.0, 6.0, 365.0, 18.0),
    ]
    for S, K, r_pct, days, true_iv in cases:
        exact = bs.BS([S, K, r_pct, days], volatility=true_iv)
        put_price = exact.putPrice
        discounted_floor = K * math.exp(-(r_pct / 100.0) * (days / 365.0)) - S
        undiscounted_intrinsic = K - S
        # Confirm these cases specifically fall in the previously broken gap
        assert discounted_floor < put_price < undiscounted_intrinsic

        fast = bs.bs_iv_and_greeks(S, K, r_pct, days, put_price, is_call=False)
        assert fast is not None
        assert fast["implied_volatility"] == pytest.approx(true_iv, abs=0.05)
        assert fast["delta"] == pytest.approx(exact.putDelta, abs=1e-3)
        assert fast["gamma"] == pytest.approx(exact.gamma, abs=1e-4)
        assert fast["vega"] == pytest.approx(exact.vega, abs=1e-2)

        many = bs.implied_volatility_bs_many([S], [K], [r_pct], [days], [round(put_price, 6)], [False])
        assert float(many[0]) == pytest.approx(true_iv, abs=0.05)

        cls_solved = bs.BS([S, K, r_pct, days], putPrice=put_price)
        assert cls_solved.impliedVolatility == pytest.approx(true_iv, abs=0.05)
        assert fast["implied_volatility"] == cls_solved.impliedVolatility
        assert float(many[0]) == cls_solved.impliedVolatility


def test_option_price_below_discounted_floor_returns_min_iv():
    """Prices genuinely below the discounted European lower bound still short-circuit to 0.001."""
    S, K, r_pct, days = 500.0, 560.0, 5.0, 180.0
    disc_k = K * math.exp(-(r_pct / 100.0) * (days / 365.0))
    below_put_floor = round(disc_k - S - 1.0, 4)
    assert bs._implied_volatility_bs([S, K, r_pct, days], putPrice=below_put_floor) == 0.001
    assert float(bs.implied_volatility_bs_many([S], [K], [r_pct], [days], [below_put_floor], [False])[0]) == 0.001

    # Call below discounted floor S - K*exp(-rT)
    S_c, K_c = 560.0, 500.0
    disc_kc = K_c * math.exp(-(r_pct / 100.0) * (days / 365.0))
    below_call_floor = round(S_c - disc_kc - 1.0, 4)
    assert bs._implied_volatility_bs([S_c, K_c, r_pct, days], callPrice=below_call_floor) == 0.001
    assert float(bs.implied_volatility_bs_many([S_c], [K_c], [r_pct], [days], [below_call_floor], [True])[0]) == 0.001


def test_zero_dte_bs_payoffs_and_deltas_are_not_overwritten():
    """0DTE (daysToExpiration == 0) must return intrinsic payoffs and binary deltas, never 0.5*(S-K)."""
    # ITM call / OTM put
    itm_call = bs.BS([110.0, 100.0, 5.0, 0.0], volatility=20.0)
    assert itm_call.callPrice == pytest.approx(10.0, abs=1e-9)
    assert itm_call.putPrice == pytest.approx(0.0, abs=1e-9)
    assert itm_call.callDelta == pytest.approx(1.0, abs=1e-9)
    assert itm_call.putDelta == pytest.approx(0.0, abs=1e-9)
    assert itm_call.callDelta2 == pytest.approx(-1.0, abs=1e-9)
    assert itm_call.putDelta2 == pytest.approx(0.0, abs=1e-9)

    # OTM call / ITM put
    itm_put = bs.BS([90.0, 100.0, 5.0, 0.0], volatility=20.0)
    assert itm_put.callPrice == pytest.approx(0.0, abs=1e-9)
    assert itm_put.putPrice == pytest.approx(10.0, abs=1e-9)
    assert itm_put.callDelta == pytest.approx(0.0, abs=1e-9)
    assert itm_put.putDelta == pytest.approx(-1.0, abs=1e-9)
    assert itm_call.callTheta == 0.0 and itm_call.putTheta == 0.0 and itm_call.gamma == 0.0
    assert itm_put.callTheta == 0.0 and itm_put.putTheta == 0.0 and itm_put.gamma == 0.0
    assert itm_call.exerciceProbability == 1.0
    assert itm_put.exerciceProbability == 0.0

    # Explicit numeric volatility=0.0 must initialize the model (not leave attributes None)
    # and use the discounted deterministic payoff, carry theta, and exact rho at positive time.
    zero_vol_pos_t = bs.BS([110.0, 100.0, 5.0, 365.0], volatility=0.0)
    disc_k = 100.0 * math.exp(-0.05)
    assert zero_vol_pos_t.callPrice == pytest.approx(110.0 - disc_k, abs=1e-9)
    assert zero_vol_pos_t.putPrice == pytest.approx(0.0, abs=1e-9)
    assert zero_vol_pos_t.callTheta == pytest.approx(-0.05 * disc_k / 365.0, abs=1e-6)
    assert zero_vol_pos_t.callRho == pytest.approx(disc_k / 100.0, abs=1e-6)
    assert zero_vol_pos_t.putRho == pytest.approx(0.0, abs=1e-9)
    assert zero_vol_pos_t.gamma == 0.0
    assert zero_vol_pos_t.exerciceProbability == 1.0


def test_zero_dte_gk_and_me_payoffs_and_deltas_are_not_overwritten():
    """GK and Me 0DTE options must also return intrinsic payoffs, binary deltas, and finite 0 Greeks."""
    gk = bs.GK([1.20, 1.10, 3.0, 1.0, 0.0], volatility=15.0)
    assert gk.callPrice == pytest.approx(0.10, abs=1e-9)
    assert gk.putPrice == pytest.approx(0.0, abs=1e-9)
    assert gk.callDelta == pytest.approx(1.0, abs=1e-9)
    assert gk.putDelta == pytest.approx(0.0, abs=1e-9)
    assert gk.callTheta == 0.0 and gk.putTheta == 0.0 and gk.gamma == 0.0
    assert gk.exerciceProbability == 1.0
    assert bs.GK([1.05, 1.10, 3.0, 1.0, 0.0], volatility=15.0).exerciceProbability == 0.0

    me = bs.Me([110.0, 100.0, 5.0, 2.0, 0.0], volatility=20.0)
    assert me.callPrice == pytest.approx(10.0, abs=1e-9)
    assert me.putPrice == pytest.approx(0.0, abs=1e-9)
    assert me.callDelta == pytest.approx(1.0, abs=1e-9)
    assert me.putDelta == pytest.approx(0.0, abs=1e-9)
    assert me.callTheta == 0.0 and me.putTheta == 0.0 and me.gamma == 0.0
    assert me.exerciceProbability == 1.0
    assert bs.Me([90.0, 100.0, 5.0, 2.0, 0.0], volatility=20.0).exerciceProbability == 0.0


def test_zero_strike_raises_zero_division_error_even_at_zero_dte():
    with pytest.raises(ZeroDivisionError):
        bs.BS([100.0, 0.0, 5.0, 0.0], volatility=20.0)


def test_implied_volatility_rejects_arbitrary_class_name_no_eval_injection():
    """impliedVolatility must not evaluate arbitrary expressions via eval(className)."""
    with pytest.raises(ValueError, match="Unsupported pricing model"):
        bs.impliedVolatility("object", [100, 100, 5, 30], callPrice=2.0)
