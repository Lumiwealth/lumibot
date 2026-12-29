"""Independent minimum and maximum public contracts. Changes need wire tests."""

BASIC = ("market", "limit")
STOPS = (*BASIC, "stop", "stop_limit")
TRAILS = (*STOPS, "trailing_stop")
SIMPLE = ("simple",)
LINKED = (*SIMPLE, "bracket", "oco", "oto")
PACKAGES = (*LINKED, "multileg")

# Native operations (plus optional 3rd tuple of strategy-mode simulated features).
# SMART_LIMIT is always simulated in strategy mode when limit is supported.
EXPECTED = {
    "alpaca": (TRAILS, PACKAGES),
    "tradier": (STOPS, PACKAGES),
    "schwab": (STOPS, LINKED),
    "tastytrade": (STOPS, PACKAGES),
    "webull": (TRAILS, PACKAGES),
    "public": (TRAILS, PACKAGES),
    "bitunix": (BASIC, (*SIMPLE, "bracket", "oto")),
    "polymarket": (BASIC, SIMPLE),
    "tradovate": (STOPS, SIMPLE),
    "projectx": ((*BASIC, "stop"), SIMPLE, ("bracket",)),
    "kalshi": (BASIC, SIMPLE),
    "ccxt_spot": (TRAILS, SIMPLE),
    "ccxt_perp_swap": (TRAILS, SIMPLE),
    "ccxt_restricted_side": (TRAILS, SIMPLE),
    "ccxt_demo_usdm": (TRAILS, SIMPLE),
    "ccxt_no_closed_fallback": (TRAILS, SIMPLE),
}

ALPACA = {
    "stock": (TRAILS, LINKED),
    "option": (BASIC, (*SIMPLE, "multileg")),
    "crypto": ((*BASIC, "stop_limit"), SIMPLE),
    # Alpaca supports prediction contracts (Kalshi event contracts) through simple limit orders only.
    "prediction_contract": (("limit",), SIMPLE),
}

WEBULL = {
    "stock": (TRAILS, LINKED),
    "option": (STOPS, PACKAGES),
    "future": (TRAILS, SIMPLE),
    "crypto": ((*BASIC, "stop_limit"), SIMPLE),
    "prediction_contract": (("limit",), SIMPLE),
}

TASTYTRADE = {
    "stock": (STOPS, LINKED),
    "option": (STOPS, PACKAGES),
    "future": (STOPS, LINKED),
    "crypto": ((), ()),
}

PUBLIC = {
    "stock": (TRAILS, LINKED),
    "option": (STOPS, PACKAGES),
    "crypto": (STOPS, SIMPLE),
    "future": ((), ()),
}


def check_capabilities(row, expected, mode):
    if len(expected) == 3:
        types, groups, simulated_extra = expected
    else:
        types, groups = expected
        simulated_extra = ()
    simulated_features = set(simulated_extra)
    if mode == "strategy":
        if "limit" in types:
            types = (*types, "smart_limit")
            simulated_features.add("smart_limit")
        for feat in simulated_extra:
            if feat in PACKAGES and feat not in groups:
                groups = (*groups, feat)
            elif feat in TRAILS and feat not in types:
                types = (*types, feat)
    assert sorted(row["orderTypes"]) == sorted(types)
    assert sorted(row["orderClasses"]) == sorted(groups)
    assert row["atomicMultileg"] is ("multileg" in groups)
    for feature in (*TRAILS, "smart_limit", *PACKAGES[1:]):
        detail = row["features"][feature]
        assert detail["supportedInMode"] is (feature in types or feature in groups)
        if feature in types or feature in groups:
            assert detail["status"] == ("simulated" if feature in simulated_features else "native")
