"""Independent minimum and maximum public contracts. Changes need wire tests."""

BASIC = ("market", "limit")
STOPS = (*BASIC, "stop", "stop_limit")
TRAILS = (*STOPS, "trailing_stop")
SIMPLE = ("simple",)
LINKED = (*SIMPLE, "bracket", "oco", "oto")
PACKAGES = (*LINKED, "multileg")

# Native operations. SMART_LIMIT is a strategy operation only.
EXPECTED = {
    "alpaca": (TRAILS, PACKAGES),
    "tradier": (STOPS, PACKAGES),
    "schwab": (STOPS, LINKED),
    "webull": (TRAILS, PACKAGES),
    "bitunix": (BASIC, (*SIMPLE, "bracket", "oto")),
    "polymarket": (BASIC, SIMPLE),
    "tradovate": (STOPS, SIMPLE),
}

WEBULL = {
    "stock": (TRAILS, LINKED),
    "option": (STOPS, PACKAGES),
    "future": (TRAILS, SIMPLE),
    "crypto": ((*BASIC, "stop_limit"), SIMPLE),
    "prediction_contract": (("limit",), SIMPLE),
}


def check_capabilities(row, expected, mode):
    types, groups = expected
    if mode == "strategy" and "limit" in types:
        types = (*types, "smart_limit")
    assert sorted(row["orderTypes"]) == sorted(types)
    assert sorted(row["orderClasses"]) == sorted(groups)
    assert row["atomicMultileg"] is ("multileg" in groups)
    for feature in (*TRAILS, "smart_limit", *PACKAGES[1:]):
        detail = row["features"][feature]
        assert detail["supportedInMode"] is (feature in types or feature in groups)
        if feature in types or feature in groups:
            assert detail["status"] == ("simulated" if feature == "smart_limit" else "native")
