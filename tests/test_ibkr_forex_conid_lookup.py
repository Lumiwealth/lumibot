"""Unit tests for IBKR forex and spot-metal conid resolution in ibkr_helper._lookup_conid_remote.

Verifies that forex pairs (USD/JPY, USD/CAD, USD/CHF, EUR/USD) and spot metals (XAU/USD, XAG/USD)
prefer CASH / CMDTY secTypes, enforce base + quote currency matching, and never resolve to
mismatched equities/ETFs (e.g., STK symbol 'USD' poisoning forex|USD|JPY or forex|USD|USD).
"""

import pytest

from lumibot.entities import Asset
from lumibot.tools import ibkr_helper as helper


@pytest.mark.parametrize(
    "base_symbol,quote_symbol,expected_conid,search_entries,info_by_conid",
    [
        (
            "USD",
            "JPY",
            15016059,
            [
                {
                    "conid": "898278495",
                    "symbol": "USD",
                    "companyName": "PROSHARES ULTRA SEMICONDUCTORS",
                    "sections": [{"secType": "STK"}],
                },
                {"conid": "15016062", "symbol": "USD.CAD", "companyName": "USD.CAD", "sections": [{"secType": "CASH"}]},
                {"conid": "15016059", "symbol": "USD.JPY", "companyName": "USD.JPY", "sections": [{"secType": "CASH"}]},
            ],
            {
                15016062: {
                    "con_id": 15016062,
                    "symbol": "USD",
                    "local_symbol": "USD.CAD",
                    "currency": "CAD",
                    "instrument_type": "CASH",
                },
                15016059: {
                    "con_id": 15016059,
                    "symbol": "USD",
                    "local_symbol": "USD.JPY",
                    "currency": "JPY",
                    "instrument_type": "CASH",
                },
            },
        ),
        (
            "USD",
            "CAD",
            15016062,
            [
                {"conid": "898278495", "symbol": "USD", "sections": [{"secType": "STK"}]},
                {"conid": "15016059", "symbol": "USD", "sections": [{"secType": "CASH"}]},
                {"conid": "15016062", "symbol": "USD", "sections": [{"secType": "CASH"}]},
            ],
            {
                15016059: {"con_id": 15016059, "symbol": "USD", "currency": "JPY", "instrument_type": "CASH"},
                15016062: {"con_id": 15016062, "symbol": "USD", "currency": "CAD", "instrument_type": "CASH"},
            },
        ),
        (
            "USD",
            "CHF",
            15016065,
            [
                {"conid": "898278495", "symbol": "USD", "sections": [{"secType": "STK"}]},
                {"conid": "15016059", "symbol": "USD", "sections": [{"secType": "CASH"}]},
                {"conid": "15016065", "symbol": "USD", "sections": [{"secType": "CASH"}]},
            ],
            {
                15016059: {"con_id": 15016059, "symbol": "USD", "currency": "JPY", "instrument_type": "CASH"},
                15016065: {"con_id": 15016065, "symbol": "USD", "currency": "CHF", "instrument_type": "CASH"},
            },
        ),
        (
            "EUR",
            "USD",
            12087792,
            [
                {"conid": "555001", "symbol": "EUR", "sections": [{"secType": "STK"}]},
                {"conid": "12087807", "symbol": "EUR.GBP", "sections": [{"secType": "CASH"}]},
                {"conid": "12087792", "symbol": "EUR.USD", "sections": [{"secType": "CASH"}]},
            ],
            {
                12087807: {
                    "con_id": 12087807,
                    "symbol": "EUR",
                    "local_symbol": "EUR.GBP",
                    "currency": "GBP",
                    "instrument_type": "CASH",
                },
                12087792: {
                    "con_id": 12087792,
                    "symbol": "EUR",
                    "local_symbol": "EUR.USD",
                    "currency": "USD",
                    "instrument_type": "CASH",
                },
            },
        ),
        (
            "XAU",
            "USD",
            69067924,
            [
                {"conid": "416888", "symbol": "XAU", "sections": [{"secType": "IND"}]},
                {"conid": "69067999", "symbol": "XAUEUR", "sections": [{"secType": "CMDTY"}]},
                {"conid": "69067924", "symbol": "XAUUSD", "sections": [{"secType": "CMDTY"}]},
            ],
            {
                69067999: {"con_id": 69067999, "symbol": "XAUEUR", "currency": "EUR", "instrument_type": "CMDTY"},
                69067924: {"con_id": 69067924, "symbol": "XAUUSD", "currency": "USD", "instrument_type": "CMDTY"},
            },
        ),
        (
            "XAG",
            "USD",
            77124483,
            [
                {"conid": "999111", "symbol": "XAG", "sections": [{"secType": "STK"}]},
                {"conid": "77124483", "symbol": "XAGUSD", "sections": [{"secType": "CMDTY"}]},
            ],
            {
                77124483: {"con_id": 77124483, "symbol": "XAGUSD", "currency": "USD", "instrument_type": "CMDTY"},
            },
        ),
    ],
)
def test_forex_and_spot_metal_lookup_prefers_cash_cmdty_and_quote_currency(
    monkeypatch,
    base_symbol,
    quote_symbol,
    expected_conid,
    search_entries,
    info_by_conid,
):
    queries = []

    def fake_request(url, querystring=None, headers=None, timeout=None):
        if url.endswith("/secdef/search"):
            queries.append(dict(querystring or {}))
            sec_type = str((querystring or {}).get("secType") or "").upper()
            if sec_type:
                return [
                    entry
                    for entry in search_entries
                    if any(s.get("secType") == sec_type for s in (entry.get("sections") or []))
                ]
            return list(search_entries)
        if url.endswith("/info"):
            cid = int(url.rsplit("/", 2)[1])
            return info_by_conid[cid]
        raise AssertionError(f"Unexpected url: {url}")

    monkeypatch.setattr(helper, "queue_request", fake_request)
    monkeypatch.setattr(helper, "_record_negative_conid", lambda **kwargs: None)

    asset = Asset(base_symbol, asset_type=Asset.AssetType.FOREX)
    quote = Asset(quote_symbol, asset_type=Asset.AssetType.FOREX)

    resolved = helper._lookup_conid_remote(asset=asset, quote=quote, exchange=None)
    assert resolved == expected_conid
    # Must explicitly query CASH (or CMDTY for spot metals) instead of untyped search first.
    assert queries, "expected at least one secdef/search query"
    expected_first_sec_type = "CMDTY" if base_symbol in {"XAU", "XAG"} else "CASH"
    assert queries[0].get("secType") == expected_first_sec_type


def test_forex_lookup_rejects_stk_poisoning_for_usd_jpy_and_usd_usd(monkeypatch):
    """STK contracts with symbol 'USD' (e.g. 898278495) must NEVER resolve for forex USD/JPY or USD/USD."""
    stk_only_entries = [
        {
            "conid": "898278495",
            "symbol": "USD",
            "companyName": "PROSHARES ULTRA SEMICONDUCTORS",
            "sections": [{"secType": "STK"}],
        },
    ]

    def fake_request(url, querystring=None, headers=None, timeout=None):
        if url.endswith("/secdef/search"):
            return list(stk_only_entries)
        raise AssertionError(f"Should not inspect STK contract info for forex: {url}")

    negative = []
    monkeypatch.setattr(helper, "queue_request", fake_request)
    monkeypatch.setattr(helper, "_record_negative_conid", lambda **kwargs: negative.append(kwargs))

    for quote_sym in ("JPY", "USD"):
        with pytest.raises(RuntimeError, match="Unable to resolve IBKR conid"):
            helper._lookup_conid_remote(
                asset=Asset("USD", asset_type=Asset.AssetType.FOREX),
                quote=Asset(quote_sym, asset_type=Asset.AssetType.FOREX),
                exchange=None,
            )


def test_forex_lookup_rejects_wrong_quote_or_wrong_base_cash_contract(monkeypatch):
    """CASH contracts with mismatched quote (USD/CAD) or mismatched base (EUR/JPY) must be rejected for USD/JPY."""
    wrong_cash_entries = [
        {"conid": "15016062", "symbol": "USD.CAD", "sections": [{"secType": "CASH"}]},
        {"conid": "12087817", "symbol": "EUR.JPY", "sections": [{"secType": "CASH"}]},
    ]
    info_by_conid = {
        15016062: {
            "con_id": 15016062,
            "symbol": "USD",
            "local_symbol": "USD.CAD",
            "currency": "CAD",
            "instrument_type": "CASH",
        },
        12087817: {
            "con_id": 12087817,
            "symbol": "EUR",
            "local_symbol": "EUR.JPY",
            "currency": "JPY",
            "instrument_type": "CASH",
        },
    }

    def fake_request(url, querystring=None, headers=None, timeout=None):
        if url.endswith("/secdef/search"):
            return list(wrong_cash_entries)
        if url.endswith("/info"):
            cid = int(url.rsplit("/", 2)[1])
            return info_by_conid[cid]
        raise AssertionError(f"Unexpected url: {url}")

    monkeypatch.setattr(helper, "queue_request", fake_request)
    monkeypatch.setattr(helper, "_record_negative_conid", lambda **kwargs: None)

    with pytest.raises(RuntimeError, match="currency=JPY"):
        helper._lookup_conid_remote(
            asset=Asset("USD", asset_type=Asset.AssetType.FOREX),
            quote=Asset("JPY", asset_type=Asset.AssetType.FOREX),
            exchange=None,
        )


def test_forex_lookup_handles_untyped_fallback_when_typed_search_returns_empty(monkeypatch):
    """When secType=CASH search returns empty, fallback search still filters to CASH + matching quote."""
    def fake_request(url, querystring=None, headers=None, timeout=None):
        if url.endswith("/secdef/search"):
            if (querystring or {}).get("secType"):
                return []
            return [
                {"conid": "898278495", "symbol": "USD", "sections": [{"secType": "STK"}]},
                {"conid": "15016062", "symbol": "USD", "sections": [{"secType": "CASH"}]},
                {"conid": "15016059", "symbol": "USD", "sections": [{"secType": "CASH"}]},
            ]
        if url.endswith("/info"):
            cid = int(url.rsplit("/", 2)[1])
            return {
                15016062: {"con_id": 15016062, "symbol": "USD", "currency": "CAD", "instrument_type": "CASH"},
                15016059: {"con_id": 15016059, "symbol": "USD", "currency": "JPY", "instrument_type": "CASH"},
            }[cid]
        raise AssertionError(f"Unexpected url: {url}")

    monkeypatch.setattr(helper, "queue_request", fake_request)
    monkeypatch.setattr(helper, "_record_negative_conid", lambda **kwargs: None)

    resolved = helper._lookup_conid_remote(
        asset=Asset("USD", asset_type=Asset.AssetType.FOREX),
        quote=Asset("JPY", asset_type=Asset.AssetType.FOREX),
        exchange=None,
    )
    assert resolved == 15016059


def test_resolve_conid_ignores_legacy_poisoned_forex_cache_entry(monkeypatch, tmp_path):
    """Legacy unversioned forex|USD|JPY|| entries (e.g. STK 898278495) must be bypassed and re-resolved."""
    import json

    cache_dir = tmp_path / "ibkr"
    cache_dir.mkdir(parents=True, exist_ok=True)
    conids_file = cache_dir / "conids.json"
    # Pre-seed poisoned legacy unversioned forex key
    conids_file.write_text(json.dumps({"forex|USD|JPY||": 898278495}), encoding="utf-8")

    monkeypatch.setattr(helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setattr(helper, "_RUNTIME_CONID_CACHE", {"forex|USD|JPY||": 898278495})
    monkeypatch.setattr(helper, "_NEGATIVE_CONID_CACHE", {})
    monkeypatch.setattr(helper, "_NEGATIVE_CONID_CACHE_LOADED", True)

    class _NoopCache:
        enabled = False

        def ensure_local_file(self, *a, **k):
            pass

        def on_local_update(self, *a, **k):
            pass

    monkeypatch.setattr(helper, "get_backtest_cache", lambda: _NoopCache())

    remote_calls = []

    def fake_request(url, querystring=None, headers=None, timeout=None):
        remote_calls.append((url, dict(querystring or {})))
        if url.endswith("/secdef/search"):
            return [{"conid": "15016059", "symbol": "USD.JPY", "sections": [{"secType": "CASH"}]}]
        if url.endswith("/info"):
            return {
                "con_id": 15016059,
                "symbol": "USD",
                "local_symbol": "USD.JPY",
                "currency": "JPY",
                "instrument_type": "CASH",
            }
        raise AssertionError(f"Unexpected url: {url}")

    monkeypatch.setattr(helper, "queue_request", fake_request)

    usd = Asset("USD", asset_type=Asset.AssetType.FOREX)
    jpy = Asset("JPY", asset_type=Asset.AssetType.FOREX)
    first = helper._resolve_conid(asset=usd, quote=jpy, exchange=None)
    assert first == 15016059
    assert len(remote_calls) >= 1

    # Second call hits the validated forex:v2 runtime cache without another network call
    calls_before = len(remote_calls)
    second = helper._resolve_conid(asset=usd, quote=jpy, exchange=None)
    assert second == 15016059
    assert len(remote_calls) == calls_before
    persisted = json.loads(conids_file.read_text(encoding="utf-8"))
    assert persisted.get("forex:v2|USD|JPY||") == 15016059


def test_negative_conid_version_advanced_and_empty_info_does_not_record_definite_miss(monkeypatch):
    """Version-2 negative misses are stale under v3, and empty /info metadata never stores a definite no_conid miss."""
    assert helper.IBKR_CONID_NEGATIVE_LOOKUP_VERSION >= 3
    assert not helper._negative_conid_entry_is_current({"lookup_version": 2, "ts": 9999999999.0})

    def fake_request(url, querystring=None, headers=None, timeout=None):
        if url.endswith("/secdef/search"):
            return [{"conid": "15016059", "symbol": "USD", "sections": [{"secType": "CASH"}]}]
        if url.endswith("/info"):
            # Simulate unavailable /info response
            return {}
        raise AssertionError(f"Unexpected url: {url}")

    recorded_neg = []
    monkeypatch.setattr(helper, "queue_request", fake_request)
    monkeypatch.setattr(helper, "_record_negative_conid", lambda **kwargs: recorded_neg.append(kwargs))

    with pytest.raises(RuntimeError, match="Unable to resolve IBKR conid"):
        helper._lookup_conid_remote(
            asset=Asset("USD", asset_type=Asset.AssetType.FOREX),
            quote=Asset("JPY", asset_type=Asset.AssetType.FOREX),
            exchange=None,
        )
    assert recorded_neg == [], "Unavailable /info metadata must not cache a definite no_conid miss"


def test_forex_lookup_continues_when_candidate_contract_info_errors(monkeypatch):
    """An error payload from /info on one candidate must not abort searching later valid candidates or negative-cache."""
    # Case 1: first CASH USD candidate's /info returns an error payload, second candidate is valid USD.JPY
    def fake_request_with_later_valid(url, querystring=None, headers=None, timeout=None):
        if url.endswith("/secdef/search"):
            return [
                {"conid": "11111111", "symbol": "USD", "sections": [{"secType": "CASH"}]},
                {"conid": "15016059", "symbol": "USD", "sections": [{"secType": "CASH"}]},
            ]
        if url.endswith("/contract/11111111/info"):
            return {"error": "Contract details temporarily unavailable"}
        if url.endswith("/contract/15016059/info"):
            return {
                "con_id": 15016059,
                "symbol": "USD",
                "local_symbol": "USD.JPY",
                "currency": "JPY",
                "instrument_type": "CASH",
            }
        raise AssertionError(f"Unexpected url: {url}")

    monkeypatch.setattr(helper, "queue_request", fake_request_with_later_valid)
    conid = helper._lookup_conid_remote(
        asset=Asset("USD", asset_type=Asset.AssetType.FOREX),
        quote=Asset("JPY", asset_type=Asset.AssetType.FOREX),
        exchange=None,
    )
    assert conid == 15016059

    # Case 2: all candidates error on /info -> lookup fails without negative caching (non-definite)
    def fake_request_all_info_error(url, querystring=None, headers=None, timeout=None):
        if url.endswith("/secdef/search"):
            return [{"conid": "11111111", "symbol": "USD", "sections": [{"secType": "CASH"}]}]
        if url.endswith("/info"):
            return {"error": "Gateway timeout"}
        raise AssertionError(f"Unexpected url: {url}")

    recorded_neg = []
    monkeypatch.setattr(helper, "queue_request", fake_request_all_info_error)
    monkeypatch.setattr(helper, "_record_negative_conid", lambda **kwargs: recorded_neg.append(kwargs))
    with pytest.raises(RuntimeError, match="Unable to resolve IBKR conid"):
        helper._lookup_conid_remote(
            asset=Asset("USD", asset_type=Asset.AssetType.FOREX),
            quote=Asset("JPY", asset_type=Asset.AssetType.FOREX),
            exchange=None,
        )
    assert recorded_neg == [], "Erroring /info lookup must be treated as non-definite (no negative cache)"
