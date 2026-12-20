from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

from lumibot.entities import Asset


def _mnq_june_2026_chain():
    return {
        "MNQ": [
            {"symbol": "MNQ", "conid": 770561201, "expirationDate": 20260618, "ltd": 20260618},
            {"symbol": "MNQ", "conid": 793356225, "expirationDate": 20260918, "ltd": 20260918},
            {"symbol": "MNQ", "conid": 815824267, "expirationDate": 20261218, "ltd": 20261218},
        ]
    }


def _stub_cache():
    class _StubCache:
        enabled = False

        def ensure_local_file(self, path, payload=None):
            return

        def on_local_update(self, path, payload=None):
            return

    return _StubCache()


def test_futures_exchange_resolution_hydrates_shared_cache_once(monkeypatch, tmp_path):
    import json
    import lumibot.tools.ibkr_helper as helper

    monkeypatch.setattr(helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setattr(helper, "_FUTURES_EXCHANGE_CACHE", {})
    monkeypatch.setattr(helper, "_FUTURES_EXCHANGE_CACHE_LOADED", False)
    downloads = []

    class SharedCache:
        def ensure_local_file(self, path, payload=None):
            downloads.append((path, payload))
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps({"GC": "COMEX", "MGC": "COMEX", "ES": "CME"}))

    monkeypatch.setattr(helper, "get_backtest_cache", SharedCache)
    monkeypatch.setattr(helper, "queue_request", lambda **kwargs: pytest.fail("warm exchange queried IBKR"))
    assert helper._resolve_futures_exchange("GC") == "COMEX"
    assert helper._resolve_futures_exchange("MGC") == "COMEX"
    assert helper._resolve_futures_exchange("ES") == "CME"
    assert downloads == [(tmp_path / "ibkr" / "futures_exchanges.json", {"provider": "ibkr", "type": "futures_exchanges"})]


@pytest.mark.parametrize("unavailable", ["missing", "error"])
def test_futures_exchange_resolution_retains_provider_fallback(monkeypatch, tmp_path, unavailable):
    import lumibot.tools.ibkr_helper as helper

    monkeypatch.setattr(helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setattr(helper, "_FUTURES_EXCHANGE_CACHE", {})
    monkeypatch.setattr(helper, "_FUTURES_EXCHANGE_CACHE_LOADED", False)

    class SharedCache:
        def ensure_local_file(self, path, payload=None):
            if unavailable == "error":
                raise OSError("cache unavailable")

        def on_local_update(self, path, payload=None):
            pass

    monkeypatch.setattr(helper, "get_backtest_cache", SharedCache)
    calls = []
    monkeypatch.setattr(helper, "queue_request", lambda **kwargs: calls.append(kwargs) or [{"symbol": "GC", "description": "Gold", "sections": [{"secType": "FUT", "exchange": "COMEX", "months": "DEC26"}]}])
    assert helper._resolve_futures_exchange("GC") == "COMEX"
    assert len(calls) == 1


def test_ibkr_helper_future_requires_expiration(monkeypatch, tmp_path):
    import lumibot.tools.ibkr_helper as ibkr_helper

    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())

    def fake_queue_request(url: str, querystring, headers=None, timeout=None):
        raise AssertionError(f"Should not attempt remote calls for invalid futures asset: {url}")

    monkeypatch.setattr(ibkr_helper, "queue_request", fake_queue_request)

    asset = Asset(symbol="MES", asset_type="future")
    start = datetime(2025, 1, 1, tzinfo=timezone.utc)
    end = datetime(2025, 1, 1, 0, 1, tzinfo=timezone.utc)

    with pytest.raises(ValueError, match="futures require an explicit expiration"):
        ibkr_helper.get_price_data(asset=asset, quote=None, timestep="minute", start_dt=start, end_dt=end)


def test_ibkr_helper_future_applies_contract_multiplier_and_min_tick(monkeypatch, tmp_path):
    import lumibot.tools.ibkr_helper as ibkr_helper

    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())

    class _StubCache:
        def ensure_local_file(self, path, payload=None):
            return

        def on_local_update(self, path, payload=None):
            return

    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _StubCache())
    monkeypatch.setattr(ibkr_helper, "_resolve_conid", lambda *, asset, quote, exchange: 999)
    monkeypatch.setattr(ibkr_helper, "_fetch_contract_info", lambda conid: {"multiplier": "5", "minTick": "0.25"})

    asset = Asset(symbol="MES", asset_type=Asset.AssetType.FUTURE, expiration=datetime(2025, 12, 19).date())
    assert asset.multiplier == 1
    assert getattr(asset, "min_tick", None) is None

    ibkr_helper._maybe_apply_future_contract_metadata(asset=asset, exchange="CME")

    assert asset.multiplier == 5
    assert getattr(asset, "min_tick", None) == pytest.approx(0.25, rel=1e-12)

    cache_file = tmp_path / "ibkr" / "future" / "contracts" / "CONID_999.json"
    assert cache_file.exists()


def test_ibkr_helper_resolve_conid_accepts_usd_key_for_futures(monkeypatch, tmp_path):
    import json
    from datetime import date

    import lumibot.tools.ibkr_helper as ibkr_helper

    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())

    class _StubCache:
        def ensure_local_file(self, path, payload=None):
            return

        def on_local_update(self, path, payload=None):
            return

    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _StubCache())

    def _fail_lookup(*, asset, quote, exchange):  # noqa: ANN001
        raise AssertionError("Should not call remote conid lookup when a cached USD-key exists")

    monkeypatch.setattr(ibkr_helper, "_lookup_conid_remote", _fail_lookup)

    conids_path = tmp_path / "ibkr" / "conids.json"
    conids_path.parent.mkdir(parents=True, exist_ok=True)
    conids_path.write_text(json.dumps({"future|MES|USD|CME|20251219": 730283085}), encoding="utf-8")

    asset = Asset(symbol="MES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 12, 19))
    assert ibkr_helper._resolve_conid(asset=asset, quote=None, exchange="CME") == 730283085


@pytest.mark.parametrize(
    "root",
    [
        "BRR",        # CME CF Bitcoin Reference Rate (IBKR root; 'regular' BTC futures)
        "MBT",        # Micro Bitcoin
        "ETHUSDRR",   # CME CF Ether-Dollar Reference Rate (IBKR root; 'regular' ETH futures)
        "MET",        # Micro Ether
        # EUR variants
        "BTCEURRR",
        "ETHEURRR",
        "EBMEUR",
        "EEM",
    ],
)
def test_ibkr_helper_crypto_futures_contract_expirations_use_last_friday(root):
    """Crypto futures expire on the last Friday trading day of the month (holiday-adjusted)."""
    from datetime import date

    import lumibot.tools.ibkr_helper as ibkr_helper

    assert ibkr_helper._contract_expiration_date(root, year=2024, month=12) == date(2024, 12, 27)
    # Good Friday 2024-03-29 -> expiry shifts to Thursday 2024-03-28.
    assert ibkr_helper._contract_expiration_date(root, year=2024, month=3) == date(2024, 3, 28)


def test_ibkr_helper_cont_future_segments_resolve_crypto_futures_expirations(monkeypatch, tmp_path):
    """Regression: IBKR cont_future must not compute third-Friday expirations for crypto futures."""
    import json
    from datetime import date, datetime, timezone

    import lumibot.tools.ibkr_helper as ibkr_helper
    from lumibot.tools import futures_roll

    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())

    class _StubCache:
        enabled = False

        def ensure_local_file(self, path, payload=None):
            return

        def on_local_update(self, path, payload=None):
            return

    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _StubCache())

    def _fail_lookup(*, asset, quote, exchange):  # noqa: ANN001
        raise AssertionError("Should not call remote conid lookup when a cached USD-key exists")

    monkeypatch.setattr(ibkr_helper, "_lookup_conid_remote", _fail_lookup)

    # Only the correct expiry exists in the registry.
    conids_path = tmp_path / "ibkr" / "conids.json"
    conids_path.parent.mkdir(parents=True, exist_ok=True)
    conids_path.write_text(json.dumps({"future|MBT|USD|CME|20241227": 605997194}), encoding="utf-8")

    # Keep the schedule deterministic and focused on the failing month.
    def _fake_schedule(asset, start, end, year_digits=2):  # noqa: ANN001
        return [("MBTZ24", start, end)]

    monkeypatch.setattr(futures_roll, "build_roll_schedule", _fake_schedule)

    segments = ibkr_helper._resolve_cont_future_segments(
        asset=Asset("MBT", asset_type=Asset.AssetType.CONT_FUTURE),
        start_dt=datetime(2024, 12, 1, tzinfo=timezone.utc),
        end_dt=datetime(2024, 12, 2, tzinfo=timezone.utc),
        exchange="CME",
    )

    assert segments, "Expected at least one cont_future segment"
    contract_asset = segments[0][0]
    assert contract_asset.asset_type == "future"
    assert contract_asset.expiration == date(2024, 12, 27)


def test_ibkr_helper_future_conid_uses_same_month_ibkr_listing_for_holiday_mismatch(monkeypatch, tmp_path):
    """Regression: MNQM26 is listed by IBKR as 20260618 while the old synthetic anchor computed 20260619."""
    import lumibot.tools.ibkr_helper as ibkr_helper

    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", _stub_cache)
    monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
    monkeypatch.setattr(ibkr_helper, "_is_future_or_current_expiration", lambda value: True)
    negative_key = ibkr_helper.IbkrConidKey("future", "MNQ", "", "CME", "20260619").to_key()
    monkeypatch.setattr(
        ibkr_helper,
        "_NEGATIVE_CONID_CACHE",
        {
            negative_key: {
                "ts": 1777509385.2244134,
                "reason": "no_conid",
                "message": "stale exact-date miss",
            }
        },
    )

    calls = []

    def fake_queue_request(url: str, querystring, headers=None, timeout=None):
        calls.append(dict(querystring))
        assert querystring["symbols"] == "MNQ"
        assert querystring["exchange"] == "CME"
        return _mnq_june_2026_chain()

    monkeypatch.setattr(ibkr_helper, "queue_request", fake_queue_request)

    asset = Asset("MNQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 6, 19))
    mapping = {}
    keys_added = set()

    conid = ibkr_helper._lookup_conid_future(asset=asset, exchange="CME", mapping=mapping, keys_added=keys_added)

    assert conid == 770561201
    assert calls, "A future-dated stale negative cache entry must not block a fresh IBKR lookup"
    assert getattr(asset, "_ibkr_resolved_expiration") == date(2026, 6, 18)
    assert mapping["future|MNQ||CME|20260618"] == 770561201
    assert mapping["future|MNQ|USD|CME|20260618"] == 770561201
    assert mapping["future|MNQ||CME|20260619"] == 770561201
    assert mapping["future|MNQ|USD|CME|20260619"] == 770561201
    assert negative_key not in ibkr_helper._NEGATIVE_CONID_CACHE


def test_ibkr_helper_cont_future_segments_use_ibkr_listed_mnq_expiration(monkeypatch, tmp_path):
    """The cont_future segment should fetch history using the IBKR-listed contract date, not the stale anchor."""
    import lumibot.tools.ibkr_helper as ibkr_helper
    from lumibot.tools import futures_roll

    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", _stub_cache)
    monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE", {})

    def fake_queue_request(url: str, querystring, headers=None, timeout=None):
        assert querystring["symbols"] == "MNQ"
        assert querystring["exchange"] == "CME"
        return _mnq_june_2026_chain()

    monkeypatch.setattr(ibkr_helper, "queue_request", fake_queue_request)

    def fake_schedule(asset, start, end, year_digits=2):  # noqa: ANN001
        return [("MNQM26", start, end)]

    monkeypatch.setattr(futures_roll, "build_roll_schedule", fake_schedule)

    segments = ibkr_helper._resolve_cont_future_segments(
        asset=Asset("MNQ", asset_type=Asset.AssetType.CONT_FUTURE),
        start_dt=datetime(2026, 4, 22, tzinfo=timezone.utc),
        end_dt=datetime(2026, 4, 29, tzinfo=timezone.utc),
        exchange="CME",
    )

    assert segments, "Expected MNQ cont_future to resolve to an explicit contract segment"
    contract_asset, seg_start, seg_end = segments[0]
    assert contract_asset.asset_type == "future"
    assert contract_asset.expiration == date(2026, 6, 18)
    assert seg_start == datetime(2026, 4, 22, tzinfo=timezone.utc)
    assert seg_end == datetime(2026, 4, 29, tzinfo=timezone.utc)


def test_cme_fx_futures_use_ibkr_root_symbols(monkeypatch, tmp_path):
    """Oct 7 2026: 6E and 6J failed with 'No futures contracts returned for 6E on CME'.
    IBKR lists CME FX futures under the currency (EUR, JPY), not the Globex code. The
    registry keys keep the symbol the strategy used, and an old negative entry for the
    Globex code must not block the corrected lookup."""
    import lumibot.tools.ibkr_helper as ibkr_helper

    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", _stub_cache)
    monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
    monkeypatch.setattr(ibkr_helper, "_is_future_or_current_expiration", lambda value: True)
    old_negative = ibkr_helper.IbkrConidKey("future", "6E", "", "CME", "").to_key()
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE",
                        {old_negative: {"ts": 1791354173.0, "reason": "no_contracts",
                                        "message": "No futures contracts returned for 6E on CME"}})

    calls = []

    def fake_queue_request(url: str, querystring, headers=None, timeout=None):
        calls.append(dict(querystring))
        if querystring["symbols"] != "EUR":
            return {}
        return {"EUR": [{"symbol": "EUR", "conid": 532281583, "underlyingConid": 12087792,
                         "expirationDate": 20261214, "ltd": 20261214}]}

    monkeypatch.setattr(ibkr_helper, "queue_request", fake_queue_request)

    asset = Asset("6E", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 12, 14))
    mapping = {}
    conid = ibkr_helper._lookup_conid_future(asset=asset, exchange="CME", mapping=mapping, keys_added=set())

    assert conid == 532281583
    assert calls[0]["symbols"] == "EUR"
    assert mapping["future|6E||CME|20261214"] == 532281583


def test_ibkr_helper_contract_info_lookup_runs_once_per_contract_even_when_it_fails(monkeypatch, tmp_path):
    """Contract details are looked up once per contract per run, even when the lookup
    returns nothing or errors. A failed lookup used to be retried on every price request,
    which added a downloader round trip to every bar of a long futures backtest."""
    import lumibot.tools.ibkr_helper as ibkr_helper

    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    monkeypatch.setattr(ibkr_helper, "_CONTRACT_INFO_MEMO", {}, raising=False)

    class _StubCache:
        def ensure_local_file(self, path, payload=None):
            return

        def on_local_update(self, path, payload=None):
            return

    calls = []

    def failing_lookup(conid):
        calls.append(conid)
        if len(calls) % 2:
            return {}
        raise RuntimeError("IBKR contract info error: transient")

    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", lambda: _StubCache())
    monkeypatch.setattr(ibkr_helper, "_resolve_conid", lambda *, asset, quote, exchange: 4242)
    monkeypatch.setattr(ibkr_helper, "_fetch_contract_info", failing_lookup)

    asset = Asset(symbol="CL", asset_type=Asset.AssetType.FUTURE, expiration=datetime(2026, 10, 20).date())
    for _ in range(5):
        ibkr_helper._maybe_apply_future_contract_metadata(asset=asset, exchange="NYMEX")

    assert calls == [4242]


def test_failed_futures_exchange_lookup_is_not_queued_again_in_the_same_run(monkeypatch):
    """Why: on 2026-11-20 the downloader queue sat still and a 3-month MNQ backtest waited the
    full 30-minute lookup deadline twice for the same root before trading. One failed lookup
    per root per process is enough; later requests reuse the same fallback exchange."""
    import lumibot.tools.ibkr_helper as ibkr_helper

    calls = []

    def failing_lookup(symbol):
        calls.append(symbol)
        raise RuntimeError("Downloader request exceeded its total queue deadline")

    monkeypatch.setattr(ibkr_helper, "_resolve_futures_exchange", failing_lookup)
    monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_FALLBACK_THIS_RUN", {})
    monkeypatch.delenv("IBKR_FUTURES_EXCHANGE", raising=False)

    asset = Asset(symbol="MNQ", asset_type="cont_future")
    first = ibkr_helper._auto_futures_exchange(asset)
    second = ibkr_helper._auto_futures_exchange(asset)

    assert first == second == ibkr_helper.IBKR_DEFAULT_FUTURES_EXCHANGE_FALLBACK.strip().upper()
    assert calls == ["MNQ"]
    # A different root still gets its own lookup.
    ibkr_helper._auto_futures_exchange(Asset(symbol="MGC", asset_type="cont_future"))
    assert calls == ["MNQ", "MGC"]


def test_successful_futures_exchange_lookup_is_not_memoized_as_a_fallback(monkeypatch):
    import lumibot.tools.ibkr_helper as ibkr_helper

    monkeypatch.setattr(ibkr_helper, "_resolve_futures_exchange", lambda symbol: "COMEX")
    monkeypatch.setattr(ibkr_helper, "_FUTURES_EXCHANGE_FALLBACK_THIS_RUN", {})
    assert ibkr_helper._auto_futures_exchange(Asset(symbol="GC", asset_type="cont_future")) == "COMEX"
    assert ibkr_helper._FUTURES_EXCHANGE_FALLBACK_THIS_RUN == {}


def test_resolve_futures_exchange_re_resolves_stale_cached_multi_exchange(monkeypatch, tmp_path):
    """A stale 'CME;ICEUS' entry persisted before multi-exchange splitting must not poison lookups."""
    import json
    import lumibot.tools.ibkr_helper as helper

    monkeypatch.setattr(helper, "LUMIBOT_CACHE_FOLDER", str(tmp_path))
    monkeypatch.setattr(helper, "_FUTURES_EXCHANGE_CACHE", {})
    monkeypatch.setattr(helper, "_FUTURES_EXCHANGE_CACHE_LOADED", False)

    class SharedCache:
        def ensure_local_file(self, path, payload=None):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps({"6A": "CME;ICEUS", "6B": "CME;ICEUS"}))

        def on_local_update(self, path, payload=None):
            return

    monkeypatch.setattr(helper, "get_backtest_cache", SharedCache)
    calls = []
    monkeypatch.setattr(
        helper,
        "queue_request",
        lambda **kwargs: calls.append(kwargs)
        or [{"symbol": "AUD", "sections": [{"secType": "FUT", "exchange": "CME;ICEUS"}]}],
    )
    assert helper._resolve_futures_exchange("6A") == "CME"
    assert len(calls) == 1
    assert helper._FUTURES_EXCHANGE_CACHE["6A"] == "CME"


@pytest.mark.parametrize(
    "globex_symbol,ibkr_root,conid",
    [
        ("BTC", "BRR", 751356958),
        ("ETH", "ETHUSDRR", 751357003),
    ],
)
def test_cme_crypto_futures_btc_and_eth_use_ibkr_root_aliases(monkeypatch, tmp_path, globex_symbol, ibkr_root, conid):
    """IBKR lists CME Bitcoin/Ether futures under BRR and ETHUSDRR, not BTC/ETH."""
    import lumibot.tools.ibkr_helper as ibkr_helper

    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", _stub_cache)
    monkeypatch.setattr(ibkr_helper, "_RUNTIME_CONID_CACHE", {})
    monkeypatch.setattr(ibkr_helper, "_NEGATIVE_CONID_CACHE_LOADED", True)
    monkeypatch.setattr(ibkr_helper, "_is_future_or_current_expiration", lambda value: True)
    old_negative = ibkr_helper.IbkrConidKey("future", globex_symbol, "", "CME", "").to_key()
    monkeypatch.setattr(
        ibkr_helper,
        "_NEGATIVE_CONID_CACHE",
        {old_negative: {"ts": 1791354173.0, "reason": "no_contracts", "message": "stale unaliased miss"}},
    )

    calls = []

    def fake_queue_request(url: str, querystring, headers=None, timeout=None):
        calls.append(dict(querystring))
        if querystring["symbols"] != ibkr_root:
            return {querystring["symbols"]: []}
        return {
            ibkr_root: [
                {
                    "symbol": ibkr_root,
                    "conid": conid,
                    "expirationDate": 20261224,
                    "ltd": 20261224,
                }
            ]
        }

    monkeypatch.setattr(ibkr_helper, "queue_request", fake_queue_request)

    asset = Asset(globex_symbol, asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 12, 24))
    mapping = {}
    resolved = ibkr_helper._lookup_conid_future(asset=asset, exchange="CME", mapping=mapping, keys_added=set())

    assert resolved == conid
    assert calls[0]["symbols"] == ibkr_root
    assert mapping[f"future|{globex_symbol}||CME|20261224"] == conid


@pytest.mark.parametrize(
    "symbol,exchange,target_date,actual_expiry",
    [
        ("HO", "NYMEX", date(2025, 12, 31), "20251231"),
        ("RB", "NYMEX", date(2025, 12, 31), "20251231"),
        ("MNG", "NYMEX", date(2025, 11, 24), "20251124"),
        ("MHG", "COMEX", date(2025, 2, 26), "20250226"),
    ],
)
def test_prior_month_futures_tws_lookup_queries_exact_last_trade_date(
    monkeypatch, tmp_path, symbol, exchange, target_date, actual_expiry
):
    """HO, RB, MNG, and MHG expire in the month before delivery and must query TWS by YYYYMMDD."""
    import lumibot.tools.ibkr_helper as ibkr_helper

    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", _stub_cache)
    calls = []

    def fake_queue_request(*, url, querystring, timeout=None, max_timeout_attempts=None):
        calls.append(dict(querystring))
        return {
            "contracts": [
                {
                    "symbol": symbol,
                    "exchange": exchange,
                    "secType": "FUT",
                    "currency": "USD",
                    "expiry": actual_expiry,
                    "conid": 700001,
                }
            ]
        }

    monkeypatch.setattr(ibkr_helper, "queue_request", fake_queue_request)

    asset = Asset(symbol, asset_type=Asset.AssetType.FUTURE, expiration=target_date)
    mapping = {}
    conid = ibkr_helper._lookup_conid_future_tws(asset=asset, exchange=exchange, mapping=mapping, keys_added=set())

    assert conid == 700001
    assert calls == [{"symbol": symbol, "exchange": exchange, "currency": "USD", "expiry": actual_expiry}]
    assert mapping[f"future|{symbol}||" + f"{exchange}|{actual_expiry}"] == 700001


def test_prior_month_futures_tws_lookup_falls_back_to_month_on_holiday_shift(monkeypatch, tmp_path):
    """CLM26 computed expiry 2026-05-20 vs real IBKR expiry 2026-05-19 (Memorial Day shift)."""
    import lumibot.tools.ibkr_helper as ibkr_helper

    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", _stub_cache)
    calls = []

    def fake_queue_request(*, url, querystring, timeout=None, max_timeout_attempts=None):
        calls.append(dict(querystring))
        if querystring["expiry"] == "20260520":
            return {"contracts": []}
        assert querystring["expiry"] == "202605"
        return {
            "contracts": [
                # Delivery-month alias for CLK26 (last traded in April) beside CLM26 (last traded in May).
                {
                    "symbol": "CL",
                    "exchange": "NYMEX",
                    "secType": "FUT",
                    "currency": "USD",
                    "expiry": "20260421",
                    "conid": 304037451,
                },
                {
                    "symbol": "CL",
                    "exchange": "NYMEX",
                    "secType": "FUT",
                    "currency": "USD",
                    "expiry": "20260519",
                    "conid": 296574762,
                },
            ]
        }

    monkeypatch.setattr(ibkr_helper, "queue_request", fake_queue_request)

    asset = Asset("CL", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 5, 20))
    mapping = {}
    conid = ibkr_helper._lookup_conid_future_tws(asset=asset, exchange="NYMEX", mapping=mapping, keys_added=set())

    assert conid == 296574762
    assert [c["expiry"] for c in calls] == ["20260520", "202605"]
    assert getattr(asset, "_ibkr_resolved_expiration") == date(2026, 5, 19)
    assert mapping["future|CL||NYMEX|20260519"] == 296574762


def test_prior_month_futures_tws_lookup_rejects_ambiguous_month_fallback(monkeypatch, tmp_path):
    """Negative control: two contracts inside the same target month must still fail closed."""
    import lumibot.tools.ibkr_helper as ibkr_helper

    monkeypatch.setattr(ibkr_helper, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    monkeypatch.setattr(ibkr_helper, "get_backtest_cache", _stub_cache)

    def fake_queue_request(*, url, querystring, timeout=None, max_timeout_attempts=None):
        if querystring["expiry"] == "20260520":
            return {"contracts": []}
        return {
            "contracts": [
                {"symbol": "CL", "exchange": "NYMEX", "secType": "FUT", "currency": "USD", "expiry": "20260518", "conid": 1},
                {"symbol": "CL", "exchange": "NYMEX", "secType": "FUT", "currency": "USD", "expiry": "20260519", "conid": 2},
            ]
        }

    monkeypatch.setattr(ibkr_helper, "queue_request", fake_queue_request)
    asset = Asset("CL", asset_type=Asset.AssetType.FUTURE, expiration=date(2026, 5, 20))
    with pytest.raises(RuntimeError, match="ambiguous TWS futures contract identity"):
        ibkr_helper._lookup_conid_future_tws(asset=asset, exchange="NYMEX", mapping={}, keys_added=set())
