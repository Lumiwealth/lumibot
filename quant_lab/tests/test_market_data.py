import json
from datetime import UTC, date, datetime, timedelta
from unittest.mock import Mock, patch

import pytest
import requests
from alpaca.data.timeframe import TimeFrame
from pydantic import ValidationError

from quant_lab.config.settings import ConfigurationError, Settings
from quant_lab.data.examples import example_chain
from quant_lab.data.models import AssetClass, Candle, OptionChain
from quant_lab.data.providers.alpaca import AlpacaProvider
from quant_lab.data.providers.base import Capability, DataRequest
from quant_lab.data.providers.transport import ProviderError, ReadOnlySession, ReadPolicy
from quant_lab.data.scan_cli import export_results
from quant_lab.data.scanner import ScanFilters, scan
from quant_lab.data.storage.local import MarketStore

NOW = datetime(2026, 12, 19, 15, tzinfo=UTC)
START = date(2026, 12, 19)
END = date(2027, 2, 1)
SYMBOL = "SPY270115C00500000"


def contract_raw(symbol=SYMBOL):
    return dict(
        symbol=symbol,
        underlying_symbol="SPY",
        expiration_date="2027-01-15",
        strike_price="500",
        type="call",
        style="american",
        size="100",
        multiplier="100",
        tradable=True,
        status="active",
        open_interest="1000",
        open_interest_date="2026-12-18",
        deliverables=[{"type": "equity"}],
    )


@pytest.fixture
def adapter():
    stock, option, trading = Mock(), Mock(), Mock()
    trading.get_option_contracts.return_value = {"option_contracts": [contract_raw()]}
    stock.get_stock_latest_trade.return_value = {"SPY": {"p": 500, "t": NOW.isoformat()}}
    option.get_option_chain.return_value = {
        SYMBOL: {
            "latestQuote": {"bp": 4.9, "ap": 5.1, "bs": 10, "as": 12, "t": NOW.isoformat()},
            "greeks": {"delta": 0.5},
            "impliedVolatility": 0.2,
        }
    }
    settings = Settings(alpaca_api_key="synthetic", alpaca_api_secret="synthetic")
    return AlpacaProvider(settings, clients=(stock, option, trading), clock=lambda: NOW)


def test_normalized_chain_uses_basic_feeds_without_optional_credentials(adapter):
    chain = adapter.chain("SPY", START, END)
    row = chain.observations[0]
    assert row.contract.metadata.open_interest == 1000
    assert row.contract.metadata.open_interest_date == date(2026, 12, 18)
    assert row.contract.strike == 500
    assert row.quote.bid_size == 10
    assert row.greeks.delta == 0.5
    assert row.volume is None  # Latest trade size is never substituted for daily volume.
    assert row.analytics_time is None
    assert row.quote.provenance.nature == ("indicative",)
    assert "exchange" not in row.quote.provenance.nature
    assert adapter._option.get_option_chain.call_args.args[0].feed.value == "indicative"
    assert adapter._stock.get_stock_latest_trade.call_args.args[0].feed.value == "iex"
    assert adapter._trading.get_option_contracts.call_args.args[0].expiration_date_lte == END


def test_contract_pagination_and_deduplication(adapter):
    adapter._trading.get_option_contracts.side_effect = [
        {"option_contracts": [contract_raw()], "next_page_token": "second"},
        {"option_contracts": [contract_raw()], "next_page_token": None},
    ]
    assert len(adapter.contracts("SPY", START, END)) == 1
    assert adapter._trading.get_option_contracts.call_args.args[0].page_token == "second"


def test_repeated_pagination_fails_instead_of_silent_truncation(adapter):
    adapter._trading.get_option_contracts.return_value = {
        "option_contracts": [],
        "next_page_token": "same",
    }
    with pytest.raises(ProviderError, match="Repeated"):
        adapter.contracts("SPY", START, END)


@pytest.mark.parametrize(
    "snapshot,flag",
    [
        ({}, "missing_quote"),
        ({"latestQuote": {"bp": -1}}, "invalid_quote"),
        ({"latestQuote": {"bp": 5, "ap": 4, "t": NOW.isoformat()}}, "crossed_market"),
        ({"latestQuote": {"bp": 4, "ap": 5, "t": (NOW - timedelta(days=1)).isoformat()}}, "stale"),
    ],
)
def test_missing_and_invalid_market_data_is_preserved_as_quality(adapter, snapshot, flag):
    adapter._option.get_option_chain.return_value = {SYMBOL: snapshot}
    row = adapter.chain("SPY", START, END).observations[0]
    assert flag in row.quality.flags
    assert row.greeks is None
    assert row.implied_volatility is None


def test_account_and_positions_are_read_only_and_omit_identifiers(adapter):
    adapter._trading.get_account.return_value = dict(
        status="ACTIVE",
        id="private-id",
        account_number="private-number",
        cash="5000",
        equity="7000",
        buying_power="10000",
        options_buying_power="5000",
        options_approved_level=3,
        options_trading_level=2,
        trading_blocked=False,
    )
    account = adapter.account()
    assert account.cash == 5000
    assert account.options_trading_level == 2
    assert "private-" not in account.model_dump_json()
    adapter._trading.get_all_positions.return_value = [
        dict(
            symbol="SPY",
            qty="5",
            side="long",
            asset_class="us_equity",
            market_value="2500",
        )
    ]
    assert adapter.positions()[0].provenance.asset_class == AssetClass.EQUITY
    adapter._trading.submit_order.assert_not_called()


def test_api_errors_are_redacted(adapter):
    adapter._trading.get_account.side_effect = RuntimeError("synthetic-secret-in-headers")
    with pytest.raises(ProviderError) as error:
        adapter.account()
    assert "synthetic-secret" not in str(error.value)


def test_candles_use_raw_iex_and_exclusive_end(adapter):
    adapter._stock.get_stock_bars.return_value = {
        "SPY": [
            dict(o=10, h=12, l=9, c=11, v=100, t=(NOW - timedelta(days=1)).isoformat()),
            dict(o=11, h=12, l=10, c=11, v=50, t=NOW.isoformat()),
        ]
    }
    result = adapter.candles("SPY", NOW - timedelta(days=1), NOW)
    assert len(result) == 1
    assert result[0].provenance.nature == ("exchange", "historical")
    assert result[0].provenance.received_at == NOW
    request = adapter._stock.get_stock_bars.call_args.args[0]
    assert request.feed.value == "iex" and request.adjustment.value == "raw"
    assert str(request.timeframe) == str(TimeFrame.Day)
    with pytest.raises(ProviderError, match="point-in-time"):
        adapter.historical(
            DataRequest(
                Capability.OHLCV,
                ("SPY",),
                NOW - timedelta(days=2),
                NOW - timedelta(days=1),
                NOW - timedelta(seconds=1),
            )
        )


@pytest.mark.parametrize(
    "filters,reason",
    [
        ({"underlying": "QQQ"}, "underlying"),
        ({"right": "put"}, "right"),
        ({"max_dte": 1}, "dte"),
        ({"min_strike": 501}, "strike"),
        ({"max_delta": 0.4}, "delta"),
        ({"min_iv": 0.3}, "iv"),
        ({"min_open_interest": 2000}, "open_interest"),
        ({"min_volume": 1}, "missing_volume"),
        ({"max_spread": 0.1}, "spread"),
        ({"max_spread_fraction": 0.01}, "spread_fraction"),
        ({"moneyness": "otm"}, "moneyness"),
        ({"max_quote_age": 1}, "stale"),
    ],
)
def test_scanner_filters_and_rejection_reasons(filters, reason):
    result = scan(example_chain(), ScanFilters(**filters), NOW)
    assert not result.chain.observations
    assert reason in result.rejected[SYMBOL]


def test_valid_scan_keeps_missing_unrequested_fields():
    result = scan(example_chain(), ScanFilters(moneyness="atm", min_delta=0.4, max_delta=0.6), NOW)
    assert len(result.chain.observations) == 1
    assert result.chain.observations[0].volume is None
    with pytest.raises(ValidationError):
        ScanFilters(min_delta=0.8, max_delta=0.2)


@pytest.mark.parametrize("change", [{"bid": 0}, {"bid": 6}, {"bid_size": 0}])
def test_scanner_rejects_non_executable_quotes(change):
    chain = example_chain()
    row = chain.observations[0]
    bad = row.quote.model_copy(update=change)
    modified = chain.model_copy(update={"observations": (row.model_copy(update={"quote": bad}),)})
    assert not scan(modified, ScanFilters(), NOW).chain.observations


def test_future_and_missing_timestamps_fail_closed():
    chain = example_chain()
    row = chain.observations[0]
    for time in (None, NOW + timedelta(seconds=1)):
        quote = row.quote.model_copy(
            update={"provenance": row.quote.provenance.model_copy(update={"event_time": time})}
        )
        modified = chain.model_copy(
            update={"observations": (row.model_copy(update={"quote": quote}),)}
        )
        assert not scan(modified, ScanFilters(), NOW).chain.observations


def response(status, data, headers=None):
    item = requests.Response()
    item.status_code = status
    item._content = json.dumps(data).encode()
    item._content_consumed = True
    item.headers.update(headers or {})
    return item


def test_transport_retries_only_safe_reads_and_honors_cooldown():
    waits = []
    policy = ReadPolicy(interval=0, sleep=waits.append, monotonic=lambda: 0)
    with patch.object(
        requests.Session,
        "request",
        side_effect=[
            response(429, {}, {"Retry-After": "2"}),
            response(200, {"ok": True}),
        ],
    ) as send:
        session = ReadOnlySession(policy)
        assert session.get("https://example.invalid").status_code == 200
        assert 2 in waits
        assert send.call_count == 2
        with pytest.raises(ProviderError, match="Only GET"):
            session.post("https://example.invalid")
        assert send.call_count == 2


@pytest.mark.parametrize("status", [401, 403, 400])
def test_transport_does_not_retry_auth_or_validation_errors(status):
    with patch.object(requests.Session, "request", return_value=response(status, {})) as send:
        session = ReadOnlySession(ReadPolicy(interval=0, sleep=lambda _: None))
        assert session.get("https://example.invalid").status_code == status
        assert send.call_count == 1


def test_transport_bounds_timeout_retries():
    with patch.object(requests.Session, "request", side_effect=requests.Timeout("secret")) as send:
        session = ReadOnlySession(ReadPolicy(interval=0, sleep=lambda _: None))
        with pytest.raises(ProviderError) as error:
            session.get("https://example.invalid")
        assert send.call_count == 3
        assert "secret" not in str(error.value)


def test_real_sdk_pagination_requests_are_guarded_and_feeds_explicit():
    def send(session, method, url, **kwargs):
        assert method.upper() == "GET"
        assert kwargs["timeout"] == (5, 30)
        if "contracts" in url:
            assert url.startswith("https://paper-api.alpaca.markets/")
            return response(200, {"option_contracts": [contract_raw()]})
        if "snapshots" in url:
            assert kwargs["params"]["feed"] == "indicative"
            token = kwargs["params"].get("page_token")
            return response(
                200,
                {
                    "snapshots": {} if token else {SYMBOL: {}},
                    "next_page_token": None if token else "more",
                },
            )
        assert kwargs["params"]["feed"] == "iex"
        return response(200, {"trades": {"SPY": {"p": 500, "t": NOW.isoformat()}}})

    with patch.object(requests.Session, "request", new=send):
        provider = AlpacaProvider(
            Settings(alpaca_api_key="synthetic", alpaca_api_secret="synthetic"),
            clock=lambda: NOW,
            policy=ReadPolicy(interval=0, sleep=lambda _: None),
        )
        assert len(provider.chain("SPY", START, END).observations) == 1
        provider.close()


def candle():
    provenance = example_chain().underlying_price.provenance.model_copy(
        update={"nature": ("synthetic", "historical")}
    )
    return Candle(
        symbol="SPY",
        timeframe="1Day",
        open=10,
        high=12,
        low=9,
        close=11,
        volume=100,
        provenance=provenance,
    )


def test_incremental_storage_dedup_revisions_time_filters_and_expiration(tmp_path):
    with MarketStore(tmp_path / "market.duckdb") as store:
        record = candle()
        assert store.write([record, example_chain()], retention=timedelta(hours=1), now=NOW) == 2
        assert store.write([record], retention=timedelta(hours=2), now=NOW) == 0
        corrected = record.model_copy(
            update={
                "close": 10.5,
                "provenance": record.provenance.model_copy(
                    update={"received_at": NOW + timedelta(minutes=1)}
                ),
            }
        )
        assert (
            store.write([corrected], retention=timedelta(hours=1), now=NOW + timedelta(minutes=1))
            == 1
        )
        begin, end = NOW - timedelta(days=1), NOW + timedelta(days=1)
        assert (
            len(store.read("candle", "SPY", begin, end, as_of=NOW, now=NOW + timedelta(minutes=2)))
            == 1
        )
        assert len(store.read("candle", "SPY", begin, end, now=NOW + timedelta(minutes=2))) == 2
        assert not store.read("candle", "QQQ", begin, end, now=NOW)
        assert not store.read("candle", "SPY", begin, end, now=NOW + timedelta(hours=3))
        store.purge_expired(NOW + timedelta(hours=3))
        assert store.connection.execute("SELECT count(*) FROM market_records").fetchone()[0] == 0


def test_parquet_roundtrip_preserves_nested_nulls_and_quality(tmp_path):
    parquet = tmp_path / "market.parquet"
    with MarketStore(":memory:") as store:
        store.write([example_chain(), candle()], retention=timedelta(hours=1), now=NOW)
        assert store.export_parquet(parquet, now=NOW) == 2
    with MarketStore(":memory:") as restored:
        assert restored.import_parquet(parquet, now=NOW) == 2
        assert restored.import_parquet(parquet, now=NOW) == 0
        chain = restored.read(
            "chain", "SPY", NOW - timedelta(days=1), NOW + timedelta(days=1), now=NOW
        )[0]
        assert isinstance(chain, OptionChain)
        assert chain.observations[0].volume is None
        assert chain.provenance.nature == ("synthetic",)


def test_storage_revalidates_unchecked_values_before_insert():
    with MarketStore(":memory:") as store:
        with pytest.raises(ValidationError):
            store.write(
                [candle().model_copy(update={"high": 1})], retention=timedelta(hours=1), now=NOW
            )
        assert store.connection.execute("SELECT count(*) FROM market_records").fetchone()[0] == 0


def test_scanner_exports_json_and_parquet_without_fabricating_fields(tmp_path):
    results = [scan(example_chain(), ScanFilters(), NOW)]
    export_results(results, tmp_path / "chain.json")
    export_results(results, tmp_path / "chain.parquet")
    import pyarrow.parquet as pq

    row = pq.read_table(tmp_path / "chain.parquet").to_pylist()[0]
    assert row["source"] == "synthetic_fixture"
    assert row["volume"] is None
    assert json.loads(row["normalized_record"])["contract"]["strike"] == 500


def test_missing_alpaca_is_an_explicit_error():
    with pytest.raises(ConfigurationError):
        AlpacaProvider(Settings())


def test_same_event_refetched_later_is_not_duplicate_storage():
    record = candle()
    refetched = record.model_copy(
        update={
            "provenance": record.provenance.model_copy(
                update={"received_at": NOW + timedelta(seconds=30)}
            )
        }
    )
    with MarketStore(":memory:") as store:
        assert store.write([record], retention=timedelta(hours=1), now=NOW) == 1
        assert (
            store.write([refetched], retention=timedelta(hours=1), now=NOW + timedelta(seconds=30))
            == 0
        )


def test_empty_scanner_export_has_the_same_parquet_schema(tmp_path):
    import pyarrow.parquet as pq

    from quant_lab.data.scan_cli import EXPORT_SCHEMA

    result = scan(example_chain(), ScanFilters(right="put"), NOW)
    export_results([result], tmp_path / "empty.parquet")
    assert pq.read_schema(tmp_path / "empty.parquet") == EXPORT_SCHEMA


def test_unknown_underlying_does_not_fabricate_moneyness(adapter):
    adapter._stock.get_stock_latest_trade.return_value = {}
    chain = adapter.chain("SPY", START, END)
    assert chain.underlying_price is None
    result = scan(chain, ScanFilters(moneyness="itm"), NOW)
    assert "missing_or_stale_underlying" in result.rejected[SYMBOL]


def test_long_retry_after_stops_without_retrying_early():
    with patch.object(
        requests.Session, "request", return_value=response(429, {}, {"Retry-After": "120"})
    ) as send:
        session = ReadOnlySession(ReadPolicy(interval=0, sleep=lambda _: None))
        with pytest.raises(ProviderError, match="cooldown"):
            session.get("https://example.invalid")
        assert send.call_count == 1
