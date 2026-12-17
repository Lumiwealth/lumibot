"""Tests for caller-injected Alpaca SDK clients in AlpacaBacktesting / RoutedBacktestingPandas
and recent-15-minute OPRA HTTP 403 delay handling.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest
import pytz
from alpaca.common.exceptions import APIError
from alpaca.data.historical import (
    CryptoHistoricalDataClient,
    OptionHistoricalDataClient,
    StockHistoricalDataClient,
)
from alpaca.data.requests import OptionBarsRequest
from alpaca.data.timeframe import TimeFrame
from alpaca.trading.client import TradingClient
from alpaca.trading.enums import AssetStatus, ContractType

import lumibot.backtesting.alpaca_backtesting as alpaca_backtesting_module
import lumibot.credentials as credentials_module
from lumibot.backtesting.alpaca_backtesting import (
    AlpacaBacktesting,
    AlpacaOptionsDataPlanError,
)
from lumibot.backtesting.routed_backtesting import RoutedBacktestingPandas
from lumibot.entities import Asset

_NY_TZ = pytz.timezone("America/New_York")


def _api_error(status_code: int, body: str) -> APIError:
    response = SimpleNamespace(status_code=status_code, text=body)
    return APIError(body, SimpleNamespace(response=response, request=None))


def _option_asset(symbol="SPY", expiration=date(2026, 8, 7), strike=640.0, right="CALL") -> Asset:
    return Asset(
        symbol,
        asset_type=Asset.AssetType.OPTION,
        expiration=expiration,
        strike=strike,
        right=right,
    )


def _occ_barset(occ_symbol: str, rows: list[tuple[datetime, float, float, float, float, float]]):
    index = pd.MultiIndex.from_tuples(
        [(occ_symbol, ts) for ts, *_ in rows],
        names=["symbol", "timestamp"],
    )
    frame = pd.DataFrame(
        [
            {"open": o, "high": h, "low": low, "close": c, "volume": v}
            for _, o, h, low, c, v in rows
        ],
        index=index,
    )
    return SimpleNamespace(df=frame)


def _stock_barset(symbol: str, rows: list[tuple[datetime, float, float, float, float, float]]):
    return _occ_barset(symbol, rows)


def _make_contract(
    occ_symbol: str,
    expiration: date,
    right: str,
    strike: float,
    *,
    root: str = "SPY",
    status=AssetStatus.INACTIVE,
):
    return SimpleNamespace(
        symbol=occ_symbol,
        root_symbol=root,
        underlying_symbol=root,
        expiration_date=expiration,
        type=ContractType.CALL if right == "CALL" else ContractType.PUT,
        strike_price=float(strike),
        size="100",
        status=status,
    )


def _make_injected_clients():
    stock_client = MagicMock(spec=StockHistoricalDataClient)
    crypto_client = MagicMock(spec=CryptoHistoricalDataClient)
    option_client = MagicMock(spec=OptionHistoricalDataClient)
    trading_client = MagicMock(spec=TradingClient)

    occ = "SPY260807C00640000"
    option_rows = [
        (_NY_TZ.localize(datetime(2026, 8, 3, 9, 31)).astimezone(timezone.utc), 4.10, 4.25, 4.05, 4.20, 12),
        (_NY_TZ.localize(datetime(2026, 8, 3, 9, 32)).astimezone(timezone.utc), 4.20, 4.35, 4.18, 4.30, 18),
        (_NY_TZ.localize(datetime(2026, 8, 3, 9, 33)).astimezone(timezone.utc), 4.30, 4.40, 4.28, 4.35, 9),
    ]
    option_client.get_option_bars.return_value = _occ_barset(occ, option_rows)

    stock_rows = [
        (_NY_TZ.localize(datetime(2026, 8, 3, 9, 30)).astimezone(timezone.utc), 640.0, 640.5, 639.8, 640.2, 10000),
        (_NY_TZ.localize(datetime(2026, 8, 3, 9, 31)).astimezone(timezone.utc), 640.2, 640.8, 640.1, 640.6, 12000),
        (_NY_TZ.localize(datetime(2026, 8, 3, 9, 32)).astimezone(timezone.utc), 640.6, 641.0, 640.5, 640.9, 11000),
    ]
    stock_client.get_stock_bars.return_value = _stock_barset("SPY", stock_rows)

    def _get_contracts(request):
        if getattr(request, "status", None) == AssetStatus.INACTIVE:
            return SimpleNamespace(
                option_contracts=[
                    _make_contract(occ, date(2026, 8, 7), "CALL", 640.0, status=AssetStatus.INACTIVE),
                    _make_contract("SPY260807P00635000", date(2026, 8, 7), "PUT", 635.0, status=AssetStatus.INACTIVE),
                ],
                next_page_token=None,
            )
        return SimpleNamespace(option_contracts=[], next_page_token=None)

    trading_client.get_option_contracts.side_effect = _get_contracts
    return {
        "stock_client": stock_client,
        "crypto_client": crypto_client,
        "option_client": option_client,
        "trading_client": trading_client,
    }


@pytest.mark.parametrize("make_config", [dict, SimpleNamespace])
def test_alpaca_backtesting_injected_clients_fetch_option_chains_and_minute_bars(
    monkeypatch, tmp_path, make_config
):
    """AlpacaBacktesting accepts injected SDK clients without API key/secret or OAuth token."""
    import alpaca.trading.client as trading_client_module

    monkeypatch.setattr(alpaca_backtesting_module, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    monkeypatch.setattr(
        trading_client_module,
        "TradingClient",
        MagicMock(side_effect=AssertionError("TradingClient must not be constructed when injected")),
    )

    clients = _make_injected_clients()
    config = make_config(
        PAPER=True,
        API_KEY="",
        API_SECRET="",
        OAUTH_TOKEN="",
        STOCK_CLIENT=clients["stock_client"],
        CRYPTO_CLIENT=clients["crypto_client"],
        OPTION_CLIENT=clients["option_client"],
        TRADING_CLIENT=clients["trading_client"],
    )

    source = AlpacaBacktesting(
        datetime_start=_NY_TZ.localize(datetime(2026, 8, 3)),
        datetime_end=_NY_TZ.localize(datetime(2026, 8, 7)),
        config=config,
        timestep="minute",
        market="NYSE",
        show_progress_bar=False,
    )
    source._sleep = lambda _s: None
    source._datetime = _NY_TZ.localize(datetime(2026, 8, 3, 9, 33))

    assert source._stock_client is clients["stock_client"]
    assert source._crypto_client is clients["crypto_client"]
    assert source._option_client is clients["option_client"]
    assert source._get_trading_client() is clients["trading_client"]
    assert source._alpaca_data._get_stock_client() is clients["stock_client"]
    assert source._alpaca_data._get_crypto_client() is clients["crypto_client"]
    assert source._alpaca_data._get_option_client() is clients["option_client"]

    chains = source.get_chains(Asset("SPY"))
    assert chains["Chains"]["CALL"]["2026-08-07"] == [640.0]
    assert chains["Chains"]["PUT"]["2026-08-07"] == [635.0]
    assert clients["trading_client"].get_option_contracts.call_count == 2

    opt = _option_asset()
    bars = source.get_historical_prices(opt, 2, timestep="minute")
    assert bars is not None
    assert len(bars.df) == 2
    assert list(bars.df["close"]) == [4.20, 4.30]
    assert source.get_last_price(opt) == pytest.approx(4.30)
    clients["option_client"].get_option_bars.assert_called_once()


def test_alpaca_backtesting_explicit_client_kwargs_override_config(monkeypatch, tmp_path):
    """Explicit keyword client arguments take precedence over config client keys."""
    monkeypatch.setattr(alpaca_backtesting_module, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    configured = _make_injected_clients()
    override_option = MagicMock(spec=OptionHistoricalDataClient)
    override_trading = MagicMock(spec=TradingClient)

    source = AlpacaBacktesting(
        datetime_start=_NY_TZ.localize(datetime(2026, 8, 3)),
        datetime_end=_NY_TZ.localize(datetime(2026, 8, 7)),
        config={
            "PAPER": True,
            "API_KEY": "",
            "API_SECRET": "",
            "OAUTH_TOKEN": "",
            "STOCK_CLIENT": configured["stock_client"],
            "CRYPTO_CLIENT": configured["crypto_client"],
            "OPTION_CLIENT": configured["option_client"],
            "TRADING_CLIENT": configured["trading_client"],
        },
        option_client=override_option,
        trading_client=override_trading,
        timestep="minute",
        show_progress_bar=False,
    )

    assert source._stock_client is configured["stock_client"]
    assert source._crypto_client is configured["crypto_client"]
    assert source._option_client is override_option
    assert source._get_trading_client() is override_trading
    assert source._alpaca_data._get_option_client() is override_option


def test_injected_trading_client_keeps_auth_error_visible_without_rebuilding_client(
    monkeypatch, tmp_path
):
    """An injected trading client owns its auth/endpoint and must not be replaced on 401/403."""
    import alpaca.trading.client as trading_client_module

    monkeypatch.setattr(alpaca_backtesting_module, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    monkeypatch.setattr(
        trading_client_module,
        "TradingClient",
        MagicMock(side_effect=AssertionError("TradingClient must not be constructed for injected client")),
    )

    clients = _make_injected_clients()
    clients["trading_client"].get_option_contracts.side_effect = _api_error(401, "unauthorized")

    source = AlpacaBacktesting(
        datetime_start=_NY_TZ.localize(datetime(2026, 8, 3)),
        datetime_end=_NY_TZ.localize(datetime(2026, 8, 7)),
        config={
            "PAPER": True,
            "API_KEY": "",
            "API_SECRET": "",
            "OAUTH_TOKEN": "",
            "OPTION_CLIENT": clients["option_client"],
            "TRADING_CLIENT": clients["trading_client"],
        },
        timestep="minute",
        show_progress_bar=False,
    )
    source._datetime = _NY_TZ.localize(datetime(2026, 8, 3, 9, 33))

    with pytest.raises(APIError, match="unauthorized"):
        source.get_chains(Asset("SPY"))
    clients["trading_client"].get_option_contracts.assert_called_once()


def test_alpaca_backtesting_environment_routing_mode_reads_injected_clients_from_alpaca_config(
    monkeypatch, tmp_path
):
    """BACKTESTING_DATA_SOURCE='{\"default\":\"alpaca\",\"index\":\"ibkr\"}' uses injected ALPACA_CONFIG clients."""
    monkeypatch.setattr(alpaca_backtesting_module, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    monkeypatch.delenv("ALPACA_API_KEY", raising=False)
    monkeypatch.delenv("ALPACA_API_SECRET", raising=False)
    monkeypatch.delenv("ALPACA_OAUTH_TOKEN", raising=False)

    clients = _make_injected_clients()
    monkeypatch.setattr(
        credentials_module,
        "ALPACA_CONFIG",
        {
            "API_KEY": "",
            "API_SECRET": "",
            "OAUTH_TOKEN": "",
            "PAPER": True,
            "STOCK_CLIENT": clients["stock_client"],
            "CRYPTO_CLIENT": clients["crypto_client"],
            "OPTION_CLIENT": clients["option_client"],
            "TRADING_CLIENT": clients["trading_client"],
        },
    )

    source = AlpacaBacktesting(
        datetime_start=_NY_TZ.localize(datetime(2026, 8, 3)),
        datetime_end=_NY_TZ.localize(datetime(2026, 8, 7)),
        config={"backtesting_data_routing": {"default": "alpaca", "index": "ibkr"}},
        market="NYSE",
        show_progress_bar=False,
    )
    source._sleep = lambda _s: None
    source._datetime = _NY_TZ.localize(datetime(2026, 8, 3, 9, 33))

    chains = source.get_chains(Asset("SPY"))
    assert chains["Chains"]["CALL"]["2026-08-07"] == [640.0]

    bars = source.get_historical_prices(_option_asset(), 2, timestep="minute")
    assert bars is not None
    assert len(bars.df) == 2
    assert list(bars.df["close"]) == [4.20, 4.30]


def test_routed_backtesting_alpaca_adapter_uses_injected_clients_for_chains_and_minute_bars(
    monkeypatch, tmp_path
):
    """RoutedBacktestingPandas with default=alpaca/index=ibkr resolves chains and 1m option bars via injected clients."""
    monkeypatch.setattr(alpaca_backtesting_module, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    monkeypatch.delenv("ALPACA_API_KEY", raising=False)
    monkeypatch.delenv("ALPACA_API_SECRET", raising=False)
    monkeypatch.delenv("ALPACA_OAUTH_TOKEN", raising=False)

    clients = _make_injected_clients()
    monkeypatch.setattr(
        credentials_module,
        "ALPACA_CONFIG",
        {
            "API_KEY": "",
            "API_SECRET": "",
            "OAUTH_TOKEN": "",
            "PAPER": True,
            "STOCK_CLIENT": clients["stock_client"],
            "CRYPTO_CLIENT": clients["crypto_client"],
            "OPTION_CLIENT": clients["option_client"],
            "TRADING_CLIENT": clients["trading_client"],
        },
    )

    routed = RoutedBacktestingPandas(
        datetime_start=_NY_TZ.localize(datetime(2026, 8, 3)),
        datetime_end=_NY_TZ.localize(datetime(2026, 8, 7)),
        config={"backtesting_data_routing": {"default": "alpaca", "index": "ibkr"}},
        show_progress_bar=False,
    )
    routed._datetime = _NY_TZ.localize(datetime(2026, 8, 3, 9, 33))

    chains = routed.get_chains(Asset("SPY"))
    assert chains["Chains"]["CALL"]["2026-08-07"] == [640.0]
    assert chains["Chains"]["PUT"]["2026-08-07"] == [635.0]

    opt = _option_asset()
    bars = routed.get_historical_prices(opt, 2, timestep="minute")
    assert bars is not None
    assert len(bars.df) == 2
    assert list(bars.df["close"]) == [4.20, 4.30]
    clients["option_client"].get_option_bars.assert_called_once()


def test_recent_15m_opra_403_clamps_end_and_retries_cleanly(monkeypatch, tmp_path):
    """HTTP 403 'subscription does not permit querying recent OPRA data' clamps end and retries cleanly."""
    monkeypatch.setattr(alpaca_backtesting_module, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())

    now_utc = datetime.now(timezone.utc)
    occ = "SPY261218C00640000"
    bar_ts = (now_utc - timedelta(minutes=30)).replace(second=0, microsecond=0)
    expected_barset = _occ_barset(occ, [(bar_ts, 3.10, 3.20, 3.05, 3.15, 25)])

    seen_ends = []

    class _RecentOpraClient:
        def get_option_bars(self, request):
            seen_ends.append(request.end)
            if len(seen_ends) == 1:
                raise _api_error(
                    403,
                    '{"message": "subscription does not permit querying recent OPRA data"}',
                )
            return expected_barset

    option_client = _RecentOpraClient()
    source = AlpacaBacktesting(
        datetime_start=_NY_TZ.localize(datetime(2026, 12, 1)),
        datetime_end=_NY_TZ.localize(datetime(2026, 12, 15)),
        config={
            "PAPER": True,
            "API_KEY": "",
            "API_SECRET": "",
            "OAUTH_TOKEN": "",
            "OPTION_CLIENT": option_client,
        },
        timestep="minute",
        show_progress_bar=False,
    )
    source._sleep = lambda _s: None

    request = OptionBarsRequest(
        symbol_or_symbols=occ,
        timeframe=TimeFrame.Minute,
        start=now_utc - timedelta(hours=2),
        end=now_utc - timedelta(minutes=2),
    )

    result = source._alpaca_request(option_client.get_option_bars, request, what=occ)

    assert len(seen_ends) == 2
    retried_end = pd.Timestamp(seen_ends[1])
    if retried_end.tzinfo is None:
        retried_end = retried_end.tz_localize("UTC")
    assert retried_end <= pd.Timestamp(datetime.now(timezone.utc) - timedelta(minutes=15))
    assert not result.df.empty
    assert float(result.df["close"].iloc[-1]) == pytest.approx(3.15)


def test_recent_opra_403_with_clock_skew_steps_end_back_and_retries(monkeypatch, tmp_path):
    """If end was already <= now-16m (clock skew), recent OPRA 403 still steps end back and succeeds."""
    monkeypatch.setattr(alpaca_backtesting_module, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())

    now_utc = datetime.now(timezone.utc)
    occ = "SPY261218C00640000"
    bar_ts = (now_utc - timedelta(minutes=45)).replace(second=0, microsecond=0)
    expected_barset = _occ_barset(occ, [(bar_ts, 2.50, 2.60, 2.45, 2.55, 10)])
    seen_ends = []

    class _ClockSkewOpraClient:
        def get_option_bars(self, request):
            seen_ends.append(request.end)
            if len(seen_ends) == 1:
                raise _api_error(
                    403,
                    '{"message": "subscription does not permit querying recent OPRA data"}',
                )
            return expected_barset

    option_client = _ClockSkewOpraClient()
    source = AlpacaBacktesting(
        datetime_start=_NY_TZ.localize(datetime(2026, 12, 1)),
        datetime_end=_NY_TZ.localize(datetime(2026, 12, 15)),
        config={
            "PAPER": True,
            "API_KEY": "",
            "API_SECRET": "",
            "OAUTH_TOKEN": "",
            "OPTION_CLIENT": option_client,
        },
        timestep="minute",
        show_progress_bar=False,
    )
    source._sleep = lambda _s: None

    initial_end = now_utc - timedelta(minutes=16)
    request = OptionBarsRequest(
        symbol_or_symbols=occ,
        timeframe=TimeFrame.Minute,
        start=now_utc - timedelta(hours=2),
        end=initial_end,
    )

    result = source._alpaca_request(option_client.get_option_bars, request, what=occ)
    assert len(seen_ends) == 2
    first_ts = pd.Timestamp(seen_ends[0])
    first_ts = first_ts.tz_localize("UTC") if first_ts.tzinfo is None else first_ts.tz_convert("UTC")
    second_ts = pd.Timestamp(seen_ends[1])
    second_ts = second_ts.tz_localize("UTC") if second_ts.tzinfo is None else second_ts.tz_convert("UTC")
    assert second_ts < first_ts
    assert float(result.df["close"].iloc[-1]) == pytest.approx(2.55)


def test_recent_opra_403_entire_window_within_15m_returns_empty_not_plan_error(monkeypatch, tmp_path):
    """When start is already inside the 15-minute delay window, recent OPRA 403 returns empty bars cleanly."""
    monkeypatch.setattr(alpaca_backtesting_module, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())

    now_utc = datetime.now(timezone.utc)
    occ = "SPY261218C00640000"
    calls = []

    class _RecentOnlyClient:
        def get_option_bars(self, request):
            calls.append(request)
            raise _api_error(
                403,
                '{"message": "subscription does not permit querying recent OPRA data"}',
            )

    option_client = _RecentOnlyClient()
    source = AlpacaBacktesting(
        datetime_start=_NY_TZ.localize(datetime(2026, 12, 1)),
        datetime_end=_NY_TZ.localize(datetime(2026, 12, 15)),
        config={
            "PAPER": True,
            "API_KEY": "",
            "API_SECRET": "",
            "OAUTH_TOKEN": "",
            "OPTION_CLIENT": option_client,
        },
        timestep="minute",
        show_progress_bar=False,
    )
    source._sleep = lambda _s: None

    request = OptionBarsRequest(
        symbol_or_symbols=occ,
        timeframe=TimeFrame.Minute,
        start=now_utc - timedelta(minutes=5),
        end=now_utc - timedelta(minutes=1),
    )

    result = source._alpaca_request(option_client.get_option_bars, request, what=occ)
    assert len(calls) == 1
    assert result.df.empty


def test_permanent_opra_plan_403_still_raises_plan_error_with_injected_mock_client(
    monkeypatch, tmp_path
):
    """Non-recent OPRA HTTP 403 still raises AlpacaOptionsDataPlanError immediately even on injected mocks."""
    monkeypatch.setattr(alpaca_backtesting_module, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())

    option_client = MagicMock(spec=OptionHistoricalDataClient)
    option_client.get_option_bars.side_effect = _api_error(
        403,
        '{"message": "subscription does not permit querying OPRA data"}',
    )

    source = AlpacaBacktesting(
        datetime_start=_NY_TZ.localize(datetime(2026, 8, 3)),
        datetime_end=_NY_TZ.localize(datetime(2026, 8, 7)),
        config={
            "PAPER": True,
            "API_KEY": "",
            "API_SECRET": "",
            "OAUTH_TOKEN": "",
            "OPTION_CLIENT": option_client,
        },
        timestep="minute",
        show_progress_bar=False,
    )
    source._sleep = lambda _s: None
    source._datetime = _NY_TZ.localize(datetime(2026, 8, 3, 9, 33))

    with pytest.raises(AlpacaOptionsDataPlanError, match="HTTP 403"):
        source.get_last_price(_option_asset())
    option_client.get_option_bars.assert_called_once()


def test_recent_opra_403_end_to_end_via_get_last_price_and_prefetch(monkeypatch, tmp_path):
    """End-to-end get_last_price and prefetch_option_bars recover cleanly from recent OPRA 403."""
    monkeypatch.setattr(alpaca_backtesting_module, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())

    occ = "SPY260807C00640000"
    bar_ts = _NY_TZ.localize(datetime(2026, 8, 3, 9, 32)).astimezone(timezone.utc)
    expected = _occ_barset(occ, [(bar_ts, 4.20, 4.35, 4.18, 4.30, 18)])
    calls = []

    class _FlakyRecentOpraClient:
        def get_option_bars(self, request):
            calls.append(request.end)
            if len(calls) == 1:
                raise _api_error(
                    403,
                    '{"message": "subscription does not permit querying recent OPRA data"}',
                )
            return expected

    option_client = _FlakyRecentOpraClient()
    source = AlpacaBacktesting(
        datetime_start=_NY_TZ.localize(datetime(2026, 8, 3)),
        datetime_end=_NY_TZ.localize(datetime(2026, 8, 7)),
        config={
            "PAPER": True,
            "API_KEY": "",
            "API_SECRET": "",
            "OAUTH_TOKEN": "",
            "OPTION_CLIENT": option_client,
        },
        timestep="minute",
        market="NYSE",
        show_progress_bar=False,
    )
    source._sleep = lambda _s: None
    source._datetime = _NY_TZ.localize(datetime(2026, 8, 3, 9, 33))

    price = source.get_last_price(_option_asset())
    assert price == pytest.approx(4.30)
    assert len(calls) == 2


def test_recent_opra_403_retries_are_bounded_and_not_misclassified(monkeypatch, tmp_path):
    """Persistent recent OPRA 403 stops after bounded retries and raises APIError, not plan error."""
    monkeypatch.setattr(alpaca_backtesting_module, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())

    now_utc = datetime.now(timezone.utc)
    occ = "SPY261218C00640000"
    calls = []

    class _AlwaysRecent403Client:
        def get_option_bars(self, request):
            calls.append(request.end)
            raise _api_error(
                403,
                '{"message": "subscription does not permit querying recent OPRA data"}',
            )

    option_client = _AlwaysRecent403Client()
    source = AlpacaBacktesting(
        datetime_start=_NY_TZ.localize(datetime(2026, 12, 1)),
        datetime_end=_NY_TZ.localize(datetime(2026, 12, 15)),
        config={
            "PAPER": True,
            "API_KEY": "",
            "API_SECRET": "",
            "OAUTH_TOKEN": "",
            "OPTION_CLIENT": option_client,
        },
        timestep="minute",
        show_progress_bar=False,
    )
    source._sleep = lambda _s: None

    request = OptionBarsRequest(
        symbol_or_symbols=occ,
        timeframe=TimeFrame.Minute,
        start=now_utc - timedelta(hours=2),
        end=now_utc - timedelta(minutes=2),
    )

    with pytest.raises(APIError) as caught:
        source._alpaca_request(option_client.get_option_bars, request, what=occ)
    assert not isinstance(caught.value, AlpacaOptionsDataPlanError)
    assert len(calls) == 1 + AlpacaBacktesting.ALPACA_RECENT_OPRA_MAX_RETRIES


def test_missing_credentials_and_missing_clients_still_raise(monkeypatch, tmp_path):
    """Negative control: empty credentials with no injected clients still fail loudly."""
    from lumibot.backtesting.routed_backtesting import RoutingProviderError

    monkeypatch.setattr(alpaca_backtesting_module, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    monkeypatch.setattr(
        credentials_module,
        "ALPACA_CONFIG",
        {"API_KEY": "", "API_SECRET": "", "OAUTH_TOKEN": "", "PAPER": True},
    )

    with pytest.raises(ValueError, match="Either OAuth token or API key/secret must be provided"):
        AlpacaBacktesting(
            datetime_start=_NY_TZ.localize(datetime(2026, 8, 3)),
            datetime_end=_NY_TZ.localize(datetime(2026, 8, 7)),
            config={"PAPER": True, "API_KEY": "", "API_SECRET": "", "OAUTH_TOKEN": ""},
            show_progress_bar=False,
        )

    routed = RoutedBacktestingPandas(
        datetime_start=_NY_TZ.localize(datetime(2026, 8, 3)),
        datetime_end=_NY_TZ.localize(datetime(2026, 8, 7)),
        config={"backtesting_data_routing": {"default": "alpaca", "index": "ibkr"}},
        show_progress_bar=False,
    )
    routed._datetime = _NY_TZ.localize(datetime(2026, 8, 3, 9, 33))
    with pytest.raises(RoutingProviderError, match="Alpaca credentials are not configured"):
        routed.get_chains(Asset("SPY"))


def test_inplace_alpaca_config_mutation_and_stock_bars_work_via_injected_clients(
    monkeypatch, tmp_path
):
    """Mutating credentials.ALPACA_CONFIG in place works for stock bars and routed option chains."""
    monkeypatch.setattr(alpaca_backtesting_module, "LUMIBOT_CACHE_FOLDER", tmp_path.as_posix())
    monkeypatch.delenv("ALPACA_API_KEY", raising=False)
    monkeypatch.delenv("ALPACA_API_SECRET", raising=False)
    monkeypatch.delenv("ALPACA_OAUTH_TOKEN", raising=False)

    clients = _make_injected_clients()
    monkeypatch.setitem(credentials_module.ALPACA_CONFIG, "API_KEY", "")
    monkeypatch.setitem(credentials_module.ALPACA_CONFIG, "API_SECRET", "")
    monkeypatch.setitem(credentials_module.ALPACA_CONFIG, "OAUTH_TOKEN", "")
    monkeypatch.setitem(credentials_module.ALPACA_CONFIG, "PAPER", True)
    monkeypatch.setitem(credentials_module.ALPACA_CONFIG, "STOCK_CLIENT", clients["stock_client"])
    monkeypatch.setitem(credentials_module.ALPACA_CONFIG, "CRYPTO_CLIENT", clients["crypto_client"])
    monkeypatch.setitem(credentials_module.ALPACA_CONFIG, "OPTION_CLIENT", clients["option_client"])
    monkeypatch.setitem(credentials_module.ALPACA_CONFIG, "TRADING_CLIENT", clients["trading_client"])

    source = AlpacaBacktesting(
        datetime_start=_NY_TZ.localize(datetime(2026, 8, 3)),
        datetime_end=_NY_TZ.localize(datetime(2026, 8, 7)),
        config=None,
        market="NYSE",
        show_progress_bar=False,
    )
    source._sleep = lambda _s: None
    source._datetime = _NY_TZ.localize(datetime(2026, 8, 3, 9, 32))

    stock_bars = source.get_historical_prices(Asset("SPY"), 2, timestep="minute")
    assert stock_bars is not None
    assert len(stock_bars.df) == 2
    clients["stock_client"].get_stock_bars.assert_called_once()

