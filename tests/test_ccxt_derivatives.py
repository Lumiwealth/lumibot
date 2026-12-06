"""CCXT contract identity and quantities, independent of settlement currency."""

from copy import deepcopy
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from lumibot.entities import Asset, Order
from lumibot.tools.symbol_normalization import build_ccxt_crypto_symbol, resolve_ccxt_market_symbol
from tests.test_ccxt_unified_spot import make_broker


@pytest.fixture
def derivatives(make_broker):
    broker = make_broker()
    spot = broker.api.markets["BTC/USDT"]
    markets = [spot]
    for quote, settle, inverse in (("USDT", "USDT", False), ("USDC", "USDC", False), ("USD", "BTC", True)):
        market = deepcopy(spot)
        market.update(id=f"BTC{quote}", symbol=f"BTC/{quote}:{settle}", quote=quote,
                      quoteId=quote, settle=settle, settleId=settle, type="swap", spot=False,
                      swap=True, contract=True, linear=not inverse, inverse=inverse,
                      contractSize=1, priceScale=4, valueScale=8)
        market["precision"] = {"amount": 1, "price": 0.5}
        market["info"] = {"type": "Perpetual" if inverse else "PerpetualV2"}
        markets.append(market)
    broker.api.set_markets(markets)
    broker.data_source.get_last_price = type(broker.data_source).get_last_price.__get__(broker.data_source)
    return broker


@pytest.mark.parametrize("symbol", ["BTC/USDT:USDT", "BTC/USDC:USDC", "BTC/USD:BTC"])
def test_derivative_symbol_keeps_settlement_in_every_data_path(derivatives, symbol):
    asset = Asset(symbol, asset_type="crypto_future")
    quote = Asset(symbol.split("/")[1].split(":")[0], asset_type="crypto")
    assert build_ccxt_crypto_symbol(symbol, quote.symbol) == symbol
    derivatives.api.fetch_ticker = Mock(return_value={"last": 20000})
    assert derivatives.data_source.get_last_price(asset, quote) == 20000
    derivatives.api.fetch_ticker.assert_called_once_with(symbol)


def test_missing_settlement_market_never_falls_back_to_spot():
    assert resolve_ccxt_market_symbol({"BTC/USDT": {}}, "BTC/USDT:USDC") is None


@pytest.mark.parametrize("symbol", ["BTC/USDT:USDT", "BTC/USDC:USDC", "BTC/USD:BTC"])
def test_contract_order_keeps_symbol_contract_count_and_short_leg(derivatives, symbol):
    asset = Asset(symbol, asset_type="crypto_future")
    submitted = Order("strategy", asset, 4, "buy", position_side="short")
    submitted.reduce_only = True

    derivatives._submit_order(submitted)

    args, kwargs = derivatives.api.create_order.call_args
    assert args[:4] == (symbol, "market", "buy", "4")
    assert kwargs["params"]["reduceOnly"]
    assert kwargs["params"]["posSide"] == "Short"


@pytest.mark.parametrize("symbol", ["BTC/USDT:USDT", "BTC/USDC:USDC", "BTC/USD:BTC"])
def test_position_snapshot_preserves_contract_metadata_and_both_legs(derivatives, symbol):
    derivatives.api.fetch_balance = Mock(return_value={"total": {}})
    derivatives._fetch_derivative_positions = Mock(return_value=[
        {"symbol": symbol, "contracts": 10, "side": "long", "hedged": True,
         "contractSize": 1, "entryPrice": 19000, "markPrice": 20000, "unrealizedPnl": 100,
         "info": {"posSide": "Long", "execSeq": "changing-sequence"}},
        {"symbol": symbol, "contracts": 4, "side": "short", "hedged": True,
         "contractSize": 1, "entryPrice": 21000, "markPrice": 20000, "unrealizedPnl": 50,
         "info": {"posSide": "Short", "execSeq": "another-sequence"}},
    ])

    positions = derivatives._pull_positions(SimpleNamespace(name="strategy", quote_asset=Asset("USDT", "crypto")))

    assert [(p.position_side, p.quantity) for p in positions] == [("long", 10), ("short", -4)]
    assert all(p.asset.symbol == symbol and p.asset.asset_type == "crypto_future" for p in positions)
    assert all(p.position_id is None for p in positions)  # Phemex execSeq is not a stable position ID.
    assert positions[0].pnl == 100
    assert positions[0].current_price == 20000


@pytest.mark.parametrize("symbol,base,quote", [
    ("BTC/USDT:USDT", "4", "80000"), ("BTC/USDC:USDC", "4", "80000"),
    ("BTC/USD:BTC", "0.0002", "4"),
])
def test_contract_exposure_uses_metadata_for_linear_and_inverse(derivatives, symbol, base, quote):
    exposure = derivatives.get_contract_exposure(Asset(symbol, "crypto_future"), 4, 20000)
    assert exposure["base"] == Decimal(base)
    assert exposure["quote"] == Decimal(quote)


def test_phemex_startup_does_not_require_nonexistent_empty_account_frames(derivatives):
    derivatives.stream = Mock()
    derivatives.stream.snapshot.side_effect = AssertionError("AOP may send zero initial snapshots")
    derivatives.api.fetch_open_orders = Mock(return_value=[])
    assert derivatives._pull_broker_all_orders() == []
    assert derivatives.api.fetch_open_orders.call_count == len(derivatives.api.markets)
    derivatives.api.fetch_open_orders.reset_mock()
    assert derivatives._pull_broker_all_orders() == []
    derivatives.api.fetch_open_orders.assert_not_called()
    derivatives.stream.snapshot.assert_not_called()


def test_phemex_rest_bootstrap_replays_stream_changes_after_rest_rows(derivatives):
    derivatives.stream = Mock()
    stale = {"id": "externally-closed", "symbol": "BTC/USDT:USDT", "status": "open"}
    def fetch(symbol):
        if symbol == stale["symbol"]:
            derivatives._on_ccxt_orders([{**stale, "status": "closed"}],
                                         {"type": "swap", "settle": "USDT", "currency": "USDT"})
            return [stale]
        return []
    derivatives.api.fetch_open_orders = Mock(side_effect=fetch)
    assert derivatives._pull_broker_all_orders() == []


def test_phemex_reconnect_repeats_complete_discovery_and_retains_external_orders(derivatives):
    derivatives.stream = Mock()
    derivatives.api.fetch_open_orders = Mock(return_value=[])
    assert derivatives._pull_broker_all_orders() == []
    derivatives._on_ccxt_stream_disconnect()
    external = {"id": "external-trigger", "symbol": "BTC/USDC:USDC", "status": "open"}
    derivatives.api.fetch_open_orders.side_effect = lambda symbol: [external] if symbol == external["symbol"] else []
    assert derivatives._pull_broker_all_orders() == [external]


def test_phemex_failed_discovery_is_not_published_as_flat(derivatives):
    derivatives.stream = Mock()
    existing = {"id": "working", "symbol": "BTC/USDT:USDT", "status": "open"}
    derivatives._on_ccxt_orders([existing], {"type": "swap", "settle": "USDT", "currency": "USDT"})
    derivatives.api.fetch_open_orders = Mock(side_effect=ConnectionError("REST interrupted"))
    with pytest.raises(ConnectionError):
        derivatives._pull_broker_all_orders()
    assert derivatives._stream_orders["working"] == existing


def test_phemex_native_empty_wallet_snapshot_wins_over_inflight_rest_discovery(derivatives):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    derivatives.stream = Mock()
    entered, release = Event(), Event()
    stale = {"id": "old-rest-order", "symbol": "BTC/USDC:USDC", "status": "open"}
    def fetch(symbol):
        if symbol == stale["symbol"]:
            entered.set()
            release.wait()
            return [stale]
        return []
    derivatives.api.fetch_open_orders = Mock(side_effect=fetch)
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(derivatives._pull_broker_all_orders)
        try:
            entered.wait()
            derivatives._on_ccxt_orders([], {"type": "swap", "settle": "USDT", "currency": "USDC"}, True)
        finally:
            release.set()
        assert pending.result() == []


def test_order_import_keeps_hedge_leg_and_settlement(derivatives):
    parsed = derivatives._parse_broker_order({
        "id": "contract-order", "symbol": "BTC/USDC:USDC", "type": "market", "side": "buy",
        "amount": 4, "status": "open", "info": {"posSide": "Short"}, "reduceOnly": True,
    }, "strategy")
    assert parsed.asset.symbol == "BTC/USDC:USDC"
    assert parsed.quote.symbol == "USDC"
    assert parsed.position_side == "short"
    assert parsed.reduce_only


def test_phemex_account_routes_follow_product_metadata_and_real_value_fields(derivatives):
    def response(params):
        currency = params["currency"]
        real = currency != "BTC"
        account = {"currency": currency,
                   "accountBalanceRv" if real else "accountBalanceEv": "100" if real else "100000000",
                   "totalUsedBalanceRv" if real else "totalUsedBalanceEv": "10" if real else "10000000"}
        return {"code": 0, "data": {"account": account, "positions": []}}
    derivatives.api.privateGetGAccountsAccountPositions = Mock(side_effect=response)
    derivatives.api.privateGetAccountsAccountPositions = Mock(side_effect=response)

    snapshot = derivatives._phemex_contract_accounts()

    assert derivatives.api.privateGetGAccountsAccountPositions.call_count == 2
    derivatives.api.privateGetAccountsAccountPositions.assert_called_once_with({"currency": "BTC"})
    assert snapshot["balances"]["USDC"]["total"] == Decimal("100")
    assert snapshot["balances"]["USDC"]["free"] == Decimal("90")
    assert snapshot["balances"]["BTC"]["total"] == Decimal("1")


@pytest.mark.parametrize("active,error_code,skip", [
    # 39108 "Currency not supported." means the account has no wallet in that
    # settlement currency, so it holds nothing there even while a market in it
    # is listed (Phemex testnet lists LINK/USD:USD but has no USD wallet).
    (False, 39108, True), (True, 39108, True), (None, 39108, True),
    (False, 10002, False), (True, 10002, False),
])
def test_phemex_retired_unsupported_settlement_does_not_break_other_wallets(
        derivatives, active, error_code, skip):
    import ccxt

    # Shape and code come from Phemex's account endpoint. Retired market
    # metadata can still name a currency the account API no longer supports.
    obsolete = deepcopy(derivatives.api.markets["BTC/USD:BTC"])
    obsolete.update(symbol="ETH/USD:USD", id="ETHUSD", settle="USD", active=active)
    derivatives.api.markets[obsolete["symbol"]] = obsolete
    derivatives.api.privateGetGAccountsAccountPositions = Mock(return_value={
        "code": 0, "data": {"account": {"accountBalanceRv": "0", "totalUsedBalanceRv": "0"},
                             "positions": []}})
    valid = {"code": 0, "data": {"account": {"accountBalanceEv": 100000000,
                                              "totalUsedBalanceEv": 0}, "positions": []}}

    def legacy(params):
        if params["currency"] == "USD":
            raise ccxt.ExchangeError(
                'phemex {"code":%s,"msg":"Currency not supported.","data":null}' % error_code)
        return valid

    derivatives.api.privateGetAccountsAccountPositions = Mock(side_effect=legacy)
    if skip:
        result = derivatives._phemex_contract_accounts()
        assert set(result["balances"]) == {"BTC", "USDT", "USDC"}
        assert result["balances"]["BTC"]["total"] == Decimal("1")
    else:
        with pytest.raises(ccxt.ExchangeError):
            derivatives._phemex_contract_accounts()


def test_phemex_equity_adds_collateral_and_settlement_pnl_once(derivatives):
    derivatives.api.fetch_balance = Mock(return_value={"total": {"USDT": 100, "BTC": 0.01}})
    derivatives.api.fetch_ticker = Mock(return_value={"last": 20000})
    derivatives._phemex_contract_accounts = Mock(return_value={
        "balances": {"USDT": {"total": Decimal("1000"), "free": Decimal("900"), "used": Decimal("100")},
                     "BTC": {"total": Decimal("0.02"), "free": Decimal("0.01"), "used": Decimal("0.01")}},
        "positions": [{"symbol": "BTC/USDT:USDT", "unrealizedPnl": 20},
                      {"symbol": "BTC/USD:BTC", "unrealizedPnl": 0.001}],
    })

    cash, holdings, equity = derivatives._get_balances_at_broker(Asset("USDT", "crypto"), None)

    assert (cash, holdings, equity) == (1100, 640, 1740)


@pytest.mark.parametrize("symbol", ["BTC/USDT:USDT", "BTC/USDC:USDC"])
def test_phemex_position_mode_uses_same_documented_v2_family(derivatives, symbol):
    derivatives.api.privatePutGPositionsSwitchPosModeSync = Mock(return_value={"code": 0})
    derivatives.set_position_mode(True, Asset(symbol, "crypto_future"))
    derivatives.api.privatePutGPositionsSwitchPosModeSync.assert_called_once_with({
        "symbol": derivatives.get_market(symbol)["id"], "targetPosMode": "Hedged"})


@pytest.mark.parametrize("symbol", ["BTC/USDT:USDT", "BTC/USDC:USDC", "BTC/USD:BTC"])
def test_phemex_native_contract_order_serialization(derivatives, symbol):
    derivatives.api.create_order = type(derivatives.api).create_order.__get__(derivatives.api)
    derivatives.api.request = Mock(return_value={"code": 0, "data": {"orderID": "native-order"}})
    submitted = Order("strategy", derivatives.get_asset(symbol), 4, "buy", limit_price=20000,
                      position_side="short")
    submitted.reduce_only = True

    derivatives._submit_order(submitted)

    assert submitted.identifier == "native-order", submitted.error_message
    request = derivatives.api.request.call_args.args[3]
    market = derivatives.get_market(symbol)
    assert Decimal(str(request["orderQty" if market["inverse"] else "orderQtyRq"])) == 4
    assert request["posSide"] == "Short"
    assert request["reduceOnly"]


def test_cancel_selects_the_original_hedge_leg(derivatives):
    submitted = Order("strategy", derivatives.get_asset("BTC/USDC:USDC"), 4, "buy", position_side="short")
    submitted.pair = submitted.asset.symbol
    derivatives.api.cancel_order = Mock(return_value={"id": submitted.identifier, "status": "canceled"})

    derivatives.cancel_order(submitted)

    assert derivatives.api.cancel_order.call_args.kwargs["params"]["posSide"] == "Short"


def test_amend_uses_unified_api_and_keeps_quantity_and_leg(derivatives):
    submitted = Order("strategy", derivatives.get_asset("BTC/USDC:USDC"), 4, "buy",
                      limit_price=20000, position_side="short")
    submitted.status = "new"
    derivatives.api.edit_order = Mock(return_value={"id": submitted.identifier, "status": "open"})

    derivatives.modify_order(submitted, limit_price=20100)

    args, kwargs = derivatives.api.edit_order.call_args
    assert args[:4] == (submitted.identifier, "BTC/USDC:USDC", "limit", "buy")
    assert Decimal(str(args[4])) == 4
    assert Decimal(str(args[5])) == 20100
    assert kwargs["params"]["posSide"] == "Short"
    assert submitted.limit_price == 20100


@pytest.mark.parametrize("symbol", ["BTC/USDT:USDT", "BTC/USDC:USDC", "BTC/USD:BTC"])
def test_smart_limit_executor_amends_contract_without_losing_hedge_leg(derivatives, symbol, monkeypatch):
    from lumibot.entities import SmartLimitConfig
    from lumibot.strategies.strategy_executor import StrategyExecutor
    from tests.test_smart_limit_broker_lifecycle import _Strategy

    submitted = Order("strategy", derivatives.get_asset(symbol), 4, "buy", limit_price=100,
                      position_side="short", reduce_only=True)
    derivatives._submit_order(submitted)
    submitted.order_type = Order.OrderType.SMART_LIMIT
    submitted.smart_limit = SmartLimitConfig(preset="fast", step_seconds=1, final_hold_seconds=30)
    submitted._smart_limit_state = {
        "created_at": 0, "step_index": 0, "steps": 3, "step_seconds": 1, "final_hold_seconds": 30,
    }
    derivatives.api.edit_order = Mock(return_value={"id": submitted.identifier, "status": "open"})
    strategy = _Strategy(derivatives)
    strategy._name = "strategy"
    monkeypatch.setattr("lumibot.strategies.strategy_executor.time.monotonic", lambda: 1.1)
    StrategyExecutor(strategy)._process_smart_limit_orders()

    args, kwargs = derivatives.api.edit_order.call_args
    assert args[:4] == (submitted.identifier, symbol, "limit", "buy")
    assert Decimal(str(args[4])) == 4
    assert kwargs["params"]["posSide"] == "Short"
    assert kwargs["params"]["reduceOnly"]
    assert submitted.order_type == Order.OrderType.SMART_LIMIT


def test_single_position_lookup_matches_contract_without_breaking_spot(derivatives):
    derivatives._pull_broker_positions = Mock(return_value=[
        {"currency": "BTC", "total": 1, "free": 1, "used": 0},
        {"symbol": "BTC/USDC:USDC", "contracts": 4, "side": "short"},
    ])

    assert derivatives._pull_broker_position(Asset("BTC", "crypto"))["total"] == 1
    assert derivatives._pull_broker_position(derivatives.get_asset("BTC/USDC:USDC"))["contracts"] == 4


def test_single_position_lookup_requires_leg_only_when_actually_ambiguous(derivatives):
    derivatives._pull_broker_positions = Mock(return_value=[
        {"symbol": "BTC/USDC:USDC", "contracts": 4, "side": "long", "hedged": True},
        {"symbol": "BTC/USDC:USDC", "contracts": 2, "side": "short", "hedged": True},
    ])
    asset = derivatives.get_asset("BTC/USDC:USDC")

    with pytest.raises(ValueError, match="position_side"):
        derivatives._pull_broker_position(asset)
    assert derivatives._pull_broker_position(asset, position_side="short")["contracts"] == 2


@pytest.mark.parametrize("symbol,raw_fee,cost,currency", [
    ("BTC/USDT:USDT", {"cumFeeRv": "0.02"}, 0.02, "USDT"),
    ("BTC/USDC:USDC", {"cumFeeRv": "-0.01"}, -0.01, "USDC"),
    ("BTC/USD:BTC", {"cumFeeEv": "100"}, 0.000001, "BTC"),
])
def test_phemex_cumulative_native_fee_keeps_settlement_and_rebates(derivatives, symbol, raw_fee, cost, currency):
    order = Order("test-strategy", derivatives.get_asset(symbol), 4, "buy")
    order.pair = symbol
    derivatives._apply_ccxt_order_observation(order, {"status": "open", "filled": 0, "info": raw_fee})

    assert order.fees == [{"currency": currency, "cost": cost}]



@pytest.mark.parametrize(
    "info, expected",
    [
        ({"positionIdx": "1"}, "long"),  # hedge-mode buy leg (Bybit style)
        ({"positionIdx": 2}, "short"),  # hedge-mode sell leg
        ({"positionIdx": "0"}, None),  # one-way mode nets: no leg
        ({"holdSide": "short"}, "short"),  # two-way position side (Bitget style)
        ({"holdSide": "buy"}, None),  # one-way value is a direction, not a leg
        ({"positionSide": "BOTH"}, None),
    ],
)
def test_order_import_reads_exchange_hedge_leg_fields(derivatives, info, expected):
    parsed = derivatives._parse_broker_order({
        "id": "contract-order", "symbol": "BTC/USDC:USDC", "type": "market", "side": "sell",
        "amount": 2, "status": "open", "info": info,
    }, "strategy")
    assert parsed.position_side == expected


def test_hedged_order_side_is_never_stored_as_a_position_leg(derivatives):
    # Orders carry buy/sell, not long/short; a hedged flag must not turn "sell" into a leg name.
    parsed = derivatives._parse_broker_order({
        "id": "contract-order", "symbol": "BTC/USDC:USDC", "type": "market", "side": "sell",
        "amount": 2, "status": "open", "hedged": True, "info": {},
    }, "strategy")
    assert parsed.position_side in (None, "long", "short")
    assert parsed.position_side != "sell"


def test_position_snapshot_reads_position_index_legs(derivatives):
    # Unified rows without a hedged flag: the native position index alone names each leg,
    # so neither leg is dropped as a duplicate of the other.
    derivatives.api.fetch_balance = Mock(return_value={"total": {}})
    derivatives._fetch_derivative_positions = Mock(return_value=[
        {"symbol": "BTC/USDC:USDC", "contracts": 3, "side": "long", "contractSize": 1, "info": {"positionIdx": "1"}},
        {"symbol": "BTC/USDC:USDC", "contracts": 1, "side": "short", "contractSize": 1, "info": {"positionIdx": "2"}},
    ])
    positions = derivatives._pull_positions(SimpleNamespace(name="strategy", quote_asset=Asset("USDT", "crypto")))
    assert sorted((p.position_side, p.quantity) for p in positions) == [("long", 3), ("short", -1)]


# Phemex hedge-mode cancel/amend (Dev testnet, Dec 1-2 2026): an order read back from Phemex's
# open-order list carries no hedge leg, so ccxt sends posSide "Merged" and a Hedge-mode account
# answers 20004 TE_ERR_INCONSISTENT_POS_MODE. The cancel crashed and the order stayed open.
_POS_MODE_REPLY = 'phemex {"code":20004,"msg":"TE_ERR_INCONSISTENT_POS_MODE","data":null}'


def _phemex_row(status, side="Buy", **extra):
    row = {"orderID": "resting-order", "clOrdID": "", "symbol": "BTCUSDT", "side": side,
           "orderType": "Limit", "priceRp": "20000", "orderQtyRq": "4", "leavesQtyRq": "4",
           "cumQtyRq": "0", "closedPnlRv": "0", "timeInForce": "GoodTillCancel",
           "reduceOnly": False, "ordStatus": status, "actionTimeNs": "1764691951000000000"}
    row.update(extra)
    return {"code": 0, "msg": "", "data": row}


def _imported_open_order(derivatives, side="buy", reduce_only=False, position_side=None):
    # The shape LumiBot builds from a G open-order row: no posSide field, so no leg.
    imported = derivatives._parse_broker_order({
        "id": "resting-order", "symbol": "BTC/USDT:USDT", "type": "limit", "side": side,
        "amount": 4, "price": 20000, "status": "open", "reduceOnly": reduce_only,
        "info": {} if position_side is None else {"posSide": position_side.capitalize()},
    }, "strategy")
    imported.pair = imported.asset.symbol
    return imported


def _native(derivatives, *replies):
    import ccxt

    derivatives.api.cancel_order = type(derivatives.api).cancel_order.__get__(derivatives.api)
    derivatives.api.edit_order = type(derivatives.api).edit_order.__get__(derivatives.api)
    derivatives.api.request = Mock(side_effect=[
        ccxt.ExchangeError(reply) if isinstance(reply, str) else reply for reply in replies
    ])
    return derivatives.api.request


@pytest.mark.parametrize(
    "side, reduce_only, leg",
    [("buy", False, "Long"), ("sell", False, "Short"), ("buy", True, "Short"), ("sell", True, "Long")],
)
def test_phemex_hedge_cancel_without_known_leg_retries_once_with_the_orders_leg(
    derivatives, side, reduce_only, leg,
):
    resting = _imported_open_order(derivatives, side=side, reduce_only=reduce_only)
    assert resting.position_side is None
    request = _native(derivatives, _POS_MODE_REPLY, _phemex_row("Canceled", side=side.capitalize()))

    derivatives.cancel_order(resting)

    sent = [call.args[3] for call in request.call_args_list]
    assert [body["posSide"] for body in sent] == ["Merged", leg]
    assert resting.status == "canceled"
    assert resting.position_side == leg.lower()


def test_phemex_one_way_cancel_with_stale_leg_retries_once_as_merged(derivatives):
    resting = _imported_open_order(derivatives, position_side="long")
    request = _native(derivatives, _POS_MODE_REPLY, _phemex_row("Canceled"))

    derivatives.cancel_order(resting)

    assert [call.args[3]["posSide"] for call in request.call_args_list] == ["Long", "Merged"]
    assert resting.status == "canceled"
    assert resting.position_side is None


def test_phemex_hedge_amend_without_known_leg_retries_once_with_the_orders_leg(derivatives):
    resting = _imported_open_order(derivatives)
    resting.status = "new"
    request = _native(derivatives, _POS_MODE_REPLY, _phemex_row("New", priceRp="20100"))

    derivatives.modify_order(resting, limit_price=20100)

    sent = [call.args[3] for call in request.call_args_list]
    assert [body["posSide"] for body in sent] == ["Merged", "Long"]
    assert Decimal(sent[1]["priceRp"]) == 20100
    assert resting.limit_price == 20100


def test_phemex_cancel_does_not_retry_other_rejections(derivatives):
    import ccxt

    resting = _imported_open_order(derivatives)
    request = _native(derivatives, 'phemex {"code":10002,"msg":"OM_ORDER_NOT_FOUND","data":null}')

    with pytest.raises(ccxt.BaseError):
        derivatives.cancel_order(resting)

    assert request.call_count == 1


def test_phemex_cancel_stops_after_one_position_mode_retry(derivatives):
    import ccxt

    resting = _imported_open_order(derivatives)
    request = _native(derivatives, _POS_MODE_REPLY, _POS_MODE_REPLY)

    with pytest.raises(ccxt.ExchangeError, match="20004"):
        derivatives.cancel_order(resting)

    assert request.call_count == 2


@pytest.mark.parametrize("value, expected", [("1", "long"), ("2", "short"), ("3", None), (1, "long")])
def test_order_import_reads_phemex_numeric_position_side(derivatives, value, expected):
    parsed = derivatives._parse_broker_order({
        "id": "contract-order", "symbol": "BTC/USDT:USDT", "type": "limit", "side": "buy",
        "amount": 2, "price": 20000, "status": "open", "info": {"posSide": value},
    }, "strategy")
    assert parsed.position_side == expected
