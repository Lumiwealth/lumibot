"""Targeted offline coverage tests for MetaMask broker (`lumibot/brokers/metamask.py`)
and native execution engine (`lumibot/tools/metamask/engine.py`).
"""

from __future__ import annotations

import time
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import requests
from eth_account import Account
from eth_account.messages import encode_typed_data

from lumibot.brokers import MetaMask
from lumibot.brokers.broker import ORDER_NATIVE, ORDER_UNSUPPORTED, OrderSupport
from lumibot.entities import Asset, CashEvent, CashEventSync, ContractSpec, Order
from lumibot.tools.metamask.engine import ExecutionEngine
from lumibot.tools.metamask.journal import Journal
from lumibot.tools.metamask.models import PerpIntent
from lumibot.tools.metamask.provider import (
    HYPERLIQUID_SIGNING_CHAIN,
    METAMASK_WALLET_ORIGIN,
    Credentials,
    GuardPolicy,
    MetaMaskError,
    SignatureJob,
)
from lumibot.tools.metamask.venue import HyperliquidVenue, Market, action_typed_data, typed_data_hash
from lumibot.tools.metamask_client import MetaMaskAPIError

SIGNER = Account.from_key("0x" + "09" * 32)
WALLET = SIGNER.address.lower()
WALLET_2 = "0x" + "2" * 40
CONFIG = {"WALLET_ADDRESS": WALLET, "NETWORK": "testnet", "AGENT_ID": "agent"}


def _sign(data: dict[str, object]) -> str:
    return "0x" + SIGNER.sign_message(encode_typed_data(full_message=data)).signature.hex().removeprefix("0x")


def _binding_dict(**overrides) -> dict[str, object]:
    base = {
        "id": "agent",
        "projectId": "proj-1",
        "wallet": WALLET,
        "network": "testnet",
        "enabled": True,
        "expiresAt": int(time.time() * 1000) + 86_400_000,
        "policyDigest": "a" * 64,
        "markets": ["BTC"],
        "chains": [421614],
        "assets": [],
        "maxOrderUsd": "100",
        "maxDailyUsd": "500",
        "maxLeverage": 5,
        "maxSlippageBps": 50,
    }
    base.update(overrides)
    return base


def _perp_order(**kwargs) -> Order:
    asset = kwargs.pop("asset", Asset("BTC", asset_type="crypto_future"))
    quote = kwargs.pop("quote", Asset("USDC", asset_type="crypto"))
    qty = kwargs.pop("quantity", Decimal("0.01"))
    side = kwargs.pop("side", "buy")
    return Order("strat", asset, qty, side, quote=quote, **kwargs)


@pytest.fixture
def broker():
    inst = MetaMask(CONFIG, connect_stream=False, start_orders_thread=False)
    inst.client = Mock()
    inst.client.config = dict(CONFIG)
    inst.client.network = "testnet"
    inst.client.verify.return_value = {"wallet": WALLET, "network": "testnet"}
    yield inst
    inst._stop_event.set()


@pytest.fixture
def make_engine(tmp_path):
    created = []

    def _factory(*, network="testnet", binding_overrides=None):
        idx = len(created)
        jdir = tmp_path / f"eng_{idx}"
        jdir.mkdir(mode=0o700)
        journal = Journal(jdir / "broker.sqlite")
        journal.bind(_binding_dict(network=network, **(binding_overrides or {})))
        provider = Mock()
        provider.credentials.return_value = Credentials("proj-1", "access-tok")
        provider.policy.return_value = GuardPolicy("policy", "a" * 64)
        venue = Mock(spec=HyperliquidVenue)
        venue.network = network
        venue.market.return_value = Market("BTC", 0, 5, 40)
        venue.price.return_value = Decimal("20000")
        venue.fee_rate.return_value = Decimal("0.00045")
        venue.account.return_value = {"cash": "100", "equity": "100", "positionsValue": "0", "currency": "USDC", "positions": []}
        venue.fills.return_value = []
        venue.frontend_open_orders.return_value = []
        venue.order_action.side_effect = lambda *args, **kw: {
            "type": "order",
            "orders": [
                {
                    "a": 0,
                    "b": args[1] == "buy",
                    "p": "20000",
                    "s": format(args[2], "f"),
                    "r": args[6],
                    "t": {"limit": {"tif": "Gtc"}},
                    "c": args[7],
                }
            ],
            "grouping": "na",
        }
        eng = ExecutionEngine(journal, provider, venue, "agent")
        created.append((eng, journal))
        return eng

    yield _factory
    for _, j in created:
        j.close()


# ===========================================================================
# PART 1: lumibot/brokers/metamask.py
# ===========================================================================


class TestMetaMaskBrokerGaps:
    def test_init_identity_contract_spec_size_rules_and_supports_order(self, broker):
        # Invalid MODE
        with pytest.raises(ValueError, match="MODE must be"):
            MetaMask({"MODE": "futures", "NETWORK": "testnet"}, connect_stream=False, start_orders_thread=False)

        # _order_checkpoint_account_identity fallbacks & without AGENT_ID
        broker.client.config = "not-a-dict"
        broker.config = "not-a-dict"
        assert broker._order_checkpoint_account_identity() is None

        broker.config = {"WALLET_ADDRESS": WALLET, "NETWORK": "testnet"}
        ident = broker._order_checkpoint_account_identity()
        assert ident == {"wallet_address": WALLET, "network": "testnet", "mode": "perp"}
        assert "agent_id" not in ident

        # get_contract_spec: pre-existing spec, wrong asset type, wrong quote, non-Asset duck type
        preset = ContractSpec(base="BTC", quote="USDC", settle="USDC", contract_size=Decimal("1"), inverse=False, quantity_unit="base")
        duck_with_spec = SimpleNamespace(symbol="BTC", asset_type="crypto_future", contract_spec=preset)
        assert broker.get_contract_spec(duck_with_spec) is preset

        with pytest.raises(ValueError, match="crypto_future"):
            broker.get_contract_spec(Asset("ETH", asset_type="crypto"))
        with pytest.raises(ValueError, match="settle in USDC"):
            broker.get_contract_spec(Asset("BTC", asset_type="crypto_future"), quote=Asset("USD", asset_type="forex"))

        broker.client.market.return_value = Market("BTC", 0, 5, 40)
        duck = SimpleNamespace(symbol="BTC", asset_type="crypto_future")
        spec = broker.get_contract_spec(duck)
        assert spec.base == "BTC" and not hasattr(duck, "_resolved_contract_spec")

        # get_order_size_rules non-USDC quote
        with pytest.raises(ValueError, match="settle in USDC"):
            broker.get_order_size_rules(Asset("BTC", asset_type="crypto_future"), quote="USDT")

        # supports_order unsupported order_class
        sup = broker.supports_order(order_class="weird_class")
        assert sup.mode == ORDER_UNSUPPORTED

    def test_submit_order_validation_and_timeout_with_children(self, broker, monkeypatch):
        # _normalize_side & _build_child_payload errors
        with pytest.raises(ValueError, match="Unsupported MetaMask order side"):
            broker._normalize_side("hold")

        parent = _perp_order(order_type="limit", limit_price=Decimal("20000"))
        diff_asset_child = _perp_order(asset=Asset("ETH", asset_type="crypto_future"), side="sell", order_type="limit", limit_price=Decimal("2100"))
        with pytest.raises(ValueError, match="same asset"):
            broker._build_child_payload(parent, diff_asset_child)

        mkt_child = _perp_order(side="sell", order_type="market")
        with pytest.raises(ValueError, match="not supported"):
            broker._build_child_payload(parent, mkt_child)

        # Quote != USDC, multiplier != 1, extra custom_params
        with pytest.raises(ValueError, match="settle in USDC"):
            broker._submit_order(_perp_order(quote=Asset("USDT", asset_type="crypto"), order_type="market"))

        bad_mult_asset = Asset("BTC", asset_type="crypto_future", multiplier=10)
        with pytest.raises(ValueError, match="multiplier=1"):
            broker._submit_order(_perp_order(asset=bad_mult_asset, order_type="market"))

        with pytest.raises(ValueError, match="Unsupported MetaMask order parameters"):
            broker._submit_order(_perp_order(order_type="market", custom_params={"bad_param": 1}))

        # Simple trigger tif != gtc
        with pytest.raises(ValueError, match="time_in_force='gtc' only"):
            broker._submit_order(_perp_order(order_type="stop", stop_price=Decimal("19000"), time_in_force="ioc"))

        # Simple stop & stop_limit with custom_params["tpsl"]
        broker.client.submit.side_effect = lambda req: {"id": req["id"], "request": req, "state": "open", "filledQuantity": "0"}
        o_stop = _perp_order(order_type="stop", stop_price=Decimal("19000"), custom_params={"tpsl": "tp"})
        broker._submit_order(o_stop)
        assert broker.client.submit.call_args[0][0]["tpsl"] == "tp"

        o_sl = _perp_order(order_type="stop_limit", stop_price=Decimal("19000"), stop_limit_price=Decimal("18900"), custom_params={"tpsl": "sl"})
        broker._submit_order(o_sl)
        assert broker.client.submit.call_args[0][0]["tpsl"] == "sl"

        # Grouped order missing child_orders
        o_empty_br = _perp_order(
            order_type="market",
            order_class="bracket",
            child_orders=[_perp_order(side="sell", order_type="limit", limit_price=Decimal("22000"))],
        )
        o_empty_br.child_orders = []
        with pytest.raises(ValueError, match="requires child orders"):
            broker._submit_order(o_empty_br)

        # Bracket market entry with time_in_force='day' -> 'ioc', invalid tif -> ValueError
        tp = _perp_order(side="sell", order_type="limit", limit_price=Decimal("22000"))
        o_br_day = _perp_order(order_type="market", order_class="bracket", time_in_force="day", child_orders=[tp])
        broker._submit_order(o_br_day)
        assert broker.client.submit.call_args[0][0]["tif"] == "ioc"

        tp2 = _perp_order(side="sell", order_type="limit", limit_price=Decimal("22000"))
        o_br_bad_tif = _perp_order(order_type="limit", limit_price=Decimal("20000"), order_class="bracket", time_in_force="fok", child_orders=[tp2])
        with pytest.raises(ValueError, match="gtc, ioc, or alo"):
            broker._submit_order(o_br_bad_tif)

        # Bypass supports_order to hit defensive order_type checks (lines 284 and 342)
        monkeypatch.setattr(broker, "supports_order", lambda *a, **kw: OrderSupport(ORDER_NATIVE, ""))
        o_weird_simple = _perp_order(order_type="market")
        o_weird_simple.order_type = "weird"
        with pytest.raises(ValueError, match="not supported"):
            broker._submit_order(o_weird_simple)

        o_weird_br = _perp_order(order_type="market", order_class="bracket", child_orders=[_perp_order(side="sell", order_type="limit", limit_price=Decimal("22000"))])
        o_weird_br.order_type = "stop"
        with pytest.raises(ValueError, match="not supported for bracket"):
            broker._submit_order(o_weird_br)
        monkeypatch.undo()

        # Timeout on order with child_orders populates unknown childOperations AND already-tracked skips append
        broker.client.submit.side_effect = requests.Timeout("net timeout")
        c_to = _perp_order(side="sell", order_type="limit", limit_price=Decimal("22000"), time_in_force="gtc")
        o_to = _perp_order(order_type="limit", limit_price=Decimal("20000"), order_class="bracket", time_in_force="gtc", child_orders=[c_to])
        # Pre-seed c_to in observations to also hit branch 389->388
        broker._observations[str(c_to.identifier)] = (Decimal(0), Decimal(0), "prepared")
        res = broker._submit_order(o_to)
        assert res._raw["state"] == "unknown"
        assert res._raw["childOperations"][0]["id"] == str(c_to.identifier)

    def test_swap_pull_child_observation_parse_cash_balances_and_polling(self, broker):
        # swap in perp mode -> ValueError
        eth = Asset("ETH", asset_type="crypto", chain_id=1, token_address="native", decimals=18)
        usdc = Asset("USDC", asset_type="crypto", chain_id=1, token_address="0x" + "3" * 40, decimals=6)
        with pytest.raises(ValueError, match="MODE='spot'"):
            broker.swap(eth, usdc, Decimal("1"))

        # get_swap hits matching swap and returns None when missing
        broker.client.orders.return_value = [{"id": "sw-1", "request": {"kind": "swap"}, "state": "filled"}]
        assert broker.get_swap("sw-1")["id"] == "sw-1"
        assert broker.get_swap("sw-missing") is None

        # _pull_broker_order finds parent, finds child, returns None when missing
        parent_op = {
            "id": "p-1",
            "request": {"kind": "perp", "symbol": "BTC", "side": "buy", "quantity": "1", "orderType": "limit", "limitPrice": "100", "leverage": 3},
            "state": "canceled",
            "filledQuantity": "0",
            "orderRelease": {"state": "not_released", "source": "native_plan_local_cancel", "clientOrderId": "0x" + "a" * 32},
            "childOperations": [
                {
                    "id": "c-1",
                    "state": "canceled",
                    "clientOrderId": "0x" + "b" * 32,
                    "rejectionReason": "margin rejected",
                    "request": {"kind": "perp", "id": "c-1", "symbol": "BTC", "side": "sell", "quantity": "1", "orderType": "limit", "limitPrice": "120"},
                },
                {
                    "id": "c-2",
                    "state": "open",
                    "message": "explicit child msg",
                    "side": "sell",
                    "quantity": "1",
                    "orderType": "stop",
                    "stopPrice": "90",
                },
            ],
        }
        broker.client.orders.return_value = [parent_op]
        assert broker._pull_broker_order("p-1")["id"] == "p-1"
        c1_obs = broker._pull_broker_order("c-1")
        assert c1_obs["request"]["leverage"] == 3
        assert c1_obs["message"] == "margin rejected"
        assert c1_obs["orderRelease"]["clientOrderId"] == "0x" + "b" * 32
        c2_obs = broker._pull_broker_order("c-2")
        assert c2_obs["message"] == "explicit child msg"
        assert broker._pull_broker_order("missing") is None

        # _parse_broker_order: swap rejected, non-dict child skipped, OTO 1 child (no dependent_order), parentId set, _first_iteration=False terminal
        with pytest.raises(ValueError, match="get_swap"):
            broker._parse_broker_order({"id": "sw", "request": {"kind": "swap"}, "state": "filled"}, "strat")

        broker._first_iteration = False
        oto_resp = {
            "id": "oto-1",
            "parentId": "root-0",
            "request": {
                "kind": "perp",
                "symbol": "BTC",
                "side": "buy",
                "quantity": "1",
                "orderType": "limit",
                "orderClass": "oto",
                "limitPrice": "100",
                "leverage": 1,
            },
            "state": "canceled",
            "filledQuantity": "0",
            "childOperations": [
                "bad-child-entry",
                {"id": "oto-c1", "side": "sell", "quantity": "1", "orderType": "limit", "limitPrice": "120", "state": "canceled", "filledQuantity": "0"},
            ],
        }
        parsed = broker._parse_broker_order(oto_resp, "strat")
        assert parsed.parent_identifier == "root-0"
        assert len(parsed.child_orders) == 1 and parsed.child_orders[0].dependent_order is None

        # _process_broker_synced_order already tracked returns early
        broker._first_iteration = True
        tracked = _perp_order(order_type="limit", limit_price=Decimal("100"), identifier="dup-1")
        broker._new_orders.append(tracked)
        broker._invalidate_order_caches()
        broker._process_broker_synced_order(tracked)  # early return line 621

        # get_cash_events complete and incomplete
        ev = CashEvent(
            broker_name="metamask",
            broker_event_id="ev-1",
            event_type="deposit",
            amount=10.0,
            occurred_at=__import__("datetime").datetime(2026, 1, 1, tzinfo=__import__("datetime").timezone.utc),
            currency="USDC",
        )
        start_utc = __import__("datetime").datetime(2026, 1, 1, tzinfo=__import__("datetime").timezone.utc)
        now_utc = __import__("datetime").datetime(2026, 1, 2, tzinfo=__import__("datetime").timezone.utc)
        broker.get_cash_event_sync = Mock(
            return_value=CashEventSync(
                events=(ev,), broker_name="metamask", account_id="a", mode="paper", start=start_utc, end=now_utc, state="complete", reason_code=None, fetched_at=now_utc
            )
        )
        assert broker.get_cash_events() == [ev]
        broker.get_cash_event_sync = Mock(
            return_value=CashEventSync(
                events=(), broker_name="metamask", account_id="a", mode="paper", start=start_utc, end=now_utc, state="partial", reason_code="cash_event_limit", fetched_at=now_utc
            )
        )
        with pytest.raises(MetaMaskAPIError, match="CASH_HISTORY_INCOMPLETE"):
            broker.get_cash_events()

        # get_funding_payments: perp delegates, spot raises ValueError (lines 701-703)
        broker.client.funding.return_value = [{"delta": {"coin": "BTC"}}]
        assert broker.get_funding_payments(0, 100, "BTC") == [{"delta": {"coin": "BTC"}}]
        broker.mode = "spot"
        with pytest.raises(ValueError, match="perpetuals only"):
            broker.get_funding_payments(0, 100)

        # _pull_positions in spot mode: missing asset -> UNBOUND_ASSET, valid asset -> Position (lines 718-723)
        broker.client.account.return_value = {
            "cash": "0", "positionsValue": "10", "equity": "10", "currency": "USD",
            "positions": [{"symbol": "ETH", "quantity": "1", "marketValue": "10"}],
        }
        with pytest.raises(MetaMaskAPIError, match="UNBOUND_ASSET"):
            broker._pull_positions("strat")
        broker.client.account.return_value = {
            "cash": "0", "positionsValue": "10", "equity": "10", "currency": "USD",
            "positions": [{
                "symbol": "ETH",
                "asset": {"symbol": "ETH", "chainId": 1, "address": "native", "decimals": 18},
                "quantity": "1",
                "marketValue": "10",
            }],
        }
        spot_pos = broker._pull_positions("strat")
        assert len(spot_pos) == 1 and spot_pos[0].asset.symbol == "ETH"
        broker.mode = "perp"

        # _get_balances_at_broker mismatch & valid
        broker.client.account.return_value = {"cash": "10", "positionsValue": "5", "equity": "15", "currency": "USDC", "positions": []}
        with pytest.raises(ValueError, match="denominated in USDC"):
            broker._get_balances_at_broker(Asset("USD", asset_type="forex"), None)
        assert broker._get_balances_at_broker(Asset("USDC", asset_type="crypto"), None) == (10.0, 5.0, 15.0)

        # do_polling: non-perp entry skipped (770), untracked parent without children (779->768),
        # two failing parents (777->768), untracked parent with bad child + untracked child + two failing tracked children (782, 784->780, 791->780)
        p1 = _perp_order(order_type="limit", limit_price=Decimal("100"), identifier="poll-p1")
        p2 = _perp_order(order_type="limit", limit_price=Decimal("100"), identifier="poll-p2")
        c1 = _perp_order(side="sell", order_type="limit", limit_price=Decimal("120"), identifier="poll-c1")
        c2 = _perp_order(side="sell", order_type="stop", stop_price=Decimal("80"), identifier="poll-c2")
        for o in (p1, p2, c1, c2):
            broker._new_orders.append(o)
        broker._invalidate_order_caches()

        broker._pull_broker_all_orders = Mock(
            return_value=[
                {"id": "sw-ignored", "request": {"kind": "swap"}, "state": "filled"},
                {"id": "untracked-no-kids", "request": {"kind": "perp"}, "state": "open"},
                {"id": "poll-p1", "request": {"kind": "perp"}, "state": "open", "filledQuantity": "999"},
                {"id": "poll-p2", "request": {"kind": "perp"}, "state": "open", "filledQuantity": "999"},
                {
                    "id": "untracked-parent",
                    "request": {"kind": "perp", "symbol": "BTC"},
                    "state": "open",
                    "childOperations": [
                        "bad-child",
                        {"id": "untracked-child", "state": "open"},
                        {"id": "poll-c1", "state": "open", "filledQuantity": "999"},
                        {"id": "poll-c2", "state": "open", "filledQuantity": "999"},
                    ],
                },
            ]
        )
        with pytest.raises(MetaMaskAPIError, match="INVALID_FILL"):
            broker.do_polling()

    def test_observe_oco_and_non_oco_error_and_transition_paths(self, broker):
        # _observe_children skips bad entries and untracked children, collects multiple child errors
        c1 = _perp_order(side="sell", order_type="limit", limit_price=Decimal("120"), identifier="oc-1")
        c2 = _perp_order(side="sell", order_type="stop", stop_price=Decimal("80"), identifier="oc-2")
        oco = _perp_order(side="sell", order_type="limit", order_class="oco", child_orders=[c1, c2], identifier="oco-main")
        broker._unprocessed_orders.extend([oco, c1, c2])
        broker._invalidate_order_caches()

        # OCO awaiting_approval -> submitted -> partial_fill -> rejected (using fresh OCOs) + terminal OCO with child_error
        broker._observe(oco, {"id": "oco-main", "request": {"kind": "perp", "orderClass": "oco", "symbol": "BTC"}, "state": "awaiting_approval", "childOperations": ["bad", {"id": "ghost"}]})
        assert oco.status == Order.OrderStatus.AWAITING_APPROVAL

        broker._observe(oco, {"id": "oco-main", "request": {"kind": "perp", "orderClass": "oco", "symbol": "BTC"}, "state": "submitted"})
        assert oco.status == Order.OrderStatus.SUBMITTED

        broker._observe(oco, {"id": "oco-main", "request": {"kind": "perp", "orderClass": "oco", "symbol": "BTC"}, "state": "partial_fill"})
        assert oco.status == Order.OrderStatus.PARTIALLY_FILLED

        broker._observe(oco, {"id": "oco-main", "request": {"kind": "perp", "orderClass": "oco", "symbol": "BTC"}, "state": "rejected", "message": "denied"})
        assert oco.status == Order.OrderStatus.ERROR

        # Already terminal OCO stays terminal AND raises child_error if child observation fails (912-913, 917-923)
        broker._observe(oco, {"id": "oco-main", "request": {"kind": "perp", "orderClass": "oco", "symbol": "BTC"}, "state": "open"})
        assert oco._raw["state"] == "rejected"

        with pytest.raises(MetaMaskAPIError, match="INVALID_FILL"):
            broker._observe(
                oco,
                {
                    "id": "oco-main",
                    "request": {"kind": "perp", "orderClass": "oco", "symbol": "BTC"},
                    "state": "open",
                    "childOperations": [
                        {"id": "oc-1", "state": "open", "filledQuantity": "999"},
                        {"id": "oc-2", "state": "open", "filledQuantity": "999"},
                    ],
                },
            )

        # OCO canceled transition emits CANCELED_ORDER (line 950)
        c_can1 = _perp_order(side="sell", order_type="limit", limit_price=Decimal("120"), identifier="oc-can1")
        c_can2 = _perp_order(side="sell", order_type="stop", stop_price=Decimal("80"), identifier="oc-can2")
        oco_can = _perp_order(side="sell", order_type="limit", order_class="oco", child_orders=[c_can1, c_can2], identifier="oco-can")
        broker._unprocessed_orders.extend([oco_can, c_can1, c_can2])
        broker._invalidate_order_caches()
        broker._observe(oco_can, {"id": "oco-can", "request": {"kind": "perp", "orderClass": "oco", "symbol": "BTC"}, "state": "canceled"})
        assert oco_can.is_canceled()

        # Non-terminal OCO raises child_error after updating container (961)
        c3 = _perp_order(side="sell", order_type="limit", limit_price=Decimal("120"), identifier="oc-3")
        c3b = _perp_order(side="sell", order_type="stop", stop_price=Decimal("80"), identifier="oc-3b")
        oco2 = _perp_order(side="sell", order_type="limit", order_class="oco", child_orders=[c3, c3b], identifier="oco-2")
        broker._unprocessed_orders.extend([oco2, c3, c3b])
        broker._invalidate_order_caches()
        with pytest.raises(MetaMaskAPIError, match="INVALID_FILL"):
            broker._observe(
                oco2,
                {
                    "id": "oco-2",
                    "request": {"kind": "perp", "orderClass": "oco", "symbol": "BTC"},
                    "state": "open",
                    "childOperations": [{"id": "oc-3", "state": "open", "filledQuantity": "999"}],
                },
            )

        # Non-OCO: awaiting_approval -> submitted (1014), negative incremental fill price -> INVALID_FILL (996),
        # AND simultaneous parent + child error logs child error and raises parent error (1033)
        c4 = _perp_order(side="sell", order_type="limit", limit_price=Decimal("120"), identifier="br-c4")
        br = _perp_order(order_type="limit", limit_price=Decimal("100"), order_class="bracket", child_orders=[c4], identifier="br-4")
        broker._unprocessed_orders.extend([br, c4])
        broker._invalidate_order_caches()

        broker._observe(br, {"id": "br-4", "request": {"kind": "perp", "symbol": "BTC"}, "state": "awaiting_approval", "filledQuantity": "0"})
        assert br.status == Order.OrderStatus.AWAITING_APPROVAL
        broker._observe(br, {"id": "br-4", "request": {"kind": "perp", "symbol": "BTC"}, "state": "submitted", "filledQuantity": "0"})
        assert br.status == Order.OrderStatus.SUBMITTED

        # First partial fill of 0.005 @ 20000 -> value=100; then 0.006 @ 100 -> value=0.6 -> delta price < 0 -> INVALID_FILL (996)
        broker._observe(
            br,
            {"id": "br-4", "request": {"kind": "perp", "symbol": "BTC"}, "state": "partial_fill", "filledQuantity": "0.005", "averagePrice": "20000"},
        )
        with pytest.raises(MetaMaskAPIError, match="Fill price must be positive"):
            broker._observe(
                br,
                {
                    "id": "br-4",
                    "request": {"kind": "perp", "symbol": "BTC"},
                    "state": "partial_fill",
                    "filledQuantity": "0.006",
                    "averagePrice": "100",
                    "childOperations": [{"id": "br-c4", "state": "open", "filledQuantity": "999"}],
                },
            )


# ===========================================================================
# PART 2: lumibot/tools/metamask/engine.py
# ===========================================================================


def _simple_intent(**overrides) -> dict[str, object]:
    base = {
        "kind": "perp",
        "id": "ord-1",
        "symbol": "BTC",
        "side": "buy",
        "quantity": "0.001",
        "orderType": "limit",
        "limitPrice": "20000",
        "leverage": 1,
        "reduceOnly": False,
        "tif": "gtc",
    }
    base.update(overrides)
    return base


def _bracket_intent(**overrides) -> dict[str, object]:
    base = {
        "kind": "perp",
        "id": "br-1",
        "symbol": "BTC",
        "side": "buy",
        "quantity": "0.001",
        "orderType": "limit",
        "limitPrice": "20000",
        "orderClass": "bracket",
        "leverage": 1,
        "reduceOnly": False,
        "tif": "gtc",
        "children": [
            {"id": "br-tp", "side": "sell", "quantity": "0.001", "orderType": "limit", "tpsl": "tp", "limitPrice": "22000"},
            {"id": "br-sl", "side": "sell", "quantity": "0.001", "orderType": "stop", "tpsl": "sl", "stopPrice": "18000"},
        ],
    }
    base.update(overrides)
    return base


def _oco_intent(**overrides) -> dict[str, object]:
    base = {
        "kind": "perp",
        "id": "oco-1",
        "symbol": "BTC",
        "side": "sell",
        "quantity": "0.001",
        "orderType": "limit",
        "orderClass": "oco",
        "leverage": 1,
        "reduceOnly": True,
        "tif": "gtc",
        "children": [
            {"id": "oco-tp", "side": "sell", "quantity": "0.001", "orderType": "limit", "tpsl": "tp", "limitPrice": "22000"},
            {"id": "oco-sl", "side": "sell", "quantity": "0.001", "orderType": "stop", "tpsl": "sl", "stopPrice": "18000"},
        ],
    }
    base.update(overrides)
    return base


class TestEngineGaps:
    def test_authority_lookup_collisions_and_submit_guards(self, make_engine):
        eng = make_engine()

        # _authority: projectId mismatch (59), network mismatch (61), expected != record (65)
        eng.provider.credentials.return_value = Credentials("other-proj", "tok")
        with pytest.raises(MetaMaskError, match="PROJECT_MISMATCH"):
            eng._authority()
        eng.provider.credentials.return_value = Credentials("proj-1", "tok")

        eng.venue.network = "mainnet"
        with pytest.raises(MetaMaskError, match="NETWORK_MISMATCH"):
            eng._authority()
        eng.venue.network = "testnet"

        with pytest.raises(MetaMaskError, match="POLICY_CHANGED"):
            eng._authority(expected={"different": True})

        # _operation unknown (75), _find_operation scans op with non-matching children (85->82)
        with pytest.raises(MetaMaskError, match="NOT_FOUND"):
            eng._operation("nope")
        op_with_child = {
            "id": "p-scan",
            "agent": "agent",
            "request": PerpIntent.parse(_bracket_intent(id="p-scan")).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "filled",
            "reservedUsd": "20",
            "filledQuantity": "0.001",
            "fees": [],
            "hashes": [],
            "childOperations": [{"id": "br-tp", "state": "filled"}, {"id": "br-sl", "state": "open"}],
        }
        eng.journal.save(op_with_child)
        with pytest.raises(MetaMaskError, match="NOT_FOUND"):
            eng._find_operation("does-not-exist")

        # _mark_children leaves already-terminal child alone (123->125)
        marked = eng._mark_children(op_with_child, "canceled")
        assert marked[0]["state"] == "filled" and marked[1]["state"] == "canceled"

        # _check_id_collisions: hits existing op id (201) AND request["children"] id when childOperations absent (211)
        with pytest.raises(MetaMaskError, match="ID_CONFLICT"):
            eng._check_id_collisions(PerpIntent.parse(_simple_intent(id="p-scan")))

        op_req_children_only = {
            "id": "p-reqkids",
            "agent": "agent",
            "request": PerpIntent.parse(
                _bracket_intent(
                    id="p-reqkids",
                    children=[
                        {"id": "rk-tp", "side": "sell", "quantity": "0.001", "orderType": "limit", "tpsl": "tp", "limitPrice": "22000"},
                    ],
                )
            ).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "filled",
            "reservedUsd": "20",
            "filledQuantity": "0.001",
            "fees": [],
            "hashes": [],
        }
        eng.journal.save(op_req_children_only)
        with pytest.raises(MetaMaskError, match="ID_CONFLICT"):
            eng._check_id_collisions(PerpIntent.parse(_simple_intent(id="rk-tp")))

        # submit() prior check under lock (lines 230-235): both matching and conflicting
        eng_race = make_engine()
        canon_req = PerpIntent.parse(_simple_intent(id="race-1")).record()
        prior_op = {
            "id": "race-1",
            "agent": "agent",
            "request": canon_req,
            "createdAt": 1,
            "updatedAt": 1,
            "state": "filled",
            "reservedUsd": "20",
            "filledQuantity": "0.001",
            "fees": [],
            "hashes": [],
        }
        eng_race.journal.save(prior_op)
        real_get = eng_race.journal.get
        calls = {"n": 0}

        def race_get(agent, op_id):
            calls["n"] += 1
            if calls["n"] == 1:
                return None
            return real_get(agent, op_id)

        eng_race.journal.get = race_get
        assert eng_race.submit(_simple_intent(id="race-1"))["state"] == "filled"
        calls["n"] = 0
        with pytest.raises(MetaMaskError, match="ID_CONFLICT"):
            eng_race.submit(_simple_intent(id="race-1", quantity="0.002"))
        eng_race.journal.get = real_get

        # submit() DEX symbol (240), MARKET_DENIED (247), UNKNOWN_MARKET mismatch (250), LEVERAGE_LIMIT (254),
        # malformed order_action (274), malformed grouped_order_action (343), reserve created=False (364)
        eng2 = make_engine(binding_overrides={"markets": ["BTC", "xyz:BTC"], "maxLeverage": 50})
        with pytest.raises(MetaMaskError, match="DEX_EXECUTION_UNQUALIFIED"):
            eng2.submit(_simple_intent(id="s-dex", symbol="xyz:BTC"))
        with pytest.raises(MetaMaskError, match="MARKET_DENIED"):
            eng2.submit(_simple_intent(id="s-eth", symbol="ETH"))

        eng2.venue.market.return_value = Market("ETH", 1, 5, 40)
        with pytest.raises(MetaMaskError, match="UNKNOWN_MARKET"):
            eng2.submit(_simple_intent(id="s-mis", symbol="BTC"))

        eng2.venue.market.return_value = Market("BTC", 0, 5, 3)
        with pytest.raises(MetaMaskError, match="LEVERAGE_LIMIT"):
            eng2.submit(_simple_intent(id="s-lev", symbol="BTC", leverage=5))

        eng2.venue.market.return_value = Market("BTC", 0, 5, 40)
        eng2.venue.order_action.side_effect = None
        eng2.venue.order_action.return_value = {"type": "order", "orders": []}
        with pytest.raises(MetaMaskError, match="INVALID_INTENT"):
            eng2.submit(_simple_intent(id="s-badact"))

        eng2.venue.grouped_order_action.return_value = {"type": "order", "orders": []}
        with pytest.raises(MetaMaskError, match="INVALID_INTENT"):
            eng2.submit(_bracket_intent(id="s-badgrp"))

        # reserve returns created=False (line 364)
        eng2.venue.order_action.return_value = {
            "type": "order",
            "orders": [{"a": 0, "b": True, "p": "20000", "s": "0.001", "r": False, "t": {"limit": {"tif": "Gtc"}}, "c": "0x" + "1" * 32}],
            "grouping": "na",
        }
        eng2.journal.reserve = Mock(return_value=({"id": "s-dup", "state": "open"}, False))
        assert eng2.submit(_simple_intent(id="s-dup"))["state"] == "open"

    def test_advance_restart_reconcile_leverage_and_step_edge_cases(self, make_engine):
        eng = make_engine()
        _, b_rec = eng._authority()

        # 1. Malformed providerOrderId in _advance_inner (line 409)
        bad_oid_op = {
            "id": "bad-oid",
            "agent": "agent",
            "request": PerpIntent.parse(_simple_intent(id="bad-oid")).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "open",
            "providerOrderId": "not-numeric",
            "reservedUsd": "25",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
        }
        eng.journal.save(bad_oid_op)
        res = eng._advance(bad_oid_op)
        assert res["state"] == "unknown" and res["reconciliationErrorCode"] == "RECONCILIATION_REQUIRED"

        # 2. Restart (ownerEpoch != self.epoch): provider.signature raises (483-484), non-terminal job (486), terminal job marks children rejected (495)
        br_req = PerpIntent.parse(_bracket_intent(id="rst-1")).record()
        br_op = {
            "id": "rst-1",
            "agent": "agent",
            "request": br_req,
            "createdAt": 1,
            "updatedAt": 1,
            "state": "unknown",
            "reservedUsd": "25",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
            "childOperations": [{"id": "br-tp", "state": "prepared"}, {"id": "br-sl", "state": "prepared"}],
        }
        eng.journal.save(br_op)
        plan = {
            "action": {"type": "order", "orders": [], "grouping": "normalTpsl"},
            "clientOrderId": "0x" + "1" * 32,
            "ownerEpoch": "old-epoch",
            "binding": b_rec,
            "wallet": WALLET,
            "network": "testnet",
            "projectId": "proj-1",
            "marketIndex": 0,
            "isCross": True,
            "origin": "lumibot",
            "feeRate": "0.00045",
        }
        eng.journal.save_effect(br_op, "plan", plan)
        eng.journal.save_effect(
            br_op,
            "order",
            {"requestId": "req-rst", "phase": "provider", "state": "pending", "origin": METAMASK_WALLET_ORIGIN},
        )

        eng.provider.signature.side_effect = MetaMaskError("PROVIDER_UNAVAILABLE", "down")
        assert eng._advance(br_op)["state"] == "unknown"

        eng.provider.signature.side_effect = None
        eng.provider.signature.return_value = SignatureJob("req-rst", WALLET, "AWAITING_MFA")
        assert eng._advance(br_op)["state"] == "unknown"

        eng.provider.signature.return_value = SignatureJob("req-rst", WALLET, "EXPIRED")
        res = eng._advance(br_op)
        assert res["state"] == "rejected"
        assert all(c["state"] == "rejected" for c in res["childOperations"])

        # 3. _reconcile_leverage marks children rejected (line 533) & _step venue-phase leverage + cancel (558, 561-562)
        lev_op = {
            "id": "lev-br",
            "agent": "agent",
            "request": PerpIntent.parse(_bracket_intent(id="lev-br")).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "unknown",
            "reservedUsd": "25",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
            "childOperations": [{"id": "br-tp", "state": "prepared"}],
        }
        eng.journal.save(lev_op)
        eng.journal.save_effect(lev_op, "plan", {**plan, "ownerEpoch": eng.epoch})
        eng.journal.save_effect(lev_op, "leverage", {"phase": "venue", "state": "released", "expiresAfter": 1})
        eng.venue.leverage.return_value = {"type": "cross", "value": 1}
        res_lev, ready = eng._step(lev_op, {**plan, "ownerEpoch": eng.epoch}, "leverage", {"type": "updateLeverage"})
        assert ready is False and res_lev["state"] == "rejected"
        assert res_lev["childOperations"][0]["state"] == "rejected"

        eng.journal.save_effect(lev_op, "cancel-1-1", {"phase": "venue", "state": "released", "expiresAfter": 9999999999999})
        _, ready_c = eng._step(lev_op, {**plan, "ownerEpoch": eng.epoch}, "cancel-1-1", {"type": "cancel", "cancels": []})
        assert ready_c is False

        # 4. _step: error before effect saved (effect is None -> 612, 606->610)
        err_op = {
            "id": "step-err",
            "agent": "agent",
            "request": PerpIntent.parse(_simple_intent(id="step-err")).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "prepared",
            "reservedUsd": "25",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
        }
        eng.journal.save(err_op)
        orig_auth = eng._authority
        eng._authority = Mock(side_effect=MetaMaskError("POLICY_CHANGED", "changed"))
        r_err, ok = eng._step(err_op, plan, "order", {"type": "order"})
        assert ok is False and r_err["state"] == "rejected"
        eng._authority = Mock(side_effect=MetaMaskError("REQUEST_REJECTED", "refused"))
        r_rej, ok = eng._step(err_op, plan, "order", {"type": "order"})
        assert ok is False and r_rej["state"] == "rejected"
        eng._authority = orig_auth

        # 5. _step SIGNED edge cases: old ownerEpoch (634), expired before sign check (641),
        # intent changed (650), legacy pre-anchor reservation reconstruction (662-670),
        # signature is None (682), expired inside submission lock (687)
        action = {"type": "order", "orders": [{"a": 0, "b": True, "p": "20000", "s": "0.001", "r": False, "t": {"limit": {"tif": "Gtc"}}, "c": "0x" + "1" * 32}], "grouping": "na"}
        future_exp = int(time.time() * 1000) + 300_000
        td = action_typed_data(action, 100, "testnet", future_exp)
        td_hash = typed_data_hash(td)
        sig_valid = _sign(td)

        def _seed_signed_step(op_id: str, *, op_extra=None, eff_extra=None, job=None, req_dict=None):
            req = PerpIntent.parse(req_dict or _simple_intent(id=op_id)).record()
            op = {
                "id": op_id,
                "agent": "agent",
                "request": req,
                "createdAt": 1,
                "updatedAt": 1,
                "state": "unknown",
                "reservedUsd": "50",
                "filledQuantity": "0",
                "executionLimitPrice": "20000",
                "fees": [],
                "hashes": [],
                **(op_extra or {}),
            }
            eng.journal.save(op)
            eff = {
                "requestId": f"rq-{op_id}",
                "wallet": WALLET,
                "projectId": "proj-1",
                "network": "testnet",
                "origin": METAMASK_WALLET_ORIGIN,
                "clientOrigin": "lumibot",
                "method": "eth_signTypedData_v4",
                "chainId": HYPERLIQUID_SIGNING_CHAIN,
                "action": action,
                "protocolPayload": action,
                "nonce": 100,
                "expiresAfter": future_exp,
                "typedData": td,
                "typedDataHash": td_hash,
                "ownerEpoch": eng.epoch,
                "state": "pending",
                "phase": "provider",
                **(eff_extra or {}),
            }
            eng.journal.save_effect(op, "order", eff)
            eng.provider.signature.return_value = job or SignatureJob(f"rq-{op_id}", WALLET, "SIGNED", sig_valid)
            return op

        cur_plan = {**plan, "ownerEpoch": eng.epoch, "action": action}

        # ownerEpoch != self.epoch (634)
        op_old_ep = _seed_signed_step("st-oldep", eff_extra={"ownerEpoch": "other-ep"})
        r, ok = eng._step(op_old_ep, cur_plan, "order", action)
        assert not ok and r["state"] == "rejected"

        # expired before verification (641)
        op_exp = _seed_signed_step("st-exp", eff_extra={"expiresAfter": 1})
        r, ok = eng._step(op_exp, cur_plan, "order", action)
        assert not ok and "EXECUTION_EXPIRED" in r["message"]

        # intent changed (650)
        op_chg = _seed_signed_step("st-chg", eff_extra={"typedDataHash": "0x" + "0" * 64})
        r, ok = eng._step(op_chg, cur_plan, "order", action)
        assert not ok and "INTENT_CHANGED" in r["message"]

        # job.signature is None (682) + legacy pre-anchor stop order (662-670)
        stop_req = _simple_intent(id="st-nosig", orderType="stop", limitPrice=None, stopPrice="21000")
        op_nosig = _seed_signed_step("st-nosig", req_dict=stop_req, job=SignatureJob("rq-st-nosig", WALLET, "SIGNED", None))
        r, ok = eng._step(op_nosig, cur_plan, "order", action)
        assert not ok and "INVALID_SIGNATURE" in r["message"]

        # Expired inside journal.submission (687)
        import lumibot.tools.metamask.engine as eng_mod

        exp_at = 50_000
        td_exp = action_typed_data(action, 100, "testnet", exp_at)
        op_exp_in = _seed_signed_step(
            "st-exp-in",
            eff_extra={"expiresAfter": exp_at, "typedData": td_exp, "typedDataHash": typed_data_hash(td_exp)},
            job=SignatureJob("rq-st-exp-in", WALLET, "SIGNED", _sign(td_exp)),
        )
        # First 3 time calls before submission pass (< 50_000 ms), then jump past 50_000 ms inside submission
        t_iter = iter([10.0, 10.0, 10.0, 10.0, 100.0, 100.0, 100.0])
        orig_t = eng_mod.time.time
        eng_mod.time.time = lambda: next(t_iter, 100.0)
        try:
            r, ok = eng._step(op_exp_in, cur_plan, "order", action)
            assert not ok and "EXECUTION_EXPIRED" in r["message"]
        finally:
            eng_mod.time.time = orig_t

    def test_step_venue_response_variants_simple_grouped_and_cancel(self, make_engine):
        eng = make_engine()
        _, b_rec = eng._authority()
        future_exp = int(time.time() * 1000) + 300_000

        def _run_step_with_venue_reply(op_id: str, step: str, action: dict, plan_extra: dict, venue_reply: dict, op_extra=None):
            td = action_typed_data(action, 101, "testnet", future_exp)
            req = PerpIntent.parse(op_extra.pop("_req") if op_extra and "_req" in op_extra else _simple_intent(id=op_id)).record()
            op = {
                "id": op_id,
                "agent": "agent",
                "request": req,
                "createdAt": 1,
                "updatedAt": 1,
                "state": "unknown",
                "reservedUsd": "50",
                "filledQuantity": "0",
                "executionLimitPrice": "20000",
                "reservationAnchor": "20000",
                "fees": [],
                "hashes": [],
                **(op_extra or {}),
            }
            eng.journal.save(op)
            eff = {
                "requestId": f"rq-{op_id}-{step}",
                "wallet": WALLET,
                "projectId": "proj-1",
                "network": "testnet",
                "origin": METAMASK_WALLET_ORIGIN,
                "clientOrigin": "lumibot",
                "method": "eth_signTypedData_v4",
                "chainId": HYPERLIQUID_SIGNING_CHAIN,
                "action": action,
                "protocolPayload": action,
                "nonce": 101,
                "expiresAfter": future_exp,
                "typedData": td,
                "typedDataHash": typed_data_hash(td),
                "ownerEpoch": eng.epoch,
                "state": "pending",
                "phase": "provider",
            }
            eng.journal.save_effect(op, step, eff)
            eng.provider.signature.return_value = SignatureJob(eff["requestId"], WALLET, "SIGNED", _sign(td))
            eng.venue.submit_action.return_value = venue_reply
            plan = {"binding": b_rec, "wallet": WALLET, "network": "testnet", "feeRate": "0.00045", "action": action, **plan_extra}
            return eng._step(op, plan, step, action)

        ord_act = {"type": "order", "orders": [{"a": 0, "b": True, "p": "20000", "s": "0.001", "r": False, "t": {"limit": {"tif": "Gtc"}}, "c": "0x" + "1" * 32}], "grouping": "na"}
        lev_act = {"type": "updateLeverage", "asset": 0, "isCross": True, "leverage": 1}
        can_act = {"type": "cancel", "cancels": [{"a": 0, "o": 1}, {"a": 0, "o": 2}]}

        # status=="err" with non-str response (719-720)
        r, ok = _run_step_with_venue_reply("vr-1", "order", ord_act, {}, {"status": "err", "response": 123})
        assert not ok and r["state"] == "rejected"

        # status != "ok" (722)
        r, ok = _run_step_with_venue_reply("vr-2", "order", ord_act, {}, {"status": "weird"})
        assert not ok and r["state"] == "unknown"

        # leverage non-default body (726)
        r, ok = _run_step_with_venue_reply("vr-3", "leverage", lev_act, {}, {"status": "ok", "response": {"type": "other"}})
        assert not ok

        # order non-order body (729)
        r, ok = _run_step_with_venue_reply("vr-4", "order", ord_act, {}, {"status": "ok", "response": {"type": "default"}})
        assert not ok

        # statuses wrong length (742)
        r, ok = _run_step_with_venue_reply("vr-5", "order", ord_act, {}, {"status": "ok", "response": {"type": "order", "data": {"statuses": []}}})
        assert not ok

        # single order status dict without resting/filled (757)
        r, ok = _run_step_with_venue_reply("vr-6", "order", ord_act, {}, {"status": "ok", "response": {"type": "order", "data": {"statuses": [{}]}}})
        assert not ok

        # reject() with empty reason raises INVALID_RESPONSE (708)
        with pytest.raises(MetaMaskError, match="INVALID_RESPONSE"):
            _run_step_with_venue_reply("vr-7", "order", ord_act, {}, {"status": "err", "response": ""})

        # Grouped order responses: missing legs (768), waitingForTrigger/waitingForFill/child error/bad dict/bad raw/entry error (785-816)
        grp_act = {
            "type": "order",
            "orders": [
                {"a": 0, "b": True, "p": "20000", "s": "0.001", "r": False, "t": {"limit": {"tif": "Gtc"}}, "c": "0x" + "1" * 32},
                {"a": 0, "b": False, "p": "22000", "s": "0.001", "r": True, "t": {"trigger": {"isMarket": False, "triggerPx": "22000", "tpsl": "tp"}}, "c": "0x" + "2" * 32},
                {"a": 0, "b": False, "p": "18000", "s": "0.001", "r": True, "t": {"trigger": {"isMarket": True, "triggerPx": "18000", "tpsl": "sl"}}, "c": "0x" + "3" * 32},
            ],
            "grouping": "normalTpsl",
        }
        legs = [{"role": "entry", "id": "grp-x"}, {"role": "child", "id": "br-tp"}, {"role": "child", "id": "br-sl"}]
        kids = [{"id": "br-tp", "state": "prepared"}, {"id": "br-sl", "state": "prepared"}]

        # Missing plan["legs"] (768)
        r, ok = _run_step_with_venue_reply(
            "vg-1", "order", grp_act, {}, {"status": "ok", "response": {"type": "order", "data": {"statuses": ["waitingForFill", "waitingForFill", "waitingForFill"]}}},
            op_extra={"_req": _bracket_intent(id="vg-1"), "childOperations": kids},
        )
        assert not ok

        # waitingForTrigger + child error + entry resting (788-799)
        r, ok = _run_step_with_venue_reply(
            "vg-2", "order", grp_act, {"legs": [{**legs[0], "id": "vg-2"}, legs[1], legs[2]]},
            {"status": "ok", "response": {"type": "order", "data": {"statuses": [{"resting": {"oid": 50}}, "waitingForTrigger", {"error": "bad trigger"}]}}},
            op_extra={"_req": _bracket_intent(id="vg-2"), "childOperations": kids},
        )
        assert ok and r["childOperations"][0]["state"] == "submitted" and r["childOperations"][1]["state"] == "rejected"

        # dict without resting/filled in grouped order (803)
        r, ok = _run_step_with_venue_reply(
            "vg-3", "order", grp_act, {"legs": [{**legs[0], "id": "vg-3"}, legs[1], legs[2]]},
            {"status": "ok", "response": {"type": "order", "data": {"statuses": [{} , "waitingForFill", "waitingForFill"]}}},
            op_extra={"_req": _bracket_intent(id="vg-3"), "childOperations": kids},
        )
        assert not ok

        # non-dict non-str raw_status (812)
        r, ok = _run_step_with_venue_reply(
            "vg-4", "order", grp_act, {"legs": [{**legs[0], "id": "vg-4"}, legs[1], legs[2]]},
            {"status": "ok", "response": {"type": "order", "data": {"statuses": [123, "waitingForFill", "waitingForFill"]}}},
            op_extra={"_req": _bracket_intent(id="vg-4"), "childOperations": kids},
        )
        assert not ok

        # entry error rejects grouped order (816) + waitingForFill on non-matching id (785->779) + child oid on missing child (808->779)
        r, ok = _run_step_with_venue_reply(
            "vg-5", "order", grp_act, {"legs": [{**legs[0], "id": "vg-5"}, {"role": "child", "id": "ghost-1"}, {"role": "child", "id": "ghost-2"}]},
            {"status": "ok", "response": {"type": "order", "data": {"statuses": [{"error": "insufficient margin"}, "waitingForFill", {"resting": {"oid": 55}}]}}},
            op_extra={"_req": _bracket_intent(id="vg-5"), "childOperations": kids},
        )
        assert not ok and r["state"] == "rejected"

        # Cancel responses: non-cancel body (832), all error (838-843), partial success (844-849), malformed statuses (850)
        r, ok = _run_step_with_venue_reply("vc-1", "cancel-1-1", can_act, {}, {"status": "ok", "response": {"type": "order"}})
        assert not ok
        r, ok = _run_step_with_venue_reply("vc-2", "cancel-1-1", can_act, {}, {"status": "ok", "response": {"type": "cancel", "data": {"statuses": [{"error": "not found"}, {"error": "not found"}]}}})
        assert not ok and r["cancelState"] == "rejected"
        r, ok = _run_step_with_venue_reply("vc-3", "cancel-1-1", can_act, {}, {"status": "ok", "response": {"type": "cancel", "data": {"statuses": ["success", {"error": "already gone"}]}}})
        assert ok
        r, ok = _run_step_with_venue_reply("vc-4", "cancel-1-1", can_act, {}, {"status": "ok", "response": {"type": "cancel", "data": {"statuses": ["bogus", "bogus"]}}})
        assert not ok

    def test_reconcile_leg_read_order_legacy_and_unreleased_plan_gaps(self, make_engine):
        eng = make_engine()
        binding, b_rec = eng._authority()

        base_op = {
            "id": "rl-1",
            "agent": "agent",
            "request": PerpIntent.parse(_simple_intent(id="rl-1")).record(),
            "createdAt": 1000,
            "updatedAt": 1000,
            "state": "open",
            "providerOrderId": "42",
            "reservedUsd": "25",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
        }
        eng.journal.save(base_op)

        # 1. status != "order" with parent_canceled_unfilled=True (897)
        eng.venue.order_status.return_value = {"status": "unknownOid"}
        res = eng._reconcile_leg(
            binding, base_op, {}, symbol="BTC", side="buy", orig_quantity=Decimal("0.001"), reduce_only=True,
            leg_kind="limit", leg_tif="gtc", cloid=None, provider_order_id=None, current_state="waiting_for_fill",
            current_filled=Decimal(0), fill_step="fills-c1", wire_index=1, observation={"openOrders": [], "fills": []},
            parent_canceled_unfilled=True,
        )
        assert res["state"] == "canceled" and res["venueStatus"] == "parentCanceled"

        # 2. remaining > orig_qty -> ORDER_SIZE_MISMATCH (998)
        eng.venue.order_status.return_value = {
            "status": "order",
            "order": {"status": "canceled", "order": {"oid": 42, "coin": "BTC", "side": "B", "origSz": "0.001", "sz": "0.005", "reduceOnly": False}},
        }
        with pytest.raises(MetaMaskError, match="ORDER_SIZE_MISMATCH"):
            eng._reconcile_leg(
                binding, base_op, {}, symbol="BTC", side="buy", orig_quantity=Decimal("0.001"), reduce_only=False,
                leg_kind="limit", leg_tif="gtc", cloid=None, provider_order_id="42", current_state="open",
                current_filled=Decimal(0), fill_step="fills", wire_index=0, observation={"openOrders": [], "fills": []},
            )

        # 3. Malformed cached fills (1010)
        eng.venue.order_status.return_value = {
            "status": "order",
            "order": {"status": "canceled", "order": {"oid": 42, "coin": "BTC", "side": "B", "origSz": "0.001", "sz": "0.001", "reduceOnly": False}},
        }
        eng.journal.save_effect(base_op, "fills", {"wallet": WALLET, "network": "testnet", "items": "not-a-list"})
        with pytest.raises(MetaMaskError, match="INVALID_STATE"):
            eng._reconcile_leg(
                binding, base_op, {}, symbol="BTC", side="buy", orig_quantity=Decimal("0.001"), reduce_only=False,
                leg_kind="limit", leg_tif="gtc", cloid=None, provider_order_id="42", current_state="open",
                current_filled=Decimal(0), fill_step="fills", wire_index=0, observation={"openOrders": [], "fills": []},
            )

        # 4. Fill identity mismatch (1023) & fill regression (1027)
        eng.journal.save_effect(base_op, "fills", {"wallet": WALLET, "network": "testnet", "items": [{"oid": 42, "tid": 1, "coin": "BTC", "side": "B", "sz": "0.0005", "px": "20000", "fee": "0.01", "feeToken": "USDC"}]})
        with pytest.raises(MetaMaskError, match="FILL_IDENTITY_MISMATCH"):
            eng._reconcile_leg(
                binding, base_op, {}, symbol="BTC", side="buy", orig_quantity=Decimal("0.001"), reduce_only=False,
                leg_kind="limit", leg_tif="gtc", cloid=None, provider_order_id="42", current_state="open",
                current_filled=Decimal(0), fill_step="fills", wire_index=0,
                observation={"openOrders": [], "fills": [{"oid": 42, "tid": 2, "coin": "ETH", "side": "B"}]},
            )
        with pytest.raises(MetaMaskError, match="FILL_REGRESSION"):
            eng._reconcile_leg(
                binding, base_op, {}, symbol="BTC", side="buy", orig_quantity=Decimal("0.001"), reduce_only=False,
                leg_kind="limit", leg_tif="gtc", cloid=None, provider_order_id="42", current_state="open",
                current_filled=Decimal(0), fill_step="fills", wire_index=0,
                observation={"openOrders": [], "fills": [{"oid": 42, "tid": 1, "coin": "BTC", "side": "B", "sz": "0.0004", "px": "20000", "fee": "0.01", "feeToken": "USDC"}]},
            )

        # 5. in_transit_trigger: quantity > orig_qty raises (1045); valid partial fill sets averagePrice (1055->1067)
        eng.venue.order_status.return_value = {
            "status": "order",
            "order": {"status": "triggered", "order": {"oid": 42, "coin": "BTC", "side": "B", "origSz": "0.001", "sz": "0.001", "reduceOnly": False}},
        }
        eng.journal.save_effect(base_op, "fills", {"wallet": WALLET, "network": "testnet", "items": []})
        with pytest.raises(MetaMaskError, match="FILL_HISTORY_INCOMPLETE"):
            eng._reconcile_leg(
                binding, base_op, {}, symbol="BTC", side="buy", orig_quantity=Decimal("0.001"), reduce_only=False,
                leg_kind="stop", leg_tif="gtc", cloid=None, provider_order_id="42", current_state="open",
                current_filled=Decimal(0), fill_step="fills", wire_index=0,
                observation={"openOrders": [], "fills": [{"oid": 42, "tid": 10, "coin": "BTC", "side": "B", "sz": "0.002", "px": "20000", "fee": "0.01", "feeToken": "USDC"}]},
            )
        tr_res = eng._reconcile_leg(
            binding, base_op, {}, symbol="BTC", side="buy", orig_quantity=Decimal("0.001"), reduce_only=False,
            leg_kind="stop", leg_tif="gtc", cloid=None, provider_order_id="42", current_state="open",
            current_filled=Decimal(0), fill_step="fills", wire_index=0,
            observation={"openOrders": [], "fills": [{"oid": 42, "tid": 11, "coin": "BTC", "side": "B", "sz": "0.0005", "px": "20000", "fee": "0.01", "feeToken": "USDC"}]},
        )
        assert tr_res["state"] == "partial_fill" and tr_res["averagePrice"] == "20000"

        # 6. TERMINAL_STATUS_CONFLICT (1094)
        eng.venue.order_status.return_value = {
            "status": "order",
            "order": {"status": "canceled", "order": {"oid": 42, "coin": "BTC", "side": "B", "origSz": "0.001", "sz": "0.001", "reduceOnly": False}},
        }
        with pytest.raises(MetaMaskError, match="TERMINAL_STATUS_CONFLICT"):
            eng._reconcile_leg(
                binding, base_op, {}, symbol="BTC", side="buy", orig_quantity=Decimal("0.001"), reduce_only=False,
                leg_kind="limit", leg_tif="gtc", cloid=None, provider_order_id="42", current_state="filled",
                current_filled=Decimal(0), fill_step="fills", wire_index=0, observation={"openOrders": [], "fills": []},
            )

        # 7. _read_order: mismatched observation wallet reset (1135), bracket skips filled/rejected children (1216-1220),
        # OCO skips filled/rejected children (1269-1273), OCO aggregate states: partial_fill (1318), all rejected (1322), unknown (1326), child error (1316)
        eng.venue.order_status.return_value = {
            "status": "order",
            "order": {"status": "canceled", "order": {"oid": 42, "coin": "BTC", "side": "B", "origSz": "0.001", "sz": "0.001", "reduceOnly": False}},
        }
        eng.journal.save_effect(base_op, "fills", {"wallet": WALLET, "network": "testnet", "items": []})
        eng.venue.fills.return_value = []
        r_simple = eng._read_order(base_op, {"clientOrderId": None}, observation={"wallet": WALLET_2, "openOrders": [], "fills": []})
        assert r_simple["state"] == "canceled"

        br_skip_op = {
            "id": "br-skip",
            "agent": "agent",
            "request": PerpIntent.parse(_bracket_intent(id="br-skip")).record(),
            "createdAt": 1000,
            "updatedAt": 1000,
            "state": "filled",
            "providerOrderId": "42",
            "reservedUsd": "25",
            "filledQuantity": "0.001",
            "fees": [],
            "hashes": [],
            "childOperations": [
                {"id": "br-tp", "state": "filled", "filledQuantity": "0.001"},
                {"id": "br-sl", "state": "rejected", "providerOrderId": None, "filledQuantity": "0"},
            ],
        }
        eng.journal.save(br_skip_op)
        r_br = eng._read_order(br_skip_op, {}, observation={"wallet": WALLET, "openOrders": [], "fills": []})
        assert r_br["childOperations"][0]["state"] == "filled" and r_br["childOperations"][1]["state"] == "rejected"

        # OCO states: all rejected (1272-1273, 1322), partial_fill (1318), child error (1303, 1316), other -> unknown (1326)
        oco_base = {
            "id": "oco-st",
            "agent": "agent",
            "request": PerpIntent.parse(_oco_intent(id="oco-st")).record(),
            "createdAt": 1000,
            "updatedAt": 1000,
            "state": "open",
            "reservedUsd": "25",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
            "childOperations": [
                {"id": "oco-tp", "state": "rejected", "providerOrderId": None, "filledQuantity": "0"},
                {"id": "oco-sl", "state": "rejected", "providerOrderId": None, "filledQuantity": "0"},
            ],
        }
        eng.journal.save(oco_base)
        assert eng._read_order(oco_base, {}, observation={"wallet": WALLET, "openOrders": [], "fills": []})["state"] == "rejected"

        oco_pf = {
            **oco_base,
            "id": "oco-pf",
            "request": PerpIntent.parse(_oco_intent(id="oco-pf")).record(),
            "childOperations": [
                {"id": "oco-tp", "state": "filled", "providerOrderId": "60", "filledQuantity": "0.001"},
                {"id": "oco-sl", "state": "open", "providerOrderId": "61", "filledQuantity": "0"},
            ],
        }
        eng.journal.save(oco_pf)
        # Child 1 skipped as filled (1269-1270), child 2 errors -> child_errors triggers unknown (1303, 1316)
        eng.venue.order_status.return_value = {"status": "unknownOid"}
        assert eng._read_order(oco_pf, {}, observation={"wallet": WALLET, "openOrders": [], "fills": []})["state"] == "unknown"

        # OCO partial_fill (1318)
        oco_pf2 = {
            **oco_base,
            "id": "oco-pf2",
            "request": PerpIntent.parse(_oco_intent(id="oco-pf2")).record(),
            "childOperations": [
                {"id": "oco-tp", "state": "open", "providerOrderId": "70", "filledQuantity": "0"},
                {"id": "oco-sl", "state": "rejected", "providerOrderId": None, "filledQuantity": "0"},
            ],
        }
        eng.journal.save(oco_pf2)
        eng.venue.order_status.return_value = {
            "status": "order",
            "order": {"status": "open", "order": {"oid": 70, "coin": "BTC", "side": "A", "origSz": "0.001", "sz": "0.0005", "reduceOnly": True}},
        }
        obs_pf = {
            "wallet": WALLET,
            "openOrders": [{"oid": 70, "coin": "BTC", "side": "A", "origSz": "0.001", "sz": "0.0005", "reduceOnly": True}],
            "fills": [{"oid": 70, "tid": 701, "coin": "BTC", "side": "A", "sz": "0.0005", "px": "22000", "fee": "0.01", "feeToken": "USDC"}],
        }
        assert eng._read_order(oco_pf2, {}, observation=obs_pf)["state"] == "partial_fill"

        # OCO fallback unknown state (1326) when child is waiting_for_fill / prepared
        oco_unk = {
            **oco_base,
            "id": "oco-unk",
            "request": PerpIntent.parse(_oco_intent(id="oco-unk")).record(),
            "childOperations": [
                {"id": "oco-tp", "state": "rejected", "providerOrderId": None, "filledQuantity": "0"},
                {"id": "oco-sl", "state": "prepared", "providerOrderId": "71", "filledQuantity": "0"},
            ],
        }
        eng.journal.save(oco_unk)
        orig_rec = eng._reconcile_leg
        eng._reconcile_leg = Mock(return_value={"state": "waiting_for_fill", "venueStatus": "waitingForFill", "providerOrderId": "71", "filledQuantity": "0", "fees": []})
        assert eng._read_order(oco_unk, {}, observation={"wallet": WALLET, "openOrders": [], "fills": []})["state"] == "unknown"
        eng._reconcile_leg = orig_rec

        # 8. _reconcile_legacy: signatureOnly terminal (1342-1346) & providerOrderId calls _reconcile_order (1352)
        leg_sig = {
            "id": "leg-sig",
            "agent": "agent",
            "request": PerpIntent.parse(_simple_intent(id="leg-sig")).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "awaiting_approval",
            "signatureOnly": True,
            "approvalId": "ap-1",
            "reservedUsd": "25",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
        }
        eng.journal.save(leg_sig)
        eng.provider.signature.return_value = SignatureJob("ap-1", WALLET, "DENIED")
        assert eng._reconcile_legacy(leg_sig)["state"] == "rejected"

        leg_oid = {
            "id": "leg-oid",
            "agent": "agent",
            "request": PerpIntent.parse(_simple_intent(id="leg-oid")).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "open",
            "providerOrderId": "88",
            "reservedUsd": "25",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
        }
        eng.journal.save(leg_oid)
        eng.venue.order_status.return_value = {
            "status": "order",
            "order": {"status": "canceled", "order": {"oid": 88, "coin": "BTC", "side": "B", "origSz": "0.001", "sz": "0.001", "reduceOnly": False}},
        }
        assert eng._reconcile_legacy(leg_oid, observation={"wallet": WALLET, "openOrders": [], "fills": []})["state"] == "canceled"

        # 9. _wire_matches_leg & _unreleased_native_plan failure branches (1380, 1407-1532)
        assert ExecutionEngine._wire_matches_leg(
            {"c": "x", "a": 0, "b": True, "r": False, "s": "1", "t": "not-dict"},
            market_index=0, cloid="x", side="buy", quantity=Decimal("1"), reduce_only=False, kind="limit", tif="gtc", tpsl=None, as_trigger=False
        ) is False

        simple_op = {
            "id": "unr-1",
            "agent": "agent",
            "request": PerpIntent.parse(_simple_intent(id="unr-1")).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "prepared",
            "executionLimitPrice": "20000",
            "reservedUsd": "25",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
        }
        cloid_s = eng._cloid(binding, "unr-1")
        good_wire = {"a": 0, "b": True, "p": "20000", "s": "0.001", "r": False, "t": {"limit": {"tif": "Gtc"}}, "c": cloid_s}
        base_plan = {
            "origin": "lumibot",
            "binding": b_rec,
            "wallet": WALLET,
            "network": "testnet",
            "projectId": "proj-1",
            "ownerEpoch": eng.epoch,
            "clientOrderId": cloid_s,
            "marketIndex": 0,
            "action": {"type": "order", "grouping": "na", "orders": [good_wire]},
        }
        assert eng._unreleased_native_plan(simple_op, base_plan, None) is True
        # empty orders (1407)
        assert eng._unreleased_native_plan(simple_op, {**base_plan, "action": {"type": "order", "grouping": "na", "orders": []}}, None) is False
        # wrong grouping (1432)
        assert eng._unreleased_native_plan(simple_op, {**base_plan, "action": {"type": "order", "grouping": "normalTpsl", "orders": [good_wire]}}, None) is False
        # wrong price (1435)
        assert eng._unreleased_native_plan(simple_op, {**base_plan, "action": {"type": "order", "grouping": "na", "orders": [{**good_wire, "p": "19999"}]}}, None) is False
        # bad wire (1438)
        assert eng._unreleased_native_plan(simple_op, {**base_plan, "action": {"type": "order", "grouping": "na", "orders": [{**good_wire, "t": "bad"}]}}, None) is False
        # effect with bad typedDataHash (1529)
        bad_eff = {
            "phase": "provider",
            "state": "pending",
            "clientOrigin": "lumibot",
            "origin": METAMASK_WALLET_ORIGIN,
            "ownerEpoch": eng.epoch,
            "wallet": WALLET,
            "network": "testnet",
            "action": base_plan["action"],
            "protocolPayload": base_plan["action"],
            "nonce": 100,
            "expiresAfter": 200,
            "typedData": {},
            "typedDataHash": "0x0",
        }
        assert eng._unreleased_native_plan(simple_op, base_plan, bad_eff) is False
        # exception path (1531-1532)
        assert eng._unreleased_native_plan({**simple_op, "executionLimitPrice": "bad"}, base_plan, None) is False

        # Grouped bracket & OCO unreleased plan checks (1453-1509)
        br_unr = {
            "id": "unr-br",
            "agent": "agent",
            "request": PerpIntent.parse(_bracket_intent(id="unr-br")).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "prepared",
            "executionLimitPrice": "20000",
            "reservedUsd": "25",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
            "childOperations": [
                {"id": "br-tp", "filledQuantity": "0", "fees": []},
                {"id": "br-sl", "filledQuantity": "0", "fees": []},
            ],
        }
        cl_br = eng._cloid(binding, "unr-br")
        cl_tp = eng._cloid(binding, "br-tp")
        cl_sl = eng._cloid(binding, "br-sl")
        w_ent = {"a": 0, "b": True, "p": "20000", "s": "0.001", "r": False, "t": {"limit": {"tif": "Gtc"}}, "c": cl_br}
        w_tp = {"a": 0, "b": False, "p": "22000", "s": "0.001", "r": True, "t": {"trigger": {"isMarket": False, "triggerPx": "22000", "tpsl": "tp"}}, "c": cl_tp}
        w_sl = {"a": 0, "b": False, "p": "18000", "s": "0.001", "r": True, "t": {"trigger": {"isMarket": True, "triggerPx": "18000", "tpsl": "sl"}}, "c": cl_sl}
        br_plan = {**base_plan, "clientOrderId": cl_br, "action": {"type": "order", "grouping": "normalTpsl", "orders": [w_ent, w_tp, w_sl]}}
        assert eng._unreleased_native_plan(br_unr, br_plan, None) is True
        # wrong grouping/len (1453)
        assert eng._unreleased_native_plan(br_unr, {**br_plan, "action": {"type": "order", "grouping": "na", "orders": [w_ent]}}, None) is False
        # bad childOperations len (1456)
        assert eng._unreleased_native_plan({**br_unr, "childOperations": []}, br_plan, None) is False
        # wrong entry p (1463)
        assert eng._unreleased_native_plan(br_unr, {**br_plan, "action": {"type": "order", "grouping": "normalTpsl", "orders": [{**w_ent, "p": "19999"}, w_tp, w_sl]}}, None) is False
        # wrong entry wire (1476)
        assert eng._unreleased_native_plan(br_unr, {**br_plan, "action": {"type": "order", "grouping": "normalTpsl", "orders": [{**w_ent, "t": "bad"}, w_tp, w_sl]}}, None) is False
        # child has providerOrderId (1496)
        assert eng._unreleased_native_plan({**br_unr, "childOperations": [{**br_unr["childOperations"][0], "providerOrderId": "9"}, br_unr["childOperations"][1]]}, br_plan, None) is False
        # child wire mismatch (1509)
        assert eng._unreleased_native_plan(br_unr, {**br_plan, "action": {"type": "order", "grouping": "normalTpsl", "orders": [w_ent, {**w_tp, "t": "bad"}, w_sl]}}, None) is False

        # OCO max_p mismatch (1481)
        oco_unr = {
            **br_unr,
            "id": "unr-oco",
            "request": PerpIntent.parse(_oco_intent(id="unr-oco")).record(),
            "executionLimitPrice": "25000",
            "childOperations": [{"id": "oco-tp", "filledQuantity": "0", "fees": []}, {"id": "oco-sl", "filledQuantity": "0", "fees": []}],
        }
        oco_plan = {
            **base_plan,
            "clientOrderId": eng._cloid(binding, "unr-oco"),
            "action": {"type": "order", "grouping": "positionTpsl", "orders": [{**w_tp, "c": eng._cloid(binding, "oco-tp")}, {**w_sl, "c": eng._cloid(binding, "oco-sl")}]},
        }
        assert eng._unreleased_native_plan(oco_unr, oco_plan, None) is False

    def test_cancel_orders_and_snapshot_ledger_gaps(self, make_engine):
        eng = make_engine()
        binding, b_rec = eng._authority()

        # 1. _run_cancel_action after restart (ownerEpoch != self.epoch) marks terminal provider cancel rejected (1567-1575)
        op_c = {
            "id": "can-rst",
            "agent": "agent",
            "request": PerpIntent.parse(_simple_intent(id="can-rst")).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "open",
            "providerOrderId": "91",
            "reservedUsd": "25",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
        }
        eng.journal.save(op_c)
        eng.journal.save_effect(
            op_c, "cancel-91-1",
            {"requestId": "rc-1", "phase": "provider", "state": "pending", "ownerEpoch": "old-ep", "origin": METAMASK_WALLET_ORIGIN},
        )
        eng.provider.signature.return_value = SignatureJob("rc-1", WALLET, "EXPIRED")
        eng.venue.order_status.return_value = {
            "status": "order",
            "order": {"status": "canceled", "order": {"oid": 91, "coin": "BTC", "side": "B", "origSz": "0.001", "sz": "0.001", "reduceOnly": False}},
        }
        res_c = eng._run_cancel_action(op_c, None, "cancel-91-", [{"a": 0, "o": 91}], target_still_live=True)
        assert res_c["state"] == "canceled"
        assert eng.journal.effect("agent", "can-rst", "cancel-91-1")["state"] == "rejected"

        # 2. cancel() terminal parent (1585), terminal child (1587), unreleased child with expired leverage (1628-1629)
        assert eng.cancel("can-rst")["state"] == "canceled"

        op_term_child = {
            "id": "tc-parent",
            "agent": "agent",
            "request": PerpIntent.parse(_bracket_intent(id="tc-parent", children=[
                {"id": "tc-tp", "side": "sell", "quantity": "0.001", "orderType": "limit", "tpsl": "tp", "limitPrice": "22000"},
                {"id": "tc-sl", "side": "sell", "quantity": "0.001", "orderType": "stop", "tpsl": "sl", "stopPrice": "18000"},
            ])).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "open",
            "providerOrderId": "92",
            "reservedUsd": "25",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
            "childOperations": [
                {"id": "tc-tp", "side": "sell", "quantity": "0.001", "orderType": "limit", "tpsl": "tp", "limitPrice": "22000", "state": "canceled", "filledQuantity": "0"},
                {"id": "tc-sl", "side": "sell", "quantity": "0.001", "orderType": "stop", "tpsl": "sl", "stopPrice": "18000", "state": "open", "filledQuantity": "0"},
            ],
        }
        eng.journal.save(op_term_child)
        assert eng.cancel("tc-tp")["state"] == "canceled"

        # Unreleased child with expired leverage_effect resolving terminal -> returns _child_view (1628-1629)
        cl_ul = eng._cloid(binding, "ul-br")
        w_ent = {"a": 0, "b": True, "p": "20000", "s": "0.001", "r": False, "t": {"limit": {"tif": "Gtc"}}, "c": cl_ul}
        w_tp = {"a": 0, "b": False, "p": "22000", "s": "0.001", "r": True, "t": {"trigger": {"isMarket": False, "triggerPx": "22000", "tpsl": "tp"}}, "c": eng._cloid(binding, "ul-tp")}
        ul_op = {
            "id": "ul-br",
            "agent": "agent",
            "request": PerpIntent.parse(_bracket_intent(id="ul-br", children=[
                {"id": "ul-tp", "side": "sell", "quantity": "0.001", "orderType": "limit", "tpsl": "tp", "limitPrice": "22000"},
            ])).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "unknown",
            "executionLimitPrice": "20000",
            "reservedUsd": "25",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
            "childOperations": [
                {"id": "ul-tp", "side": "sell", "quantity": "0.001", "orderType": "limit", "tpsl": "tp", "limitPrice": "22000", "state": "prepared", "filledQuantity": "0", "fees": []},
            ],
        }
        eng.journal.save(ul_op)
        eng.journal.save_effect(ul_op, "plan", {
            "origin": "lumibot", "binding": b_rec, "wallet": WALLET, "network": "testnet", "projectId": "proj-1",
            "ownerEpoch": eng.epoch, "clientOrderId": cl_ul, "marketIndex": 0,
            "action": {"type": "order", "grouping": "normalTpsl", "orders": [w_ent, w_tp]},
        })
        eng.journal.save_effect(ul_op, "leverage", {"phase": "venue", "state": "released", "expiresAfter": 1})
        eng.venue.leverage.return_value = {"type": "cross", "value": 1}
        assert eng.cancel("ul-tp")["state"] == "rejected"

        # 3. cancel() Case 1 (child): disappeared (1667), terminal after reconcile (1669), waiting_for_fill (1671), error code (1676), bad oid (1681)
        c_base = {
            "id": "c1-p",
            "agent": "agent",
            "request": PerpIntent.parse(_bracket_intent(id="c1-p", children=[
                {"id": "c1-k", "side": "sell", "quantity": "0.001", "orderType": "limit", "tpsl": "tp", "limitPrice": "22000"},
            ])).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "filled",
            "providerOrderId": "93",
            "reservedUsd": "25",
            "filledQuantity": "0.001",
            "fees": [],
            "hashes": [],
            "childOperations": [{"id": "c1-k", "side": "sell", "quantity": "0.001", "orderType": "limit", "tpsl": "tp", "limitPrice": "22000", "state": "open", "providerOrderId": "94", "filledQuantity": "0"}],
        }
        eng.journal.save(c_base)
        orig_rec_ord = eng._reconcile_order

        eng._reconcile_order = Mock(return_value={**c_base, "childOperations": []})
        with pytest.raises(MetaMaskError, match="NOT_FOUND"):
            eng.cancel("c1-k")

        eng._reconcile_order = Mock(return_value={**c_base, "childOperations": [{**c_base["childOperations"][0], "state": "filled"}]})
        assert eng.cancel("c1-k")["state"] == "filled"

        eng._reconcile_order = Mock(return_value={**c_base, "childOperations": [{**c_base["childOperations"][0], "state": "waiting_for_fill"}]})
        with pytest.raises(MetaMaskError, match="waiting for parent"):
            eng.cancel("c1-k")

        eng._reconcile_order = Mock(return_value={**c_base, "childOperations": [{**c_base["childOperations"][0], "state": "open", "reconciliationErrorCode": "ERR"}]})
        with pytest.raises(MetaMaskError, match="RECONCILIATION_REQUIRED"):
            eng.cancel("c1-k")

        eng._reconcile_order = Mock(return_value={**c_base, "childOperations": [{**c_base["childOperations"][0], "state": "open", "providerOrderId": "bad"}]})
        with pytest.raises(MetaMaskError, match="RECONCILIATION_REQUIRED"):
            eng.cancel("c1-k")

        # 4. cancel() Case 2 (OCO): terminal after reconcile (1697), error code (1699), no live children terminal vs non-terminal (1708-1710), bad child oid (1716)
        oco_c = {
            "id": "c2-oco",
            "agent": "agent",
            "request": PerpIntent.parse(_oco_intent(id="c2-oco", children=[
                {"id": "c2-tp", "side": "sell", "quantity": "0.001", "orderType": "limit", "tpsl": "tp", "limitPrice": "22000"},
                {"id": "c2-sl", "side": "sell", "quantity": "0.001", "orderType": "stop", "tpsl": "sl", "stopPrice": "18000"},
            ])).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "open",
            "reservedUsd": "25",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
            "childOperations": [
                {"id": "c2-tp", "state": "open", "providerOrderId": "95"},
                {"id": "c2-sl", "state": "open", "providerOrderId": "96"},
            ],
        }
        eng.journal.save(oco_c)

        eng._reconcile_order = Mock(return_value={**oco_c, "state": "canceled", "childOperations": [{"id": "c2-tp", "state": "canceled"}, {"id": "c2-sl", "state": "canceled"}]})
        assert eng.cancel("c2-oco")["state"] == "canceled"

        eng._reconcile_order = Mock(return_value={**oco_c, "reconciliationErrorCode": "ERR"})
        with pytest.raises(MetaMaskError, match="RECONCILIATION_REQUIRED"):
            eng.cancel("c2-oco")

        eng._reconcile_order = Mock(return_value={**oco_c, "state": "unknown", "childOperations": [{"id": "c2-tp", "state": "submitted"}, {"id": "c2-sl", "state": "submitted"}]})
        with pytest.raises(MetaMaskError, match="RECONCILIATION_REQUIRED"):
            eng.cancel("c2-oco")

        eng._reconcile_order = Mock(return_value={**oco_c, "state": "canceled", "childOperations": [{"id": "c2-tp", "state": "submitted"}]})
        assert eng.cancel("c2-oco")["state"] == "canceled"

        eng._reconcile_order = Mock(return_value={**oco_c, "childOperations": [{"id": "c2-tp", "state": "open", "providerOrderId": "bad"}]})
        with pytest.raises(MetaMaskError, match="RECONCILIATION_REQUIRED"):
            eng.cancel("c2-oco")

        # 5. cancel() Case 3: parent bad providerOrderId (1731)
        p_c3 = {
            "id": "c3-p",
            "agent": "agent",
            "request": PerpIntent.parse(_simple_intent(id="c3-p")).record(),
            "createdAt": 1,
            "updatedAt": 1,
            "state": "open",
            "providerOrderId": "97",
            "reservedUsd": "25",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
        }
        eng.journal.save(p_c3)
        eng._reconcile_order = Mock(return_value={**p_c3, "providerOrderId": "bad"})
        with pytest.raises(MetaMaskError, match="RECONCILIATION_REQUIRED"):
            eng.cancel("c3-p")
        eng._reconcile_order = orig_rec_ord

        # 6. _ledger_matches_snapshot failure branches (1776, 1787, 1793, 1799-1801)
        eng.journal.save_effect(p_c3, "fills", {"items": "not-list"})
        assert eng._ledger_matches_snapshot("c3-p", p_c3, "fills", []) is False

        eng.journal.save_effect(p_c3, "fills", {"items": [{"tid": 1, "sz": "0.001", "fee": "0.01", "feeToken": ""}]})
        assert eng._ledger_matches_snapshot("c3-p", {**p_c3, "filledQuantity": "0.001"}, "fills", []) is False

        eng.journal.save_effect(p_c3, "fills", {"items": [{"tid": 1, "sz": "0.001", "fee": "0.01", "feeToken": "USDC"}]})
        assert eng._ledger_matches_snapshot("c3-p", {**p_c3, "filledQuantity": "0.001", "averagePrice": None}, "fills", []) is False
        assert eng._ledger_matches_snapshot("c3-p", {**p_c3, "filledQuantity": "0.001", "averagePrice": "20000", "fees": [{"asset": "USDC", "amount": "99"}]}, "fills", []) is False

        eng.journal.save_effect(p_c3, "fills", {"items": [{"tid": 1, "sz": "not-num", "fee": "0.01", "feeToken": "USDC"}]})
        assert eng._ledger_matches_snapshot("c3-p", {**p_c3, "filledQuantity": "0.001"}, "fills", []) is False

        # 7. order() when _execution lock is held (1816->1818)
        skipped: list[str] = []
        with eng._execution:
            assert eng.order("c3-p", _skipped_out=skipped)["id"] == "c3-p"
            assert skipped == ["c3-p"]
            assert eng.order("tc-tp")["id"] == "tc-tp"

        # 8. _group_ledgers_match_snapshot (1867) & _is_fully_exited_group (1880, 1882, 1887, 1899-1900)
        assert eng._group_ledgers_match_snapshot({"id": "x"}) is False
        assert ExecutionEngine._is_fully_exited_group({"id": "x"}) is False
        assert ExecutionEngine._is_fully_exited_group({"id": "x", "state": "open", "childOperations": [{"state": "filled"}]}) is False
        assert ExecutionEngine._is_fully_exited_group({"id": "x", "state": "filled", "childOperations": [{"state": "open"}]}) is False
        assert ExecutionEngine._is_fully_exited_group({"id": "x", "state": "filled", "filledQuantity": "bad", "childOperations": [{"state": "filled"}]}) is False

        # 9. orders(): skips filled simple order (1922), clamps start > poll_end (1960),
        # closed-order fast-path misses when current changed or child ledger doesn't match (1978->2014, 1991->2014)
        eng_o = make_engine()
        future_ts = int(time.time() * 1000) + 1_000_000
        op_filled_simple = {
            "id": "os-filled",
            "agent": "agent",
            "request": PerpIntent.parse(_simple_intent(id="os-filled")).record(),
            "createdAt": 1000,
            "updatedAt": 1000,
            "state": "filled",
            "providerOrderId": "200",
            "reservedUsd": "25",
            "filledQuantity": "0.001",
            "fees": [],
            "hashes": [],
        }
        op_closed_future = {
            "id": "os-fut",
            "agent": "agent",
            "request": PerpIntent.parse(_simple_intent(id="os-fut")).record(),
            "createdAt": future_ts,
            "updatedAt": future_ts,
            "state": "canceled",
            "providerOrderId": "201",
            "reservedUsd": "25",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
        }
        op_closed_group = {
            "id": "os-grp",
            "agent": "agent",
            "request": PerpIntent.parse(_bracket_intent(id="os-grp", children=[
                {"id": "os-tp", "side": "sell", "quantity": "0.001", "orderType": "limit", "tpsl": "tp", "limitPrice": "22000"},
            ])).record(),
            "createdAt": future_ts,
            "updatedAt": future_ts,
            "state": "canceled",
            "providerOrderId": "202",
            "reservedUsd": "25",
            "filledQuantity": "0",
            "fees": [],
            "hashes": [],
            "childOperations": [{"id": "os-tp", "state": "canceled", "providerOrderId": "203", "filledQuantity": "0"}],
        }
        for row in (op_filled_simple, op_closed_future, op_closed_group):
            eng_o.journal.save(row)
        # Seed mismatched fill ledger on os-grp so all_clean becomes False (1991->2014)
        eng_o.journal.save_effect(op_closed_group, "fills", {"items": "bad"})
        # Make _operation return non-terminal for os-fut once to hit 1978->2014
        orig_op_fn = eng_o._operation

        def fake_op(op_id):
            row = orig_op_fn(op_id)
            if op_id == "os-fut":
                return {**row, "state": "open"}
            return row

        eng_o._operation = fake_op
        eng_o.order = Mock(side_effect=lambda oid, **kw: orig_op_fn(oid))
        eng_o.venue.fills.return_value = []
        out = eng_o.orders()
        assert len(out) == 3
