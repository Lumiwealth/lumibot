"""Comprehensive offline unit tests for lumibot.entities order/asset/position/chains/misc modules.

Covers:
- lumibot/entities/order.py
- lumibot/entities/asset.py
- lumibot/entities/position.py
- lumibot/entities/chains.py
- lumibot/entities/cash_event.py
- lumibot/entities/quote.py
- lumibot/entities/contract.py
- lumibot/entities/smart_limit.py
- lumibot/entities/cash_event_sync.py
- lumibot/entities/trading_fee.py
- lumibot/entities/trading_slippage.py
- lumibot/entities/_status_clock.py
"""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from types import SimpleNamespace
import uuid
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
import pytest

from lumibot.entities import _status_clock
from lumibot.entities.asset import Asset, AssetsMapping, parse_symbol as asset_parse_symbol
from lumibot.entities.cash_event import CashEvent
from lumibot.entities.cash_event_sync import CashEventSync
from lumibot.entities.chains import (
    Chains,
    OptionsDataFormatError,
    _LazyStrikeMap,
    _copy_strike_map,
    _normalise_expiry,
    _normalise_expiry_key,
    _parse_expiry_text,
    normalize_option_chains,
)
from lumibot.entities.contract import ContractSpec, _decimal
from lumibot.entities.order import Order, _LazyEvent
from lumibot.entities.position import Position
from lumibot.entities.quote import Quote, _source_timestamp
from lumibot.entities.smart_limit import SmartLimitConfig, SmartLimitPreset
from lumibot.entities.trading_fee import TradingFee
from lumibot.entities.trading_slippage import TradingSlippage


# ===========================================================================
# 1. _status_clock, TradingSlippage, TradingFee, SmartLimitConfig
# ===========================================================================


class TestSmallEntities:
    def test_status_clock(self):
        orig = _status_clock.ENABLED
        try:
            assert isinstance(_status_clock.ENABLED, bool)
            _status_clock.ENABLED = True
            assert _status_clock.ENABLED is True
        finally:
            _status_clock.ENABLED = orig

    def test_trading_slippage(self):
        s0 = TradingSlippage()
        assert s0.amount == Decimal("0")
        assert s0.to_dict() == {"amount": 0.0}

        s1 = TradingSlippage(0.05)
        assert s1.to_dict() == {"amount": pytest.approx(0.05)}
        assert TradingSlippage.from_dict(None) is None
        s2 = TradingSlippage.from_dict({"amount": 0.12})
        assert float(s2.amount) == pytest.approx(0.12)
        s3 = TradingSlippage.from_dict({})
        assert float(s3.amount) == 0.0

    def test_trading_fee(self):
        f0 = TradingFee()
        assert f0.flat_fee == Decimal("0.0")
        assert f0.percent_fee == Decimal("0.0")
        assert f0.per_contract_fee == Decimal("0.0")
        assert f0.maker is True
        assert f0.taker is True

        f1 = TradingFee(flat_fee=1.5, percent_fee=0.001, per_contract_fee=0.65, maker=False, taker=True)
        assert f1.flat_fee == Decimal("1.5")
        assert f1.percent_fee == Decimal("0.001")
        assert f1.per_contract_fee == Decimal("0.65")
        assert f1.maker is False
        assert f1.taker is True

    def test_smart_limit_config(self):
        cfg = SmartLimitConfig()
        assert cfg.preset == SmartLimitPreset.NORMAL
        assert cfg.get_step_count() == 4
        assert cfg.get_step_seconds() == 10
        assert cfg.get_final_hold_seconds() == 120
        assert cfg.get_slippage_amount() == 0.0

        cfg_fast = SmartLimitConfig(
            preset="fast",
            final_price_pct=0.8,
            slippage=0.03,
            step_seconds=7,
            final_hold_seconds=45,
        )
        assert cfg_fast.preset is SmartLimitPreset.FAST
        assert isinstance(cfg_fast.slippage, TradingSlippage)
        assert cfg_fast.get_step_count() == 3
        assert cfg_fast.get_step_seconds() == 7
        assert cfg_fast.get_final_hold_seconds() == 45
        assert cfg_fast.get_slippage_amount() == pytest.approx(0.03)

        d = cfg_fast.to_dict()
        assert d["preset"] == "fast"
        assert d["slippage"] == {"amount": pytest.approx(0.03)}
        rt = SmartLimitConfig.from_dict(d)
        assert rt.preset is SmartLimitPreset.FAST
        assert rt.get_slippage_amount() == pytest.approx(0.03)

        assert SmartLimitConfig.from_dict(None) is None
        cfg_pat = SmartLimitConfig.from_dict({"preset": "patient"})
        assert cfg_pat.get_step_count() == 5
        assert cfg_pat.get_step_seconds() == 20
        assert cfg_pat.slippage is None

        # Enum preset + TradingSlippage passthrough
        slp = TradingSlippage(0.04)
        cfg_enum = SmartLimitConfig(preset=SmartLimitPreset.PATIENT, slippage=slp)
        assert cfg_enum.preset is SmartLimitPreset.PATIENT
        assert cfg_enum.slippage is slp


# ===========================================================================
# 2. ContractSpec
# ===========================================================================


class TestContractSpec:
    def test_decimal_helper_and_validations(self):
        assert _decimal("1.25") == Decimal("1.25")
        with pytest.raises(ValueError, match="finite"):
            _decimal("NaN")
        with pytest.raises(ValueError, match="finite"):
            _decimal("Infinity")

        with pytest.raises(ValueError, match="base currency"):
            ContractSpec("", "USD", "USD")
        with pytest.raises(ValueError, match="quote currency"):
            ContractSpec("BTC", "  ", "USD")
        with pytest.raises(ValueError, match="settle currency"):
            ContractSpec("BTC", "USD", None)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="positive"):
            ContractSpec("BTC", "USD", "USD", contract_size=Decimal("0"))
        with pytest.raises(ValueError, match="quantity_unit"):
            ContractSpec("BTC", "USD", "USD", quantity_unit="shares")

    def test_linear_inverse_base_economics_and_serialization(self):
        # Linear contracts
        lin = ContractSpec("btc", "usdt", "usdt", contract_size=Decimal("0.01"), inverse=False, quantity_unit="contracts")
        assert lin.base == "BTC"
        assert lin.pnl_currency == "USDT"
        exp = lin.exposure(10, 50000)
        assert exp["base"] == Decimal("0.10")
        assert exp["quote"] == Decimal("5000.00")
        assert lin.quantity_for_notional(5000, 50000) == Decimal("10")
        assert lin.pnl(10, 50000, 51000) == Decimal("100.00")

        # Invalid price <= 0
        with pytest.raises(ValueError, match="positive"):
            lin.exposure(1, 0)

        # Linear base unit
        lin_base = ContractSpec("ETH", "USDT", "USDT", contract_size=Decimal("1"), inverse=False, quantity_unit="base")
        exp_b = lin_base.exposure(2, 3000)
        assert exp_b["base"] == Decimal("2")
        assert exp_b["quote"] == Decimal("6000")
        assert lin_base.quantity_for_notional(6000, 3000) == Decimal("2")
        assert lin_base.pnl(2, 3000, 3100) == Decimal("200")

        # Inverse contracts
        inv = ContractSpec("BTC", "USD", "BTC", contract_size=Decimal("100"), inverse=True, quantity_unit="contracts")
        assert inv.pnl_currency == "BTC"
        exp_inv = inv.exposure(10, 50000)
        assert exp_inv["quote"] == Decimal("1000")
        assert exp_inv["base"] == Decimal("1000") / Decimal("50000")
        assert inv.quantity_for_notional(1000, 50000) == Decimal("10")
        pnl_inv = inv.pnl(10, 50000, 100000)
        assert pnl_inv == Decimal("1000") * (Decimal("1") / Decimal("50000") - Decimal("1") / Decimal("100000"))

        # Inverse with quantity_unit="base"
        inv_base = ContractSpec("BTC", "USD", "BTC", contract_size=Decimal("100"), inverse=True, quantity_unit="base")
        assert inv_base.pnl(1, 50000, 100000) == Decimal("0.5")

        # Serialization & from_ccxt_market
        d = lin.to_dict()
        assert d["contract_size"] == "0.01"
        assert ContractSpec.from_dict(d) == lin

        ccxt_spec = ContractSpec.from_ccxt_market(
            {"base": "SOL", "quote": "USDT", "settle": "USDT", "contractSize": 1, "inverse": False}
        )
        assert ccxt_spec.base == "SOL" and ccxt_spec.inverse is False


# ===========================================================================
# 3. Quote
# ===========================================================================


class TestQuote:
    def test_source_timestamp_helper(self):
        now = dt.datetime(2025, 1, 6, 15, 0, tzinfo=dt.timezone.utc)
        assert _source_timestamp(now) == pd.Timestamp(now)
        assert _source_timestamp("2025-01-06T15:00:00Z") == pd.Timestamp("2025-01-06T15:00:00Z")
        assert _source_timestamp(np.datetime64("2025-01-06T15:00:00")) == pd.Timestamp("2025-01-06T15:00:00")
        assert _source_timestamp(1736173800) is None
        assert _source_timestamp(12.34) is None
        assert _source_timestamp(None) is None
        assert _source_timestamp("NaT") is None
        assert _source_timestamp(np.datetime64("NaT")) is None
        assert _source_timestamp("not-a-timestamp") is None

    def test_quote_entity_all_paths(self):
        a = Asset("AAPL")
        q1 = Quote(a, price=150.0, bid=149.9, ask=150.1, volume=1000, raw_data={"exchange": "NASDAQ"}, extra_tag="hi")
        assert q1.mid_price == pytest.approx(150.0)
        assert q1["price"] == 150.0
        assert q1["exchange"] == "NASDAQ"
        assert q1["extra_tag"] == "hi"
        with pytest.raises(KeyError):
            _ = q1["does_not_exist"]
        assert "Quote(" in str(q1)
        assert repr(q1) == str(q1)

        # Explicit mid_price
        q2 = Quote(a, price=150.0, mid_price=150.25)
        assert q2.mid_price == 150.25

        # No bid/ask -> falls back to price; then dynamically computes if bid/ask set later
        q3 = Quote(a, price=150.0)
        assert q3.mid_price == 150.0
        q3.bid = 149.0
        q3.ask = 151.0
        assert q3.mid_price == 150.0


# ===========================================================================
# 4. CashEvent & CashEventSync
# ===========================================================================


class TestCashEventAndSync:
    def test_cash_event_valid_and_coercions(self):
        ts = dt.datetime(2025, 1, 6, 15, 0, tzinfo=dt.timezone.utc)
        ev = CashEvent(
            broker_name="  Alpaca ",
            event_type="DEPOSIT",
            amount="$1,250.50",
            occurred_at="2025-01-06T15:00:00Z",
            broker_event_id="ev-123",
            raw_type="CSD",
            raw_subtype="ACH",
            currency="usd",
            description=" ACH deposit ",
            is_external_cash_flow=True,
        )
        assert ev.broker_name == "alpaca"
        assert ev.event_type == "deposit"
        assert ev.amount == pytest.approx(1250.5)
        assert ev.direction == "in"
        assert ev.currency == "USD"
        assert ev.event_id == "alpaca:ev-123"
        d = ev.to_dict()
        assert d["broker_event_id"] == "ev-123"
        assert d["currency"] == "USD"
        assert d["is_external_cash_flow"] is True

        # Negative amount -> out, zero -> neutral, optional fields omitted from to_dict
        ev_out = CashEvent(
            broker_name="schwab",
            event_type="withdrawal",
            amount=Decimal("-50.25"),
            occurred_at=dt.date(2025, 1, 6),
            currency=None,
        )
        assert ev_out.direction == "out"
        assert ev_out.event_id.startswith("schwab:synthetic:")
        d_out = ev_out.to_dict()
        assert "currency" not in d_out
        assert "broker_event_id" not in d_out

        ev_zero = CashEvent(
            broker_name="ibkr",
            event_type="adjustment",
            amount=None,
            occurred_at=dt.datetime(2025, 1, 6, 10, 0),  # naive -> UTC
        )
        assert ev_zero.amount == 0.0
        assert ev_zero.direction == "neutral"

        # Amount coercion edge cases
        assert CashEvent.coerce_amount("  ") == 0.0
        with pytest.raises(ValueError, match="numeric"):
            CashEvent.coerce_amount("not-num")
        with pytest.raises(ValueError, match="finite"):
            CashEvent.coerce_amount(float("nan"))

        # Datetime coercion formats & errors
        assert CashEvent.coerce_datetime("2025-01-06") == dt.datetime(2025, 1, 6, 0, 0, tzinfo=dt.timezone.utc)
        assert CashEvent.coerce_datetime("2025/01/06") == dt.datetime(2025, 1, 6, 0, 0, tzinfo=dt.timezone.utc)
        assert CashEvent.coerce_datetime("01/06/2025") == dt.datetime(2025, 1, 6, 0, 0, tzinfo=dt.timezone.utc)
        assert CashEvent.coerce_datetime("2025-01-06 12:30:00") == dt.datetime(
            2025, 1, 6, 12, 30, tzinfo=dt.timezone.utc
        )
        assert CashEvent.coerce_datetime(ts) == ts
        with pytest.raises(ValueError, match="required"):
            CashEvent.coerce_datetime(None)
        with pytest.raises(ValueError, match="cannot be empty"):
            CashEvent.coerce_datetime("   ")
        with pytest.raises(ValueError):
            CashEvent.coerce_datetime("not-a-date")
        with pytest.raises(ValueError, match="Unsupported"):
            CashEvent.coerce_datetime(12345)

        # Validation errors
        with pytest.raises(ValueError, match="broker_name"):
            CashEvent(broker_name="", event_type="deposit", amount=10, occurred_at=ts)
        with pytest.raises(ValueError, match="event_type"):
            CashEvent(broker_name="alpaca", event_type="bogus", amount=10, occurred_at=ts)
        with pytest.raises(ValueError, match="direction"):
            CashEvent(broker_name="alpaca", event_type="deposit", amount=10, occurred_at=ts, direction="sideways")

        # build_event_id with extra_components and blank broker_name
        eid = CashEvent.build_event_id(
            broker_name="",
            occurred_at=ts,
            amount=10,
            extra_components=["leg1", None],
        )
        assert eid.startswith("unknown:synthetic:")

    def test_cash_event_sync_validation_and_to_dict(self):
        t0 = dt.datetime(2025, 1, 1, tzinfo=dt.timezone.utc)
        t1 = dt.datetime(2025, 1, 5, tzinfo=dt.timezone.utc)
        t2 = dt.datetime(2025, 1, 10, tzinfo=dt.timezone.utc)
        t_fetch = dt.datetime(2025, 1, 11, tzinfo=dt.timezone.utc)

        ev1 = CashEvent(broker_name="alpaca", event_type="deposit", amount=100, occurred_at=t1, broker_event_id="1")
        ev2 = CashEvent(
            broker_name="alpaca",
            event_type="dividend",
            amount=5,
            occurred_at=t1 + dt.timedelta(days=1),
            broker_event_id="2",
        )
        sync = CashEventSync(
            events=(ev1, ev2),
            broker_name="Alpaca",
            account_id="ACCT-12345",
            mode="paper",
            start=t0,
            end=t2,
            fetched_at=t_fetch,
            state="complete",
        )
        out = sync.to_dict(producer_kind="managed_bot", batch_index=0, batch_size=1)
        assert out["schema_version"] == 1
        assert out["account_ref"] == {"broker": "alpaca", "account_id": "ACCT-12345", "mode": "paper"}
        assert len(out["covered_intervals"]) == 1
        assert out["pagination_exhausted"] is True
        assert out["completed_at"] is not None
        assert out["batch"] == {"index": 0, "count": 2, "total_event_count": 2}

        # Incomplete state (unavailable)
        sync_unavail = CashEventSync(
            events=(),
            broker_name="alpaca",
            account_id="ACCT-12345",
            mode="live",
            start=t0,
            end=t2,
            fetched_at=t_fetch,
            state="unavailable",
            reason_code="rate_limited",
        )
        out_u = sync_unavail.to_dict(producer_kind="account_snapshot", batch_index=0, batch_size=10)
        assert out_u["covered_intervals"] == []
        assert out_u["completed_at"] is None
        assert out_u["pagination_exhausted"] is False

        # to_dict errors
        with pytest.raises(ValueError, match="producer kind"):
            sync.to_dict(producer_kind="bad", batch_index=0, batch_size=1)
        with pytest.raises(ValueError, match="batch size"):
            sync.to_dict(producer_kind="managed_bot", batch_index=0, batch_size=0)
        with pytest.raises(ValueError, match="batch size"):
            sync.to_dict(producer_kind="managed_bot", batch_index=0, batch_size=True)
        with pytest.raises(ValueError, match="outside its bound"):
            sync.to_dict(producer_kind="managed_bot", batch_index=5, batch_size=1)
        with pytest.raises(ValueError, match="outside its bound"):
            sync.to_dict(producer_kind="managed_bot", batch_index=True, batch_size=1)

        # __post_init__ validation errors
        base_kw = dict(
            events=(),
            broker_name="alpaca",
            account_id="ACCT-1",
            mode="paper",
            start=t0,
            end=t2,
            fetched_at=t_fetch,
            state="complete",
        )
        with pytest.raises(ValueError, match="explicit timezones"):
            CashEventSync(**{**base_kw, "start": dt.datetime(2025, 1, 1)})
        with pytest.raises(ValueError, match="increasing observed window"):
            CashEventSync(**{**base_kw, "start": t2, "end": t0})
        with pytest.raises(ValueError, match="Invalid cash history state"):
            CashEventSync(**{**base_kw, "state": "bogus"})
        with pytest.raises(ValueError, match="requires a reason"):
            CashEventSync(**{**base_kw, "state": "partial", "reason_code": None})
        with pytest.raises(ValueError, match="account mode"):
            CashEventSync(**{**base_kw, "mode": "sim"})
        with pytest.raises(ValueError, match="account identity"):
            CashEventSync(**{**base_kw, "account_id": "   "})
        with pytest.raises(ValueError, match="unmasked"):
            CashEventSync(**{**base_kw, "account_id": "****1234"})
        with pytest.raises(ValueError, match="unmasked"):
            CashEventSync(**{**base_kw, "account_id": "ACCT…1234"})
        with pytest.raises(ValueError, match="bounded tuple"):
            CashEventSync(**{**base_kw, "events": [ev1]})  # type: ignore[arg-type]
        ev_oob = CashEvent(broker_name="alpaca", event_type="deposit", amount=1, occurred_at=t2, broker_event_id="oob")
        with pytest.raises(ValueError, match="out-of-window"):
            CashEventSync(**{**base_kw, "events": (ev_oob,)})
        with pytest.raises(ValueError, match="invalid or out-of-window"):
            CashEventSync(**{**base_kw, "events": ("not-an-event",)})  # type: ignore[arg-type]
        ev_other = CashEvent(broker_name="schwab", event_type="deposit", amount=1, occurred_at=t1, broker_event_id="x")
        with pytest.raises(ValueError, match="identities conflict"):
            CashEventSync(**{**base_kw, "events": (ev_other,)})
        with pytest.raises(ValueError, match="identities conflict"):
            CashEventSync(**{**base_kw, "events": (ev1, ev1)})


# ===========================================================================
# 5. Chains
# ===========================================================================


class TestChains:
    def test_expiry_normalizers_and_copy_strike_map(self):
        assert _parse_expiry_text("2025-06-20") == dt.date(2025, 6, 20)
        assert _parse_expiry_text("20250620") == dt.date(2025, 6, 20)
        with pytest.raises(OptionsDataFormatError, match="Empty"):
            _parse_expiry_text("   ")
        with pytest.raises(OptionsDataFormatError, match="Unsupported"):
            _parse_expiry_text("2025-06")
        with pytest.raises(OptionsDataFormatError, match="Could not parse"):
            _parse_expiry_text("2025-02-30")

        assert _normalise_expiry(dt.datetime(2025, 6, 20, 16, 0)) == dt.date(2025, 6, 20)
        assert _normalise_expiry(dt.date(2025, 6, 20)) == dt.date(2025, 6, 20)
        assert _normalise_expiry_key("20250620") == "2025-06-20"
        with pytest.raises(OptionsDataFormatError, match="Unsupported option expiry type"):
            _normalise_expiry(20250620)

        assert _copy_strike_map("not-a-dict") == {}
        copied = _copy_strike_map(
            {
                "20250620": [150, 140.0],
                "2025-06-20": [150.0, 160],
                "2025-07-18": None,
                "2025-08-15": 200,
            }
        )
        assert copied["2025-06-20"] == [140.0, 150.0, 160.0]
        assert copied["2025-07-18"] == []
        assert copied["2025-08-15"] == [200.0]

    def test_chains_accessors_weekend_fallback_and_lazy_strikes(self):
        # 2025-06-20 is Friday, 2025-06-21 is Saturday, 2025-06-22 is Sunday
        raw = {
            "Multiplier": 100,
            "Exchange": "SMART",
            "UnderlyingSymbol": "AAPL",
            "Chains": {
                "CALL": {
                    "2025-06-21": [150.0, 155.0],  # Saturday OCC expiry
                    "2025-07-18": [160.0],  # Friday expiry
                },
                "PUT": {
                    "2025-07-18": [150.0],
                },
            },
        }
        chains = normalize_option_chains(raw)
        assert bool(chains) is True
        assert "exchange=SMART" in repr(chains)
        assert chains.expirations("call") == ["2025-06-21", "2025-07-18"]
        assert chains.expirations_as_dates("CALL") == [dt.date(2025, 6, 21), dt.date(2025, 7, 18)]
        assert chains.get_option_chain_by_date(dt.date(2025, 7, 18), "PUT") == [150.0]

        # Exact match + Friday->Saturday + Saturday->Friday + Sunday->Friday/Saturday + invalid + miss
        assert chains.strikes("2025-06-21", "CALL") == [150.0, 155.0]
        assert chains.strikes(dt.date(2025, 6, 20), "CALL") == [150.0, 155.0]  # Fri -> Sat
        assert chains.strikes(dt.date(2025, 7, 19), "CALL") == [160.0]  # Sat -> Fri
        assert chains.strikes(dt.date(2025, 6, 22), "CALL") == [150.0, 155.0]  # Sun -> Sat
        assert chains.strikes(dt.date(2025, 7, 20), "CALL") == [160.0]  # Sun -> Fri
        assert chains.strikes("BAD-DATE", "CALL") == []
        assert chains.strikes("2025-06-18", "CALL") == []  # Wednesday miss

        # Re-normalizing a Chains object & non-dict input & non-dict Chains section
        assert normalize_option_chains(chains).to_dict()["Exchange"] == "SMART"
        empty_chains = normalize_option_chains(None)
        assert bool(empty_chains) is False
        assert normalize_option_chains({"Chains": "not-a-dict"}).calls() == {}

        # Lazy strike loading
        lazy_chains = Chains({"Chains": {"CALL": {"2025-08-15": []}, "PUT": {"2025-08-15": []}}})
        calls_count = []

        def loader(exp: str):
            calls_count.append(exp)
            if exp == "2025-08-15":
                return [200, 190, None]
            if exp == "2025-09-19":
                return ["not-float"]  # triggers fallback list(strikes)
            if exp == "2025-10-17":
                raise RuntimeError("network fail")
            return []

        lazy_chains.enable_lazy_strikes(loader)
        # Idempotent second call
        lazy_chains.enable_lazy_strikes(loader)
        assert isinstance(lazy_chains.calls(), _LazyStrikeMap)

        # __getitem__ loads once; subsequent get() on already-loaded key skips loader
        assert lazy_chains.calls()["2025-08-15"] == [190.0, 200.0]
        assert lazy_chains.calls().get("2025-08-15") == [190.0, 200.0]
        assert lazy_chains.puts()["2025-08-15"] == [190.0, 200.0]
        assert calls_count == ["2025-08-15"]

        # get() loads on missing key, non-float strikes fallback, error in loader, bad key
        assert lazy_chains.calls().get("2025-09-19") == ["not-float"]
        assert lazy_chains.calls().get("2025-10-17", "DEFAULT") == "DEFAULT"
        assert lazy_chains.calls()["2025-10-17"] == []
        assert lazy_chains.calls()["INVALID-KEY"] == []
        # Already loaded as empty -> calling _ensure_strikes_loaded again hits early return
        lazy_chains._ensure_strikes_loaded("2025-08-15")
        # Loader raises on a bad non-date key -> get() returns fallback default
        err_chains = Chains({"Chains": {"CALL": {}, "PUT": {}}})
        err_chains.enable_lazy_strikes(lambda exp: (_ for _ in ()).throw(RuntimeError("fail")))
        assert err_chains.calls().get("INVALID-ERR", "FALLBACK") == "FALLBACK"

        # Non-dict CALL/PUT sections & non-dict Chains section early return & loader=None
        partial_chains = Chains({"Chains": {"CALL": None, "PUT": None}})
        partial_chains.enable_lazy_strikes(lambda exp: [100.0])
        partial_chains._ensure_strikes_loaded("2025-08-15")
        no_section = Chains({"Chains": None})
        no_section.enable_lazy_strikes(loader)
        no_section._strike_loader = None
        no_section._ensure_strikes_loaded("2025-08-15")


# ===========================================================================
# 6. Position
# ===========================================================================


class TestPosition:
    def test_position_init_validations_and_properties(self):
        stock = Asset("AAPL")
        crypto = Asset("BTC", "crypto")
        o1 = Order("strat", stock, 10, "buy")

        with pytest.raises(ValueError, match="must be a list"):
            Position("strat", stock, 10, orders=o1)
        with pytest.raises(ValueError, match="list of Order"):
            Position("strat", stock, 10, orders=["not-an-order"])

        pos = Position(
            "strat",
            stock,
            10.0,
            orders=[o1],
            hold=2,
            available=8,
            avg_fill_price=150.0,
            position_side=Position.PositionSide.LONG,
            position_id="pos-1",
        )
        assert "strat Position" in repr(pos)
        assert pos.quantity == 10.0
        assert pos.hold == 0
        assert pos.available == 0
        assert pos.position_side == "long"
        del pos.hold
        del pos.available

        # Tiny stock quantity clamps to 0.0; crypto preserves dust
        pos.quantity = 0.0000001
        assert pos.quantity == 0.0

        cpos = Position("strat", crypto, Decimal("0.0000001"), hold="0.00000005", available="0.00000005")
        assert cpos.quantity == pytest.approx(1e-7)
        assert cpos.hold == Decimal("0.00000005")
        assert cpos.available == Decimal("0.00000005")
        cpos.hold = None
        assert cpos.hold is None
        del cpos.hold
        del cpos.available
        assert cpos.available == Decimal("0")

    def test_position_selling_order_add_order_and_serialization(self):
        stock = Asset("AAPL")
        opt = Asset("AAPL", "option", expiration=dt.date(2025, 6, 20), strike=150, right="CALL")
        cfut = Asset("BTC", "crypto_future")

        # get_selling_order for stock, option, crypto_future (long & short)
        p_long = Position("s", stock, 10)
        assert p_long.get_selling_order().side == Order.OrderSide.SELL
        p_short = Position("s", stock, -10)
        assert p_short.get_selling_order().side == Order.OrderSide.BUY

        p_opt_long = Position("s", opt, 2)
        assert p_opt_long.get_selling_order().side == Order.OrderSide.SELL_TO_CLOSE
        p_opt_short = Position("s", opt, -2)
        assert p_opt_short.get_selling_order().side == Order.OrderSide.BUY_TO_CLOSE

        p_cfut = Position("s", cfut, 1)
        assert p_cfut.get_selling_order() is None

        # add_order: buy, sell, unknown side, duplicate order
        buy_o = Order("s", stock, 5, "buy")
        sell_o = Order("s", stock, 3, "sell")
        unk_o = Order("s", stock, 2, "unknown")
        p_long.add_order(buy_o, 5.0)
        assert p_long.quantity == 15.0
        p_long.add_order(buy_o, Decimal("1"))  # already in orders -> not duplicated
        assert len(p_long.orders) == 1
        p_long.add_order(sell_o, 3)
        assert p_long.quantity == 13.0
        p_long.add_order(unk_o, 2)
        assert p_long.quantity == 15.0

        # to_minimal_dict (valid, bad market_value/pnl, position_side/id, missing to_minimal_dict)
        p_long.market_value = 2250.123
        p_long.pnl = 100.456
        p_long.position_side = "long"
        p_long.position_id = "pid-1"
        md = p_long.to_minimal_dict()
        assert md["val"] == 2250.12
        assert md["pnl"] == 100.46
        assert md["position_side"] == "long"
        assert md["position_id"] == "pid-1"

        p_long.market_value = "not-a-float"
        p_long.pnl = "not-a-float"
        md_bad = p_long.to_minimal_dict()
        assert md_bad["val"] == 0.0 and md_bad["pnl"] == 0.0

        # Bare position without optional dynamic attributes, orders, side, or id (covers False branches)
        p_bare = Position("s", stock, 0)
        md_bare = p_bare.to_minimal_dict()
        assert md_bare == {"asset": stock.to_minimal_dict(), "qty": 0, "val": 0.0, "pnl": 0.0}
        d_bare = p_bare.to_dict()
        assert d_bare["orders"] == []
        assert "current_price" not in d_bare
        assert "position_side" not in d_bare
        assert "position_id" not in d_bare

        # to_dict with all optional dynamic attrs & from_dict round-trip
        p_full = Position("s", opt, 5, orders=[buy_o], avg_fill_price=3.25, position_side="long", position_id="p9")
        p_full.current_price = 4.0
        p_full.market_value = 2000.0
        p_full.pnl = 375.0
        p_full.pnl_percent = 0.23
        p_full.asset_type = "option"
        p_full.exchange = "SMART"
        p_full.currency = "USD"
        p_full.multiplier = 100
        p_full.expiration = dt.date(2025, 6, 20)
        p_full.strike = 150.0
        p_full.option_type = "CALL"
        p_full.underlying_symbol = "AAPL"
        d = p_full.to_dict()
        assert d["current_price"] == 4.0
        assert d["expiration"] == "2025-06-20"
        assert d["underlying_symbol"] == "AAPL"
        assert len(d["orders"]) == 1
        assert not any(k.startswith("_") for k in d)

        restored = Position.from_dict(d)
        assert restored.strategy == "s"
        assert restored.asset == opt
        assert restored.quantity == 5.0
        assert restored.position_side == "long"
        assert restored.position_id == "p9"


# ===========================================================================
# 7. Asset & AssetsMapping
# ===========================================================================


class TestAsset:
    def test_asset_init_types_multiplier_onchain_contract_spec_and_dates(self):
        # Basic types & alias
        s = Asset("aapl", asset_type="us_equity")
        assert s.symbol == "AAPL"
        assert s.asset_type == Asset.AssetType.STOCK
        assert s.multiplier == 1
        assert s.leverage == 1
        assert s.is_valid() is True

        # Invalid asset_type / right
        with pytest.raises(ValueError, match="asset_type"):
            Asset("AAPL", asset_type="invalid_type")
        with pytest.raises(ValueError, match="right"):
            Asset("AAPL", asset_type="option", right="INVALID")

        # Multiplier validation (int, float, invalid strings/zero/neg/inf/nan/underflow-to-0)
        assert Asset("ES", "future", multiplier=50.0).multiplier == 50
        assert Asset("ES", "future", multiplier=12.5).multiplier == 12.5
        for bad_mult in (0, -5, "bad", float("nan"), float("inf"), Decimal("1e-400")):
            with pytest.raises(ValueError, match="multiplier"):
                Asset("AAPL", multiplier=bad_mult)

        # Onchain identity valid (EVM address & native) and error cases
        addr = "0xAbCdEf0123456789aBcDeF0123456789AbCdEf01"
        evm = Asset("USDC", "crypto", chain_id=1, token_address=addr, decimals=6)
        assert evm.token_address == addr.lower()
        assert evm.to_minimal_dict()["chain_id"] == 1
        native_eth = Asset("ETH", "crypto", chain_id=1, token_address="native", decimals=18)
        assert native_eth.token_address == "native"

        with pytest.raises(ValueError, match="only for crypto"):
            Asset("AAPL", "stock", chain_id=1, token_address="native", decimals=18)
        with pytest.raises(ValueError, match="chain_id"):
            Asset("ETH", "crypto", chain_id=0, token_address="native", decimals=18)
        with pytest.raises(ValueError, match="chain_id"):
            Asset("ETH", "crypto", chain_id=True, token_address="native", decimals=18)
        with pytest.raises(ValueError, match="token_address"):
            Asset("ETH", "crypto", chain_id=1, token_address="0x123", decimals=18)
        with pytest.raises(ValueError, match="decimals"):
            Asset("ETH", "crypto", chain_id=1, token_address="native", decimals=37)
        with pytest.raises(ValueError, match="decimals"):
            Asset("ETH", "crypto", chain_id=1, token_address="native", decimals=True)

        # Leverage & contract_spec (ContractSpec, dict, bad type, base unit vs contracts unit)
        spec = ContractSpec("BTC", "USDT", "USDT", contract_size=Decimal("0.01"))
        cf = Asset("BTC", "crypto_future", leverage=5, contract_spec=spec)
        assert cf.leverage == 5
        assert cf.multiplier == pytest.approx(0.01)
        cf_dict = Asset("BTC", "crypto_future", contract_spec=spec.to_dict(), multiplier=10)
        assert cf_dict.multiplier == 10
        with pytest.raises(TypeError, match="contract_spec"):
            Asset("BTC", "crypto_future", contract_spec="bad")

        # Expiration parsing: datetime, YYYY-MM-DD, YYYYMMDD, MM/DD/YYYY, unparseable
        assert Asset("AAPL", "option", expiration=dt.datetime(2025, 6, 20, 12, 0), strike=150, right="call").expiration == dt.date(2025, 6, 20)
        assert Asset("AAPL", "option", expiration="2025-06-20", strike=150, right="CALL").expiration == dt.date(2025, 6, 20)
        assert Asset("AAPL", "option", expiration="20250620", strike=150, right="PUT").expiration == dt.date(2025, 6, 20)
        assert Asset("AAPL", "option", expiration="06/20/2025", strike=150, right="PUT").expiration == dt.date(2025, 6, 20)
        assert Asset("AAPL", "future", expiration="DEC25").expiration == "DEC25"

        # Symbol copied from underlying_asset when symbol is None
        fut_underlier = Asset("ES", "future", auto_expiry=Asset.AutoExpiry.FRONT_MONTH)
        fop = Asset(
            symbol=None,
            asset_type="option",
            expiration=dt.date(2025, 6, 20),
            strike=5000,
            right="CALL",
            underlying_asset=fut_underlier,
        )
        assert fop.symbol == "ES"
        assert "ES (" in repr(fop)
        assert str(fop) == repr(fop)
        assert "underlying_asset" in fop.to_minimal_dict()

        # Outcome prediction contract
        pred = Asset("PRES-2028", "prediction_contract", outcome="  Yes ")
        assert pred.outcome == "yes"
        assert repr(pred) == "PRES-2028 (yes)"
        assert str(pred) == "PRES-2028 (yes)"
        assert pred.to_minimal_dict()["outcome"] == "yes"

    def test_asset_repr_eq_hash_valid_serialization_and_symbol2asset(self):
        fut_exp = Asset("ES", "future", expiration=dt.date(2025, 6, 20), multiplier=50)
        fut_auto = Asset("ES", "future", auto_expiry=Asset.AutoExpiry.FRONT_MONTH)
        fut_auto2 = Asset("ES", "future", auto_expiry=Asset.AutoExpiry.NEXT_QUARTER)
        fut_plain = Asset("ES", "future")
        opt = Asset("AAPL", "option", expiration=dt.date(2025, 6, 20), strike=150, right="CALL")
        stock = Asset("AAPL")

        assert repr(fut_exp) == str(fut_exp) == "ES 2025-06-20"
        assert repr(fut_auto) == str(fut_auto) == "ES (front_month)"
        assert repr(fut_plain) == str(fut_plain) == "ES"
        assert repr(opt) == str(opt) == "AAPL 2025-06-20 150 CALL"
        assert repr(stock) == str(stock) == "AAPL"
        assert fut_exp.to_minimal_dict()["mult"] == 50
        assert fut_auto.to_minimal_dict()["auto_expiry"] == "front_month"

        # Equality & hashing edge cases
        assert stock == stock
        assert (stock == None) is False  # noqa: E711
        assert (stock == "AAPL") is False
        assert stock != Asset("MSFT")
        assert fut_auto != fut_auto2
        assert fut_auto == Asset("ES", "future", auto_expiry=Asset.AutoExpiry.FRONT_MONTH)

        # Force hash collision to test deep equality branches
        other = Asset("MSFT")
        other._cached_hash = stock._cached_hash
        assert stock != other
        other2 = Asset("AAPL", "forex")
        other2._cached_hash = stock._cached_hash
        assert stock != other2

        # Onchain equality
        evm1 = Asset("USDC", "crypto", chain_id=1, token_address="0x" + "1" * 40, decimals=6)
        evm2 = Asset("USDC.e", "crypto", chain_id=1, token_address="0x" + "1" * 40, decimals=6)
        assert evm1 == evm2 and hash(evm1) == hash(evm2)
        evm3 = Asset("USDC", "crypto", chain_id=137, token_address="0x" + "1" * 40, decimals=6)
        evm3._cached_hash = evm1._cached_hash
        assert evm1 != evm3

        # is_valid edge cases
        assert Asset(None).is_valid() is False
        assert Asset("AAPL", asset_type=None).is_valid() is False
        assert Asset("AAPL", "option", expiration=None, strike=150, right="CALL").is_valid() is False
        assert Asset("AAPL", "option", expiration=dt.date(2025, 6, 20), strike=None, right="CALL").is_valid() is False
        assert Asset("AAPL", "option", expiration=dt.date(2025, 6, 20), strike=150, right=None).is_valid() is False
        assert opt.is_valid() is True

        # to_dict / from_dict round-trips (including underlying, onchain, outcome, contract_spec, minimal dict)
        for a in (
            opt,
            evm1,
            Asset("PRES", "prediction_contract", outcome="no"),
            Asset("BTC", "crypto_future", contract_spec=ContractSpec("BTC", "USDT", "USDT")),
            Asset("ES", "option", expiration=dt.date(2025, 6, 20), strike=5000, right="PUT", underlying_asset=fut_exp),
        ):
            d = a.to_dict()
            assert Asset.from_dict(d) == a
        assert Asset.from_dict(opt.to_minimal_dict()) == opt

        # symbol2asset & wrapper parse_symbol
        assert asset_parse_symbol("AAPL")["type"] == "stock"
        with pytest.raises(ValueError, match="empty symbol"):
            Asset.symbol2asset("")
        assert Asset.symbol2asset("AAPL") == Asset("AAPL", "stock")
        with patch("lumibot.tools.parse_symbol") as mock_ps:
            mock_ps.return_value = {
                "type": "option",
                "stock_symbol": "AAPL",
                "expiration_date": dt.date(2025, 6, 20),
                "strike_price": 150.0,
                "option_type": "CALL",
            }
            assert Asset.symbol2asset("AAPL250620C00150000") == opt
            mock_ps.return_value = {"type": "future", "expiration_date": dt.date(2025, 6, 20)}
            assert Asset.symbol2asset("ESM25").asset_type == Asset.AssetType.FUTURE
            mock_ps.return_value = {"type": "forex"}
            assert Asset.symbol2asset("EURUSD").asset_type == Asset.AssetType.FOREX
            mock_ps.return_value = {"type": "crypto"}
            assert Asset.symbol2asset("BTC").asset_type == Asset.AssetType.CRYPTO
            mock_ps.return_value = {"type": "unknown"}
            assert Asset.symbol2asset("???").symbol is None

    def test_asset_auto_expiry_continuous_futures_and_mapping(self):
        fut = Asset("ES", "future")
        # _calculate_auto_expiry branches
        assert isinstance(fut._calculate_auto_expiry(True), dt.date)
        assert isinstance(fut._calculate_auto_expiry(Asset.AutoExpiry.NEXT_QUARTER), dt.date)
        assert isinstance(fut._calculate_auto_expiry("fallback_unknown"), dt.date)

        # _get_front_month_expiry: before 3rd Fri, after 3rd Fri in Mar, after 3rd Fri in Dec (wrap year)
        assert fut._get_front_month_expiry(dt.date(2025, 1, 10)) == dt.date(2025, 3, 21)
        assert fut._get_front_month_expiry(dt.date(2025, 3, 25)) == dt.date(2025, 6, 20)
        assert fut._get_front_month_expiry(dt.date(2025, 12, 22)) == dt.date(2026, 3, 20)

        # Continuous futures resolution
        cont = Asset("MES", Asset.AssetType.CONT_FUTURE)
        ref = dt.datetime(2025, 5, 10)
        variants = cont.resolve_continuous_futures_contract_variants(ref)
        assert set(variants.keys()) >= {1, 2, 4, "base", "target_year", "target_month"}
        assert cont.resolve_continuous_futures_contract(ref, year_digits=1) == variants[1]
        assert cont.resolve_continuous_futures_contract(ref, year_digits=2) == variants[2]
        assert cont.resolve_continuous_futures_contract(ref, year_digits=4) == variants[4]
        assert cont._generate_current_futures_contract(ref) == variants[2]
        # Default reference_date=None
        assert isinstance(cont.resolve_continuous_futures_contract(), str)

        with pytest.raises(ValueError, match="Unsupported year_digits"):
            cont.resolve_continuous_futures_contract(ref, year_digits=3)
        with pytest.raises(ValueError, match="CONT_FUTURE"):
            fut.resolve_continuous_futures_contract_variants(ref)
        with pytest.raises(ValueError, match="CONT_FUTURE"):
            fut.get_potential_futures_contracts(ref)

        # Potential contracts: mid-month roll in Mar (>=15, non-wrap) and Dec (>=15, wraps year) and regular month
        pots_mar = cont.get_potential_futures_contracts(dt.datetime(2025, 3, 20))
        assert len(pots_mar) > 5
        pots_dec = cont.get_potential_futures_contracts(dt.datetime(2025, 12, 20))
        assert len(pots_dec) > 5
        pots_oct = cont.get_potential_futures_contracts(dt.datetime(2025, 10, 5))
        assert len(pots_oct) > 5
        # Non-CONT_FUTURE calling _generate_potential_contracts catches ValueError from primary resolution
        assert len(fut._generate_potential_contracts(dt.datetime(2025, 10, 5))) > 5

        # _warn_on_outdated_contract (> 6 months old triggers warning)
        cont._warn_on_outdated_contract(dt.datetime(2026, 1, 1), 2025, 3, "MESH25")

        # AssetsMapping
        a1 = Asset("AAPL")
        a2 = Asset("MSFT")
        am = AssetsMapping({a1: 100})
        assert a1 in am
        assert "AAPL" in am
        assert "MSFT" not in am
        assert am["AAPL"] == 100
        with pytest.raises(KeyError):
            _ = am["NOPE"]
        with pytest.raises(KeyError):
            _ = am[a2]
        am["GOOG"] = 200
        am[a2] = 300
        assert am[Asset("GOOG")] == 200
        assert am[a2] == 300


# ===========================================================================
# 8. Order & _LazyEvent
# ===========================================================================


class TestOrder:
    def test_lazy_event(self):
        ev = _LazyEvent()
        assert ev.is_set() is False
        assert ev.wait(timeout=0.001) is False  # allocates underlying threading.Event
        ev.set()
        assert ev.is_set() is True
        assert ev.wait(timeout=0.001) is True
        ev.clear()
        assert ev.is_set() is False
        # Fast-path wait when set before Event allocation
        ev2 = _LazyEvent()
        ev2.set()
        assert ev2.wait() is True

    def test_order_init_validations_deprecated_and_crypto(self):
        aapl = Asset("AAPL")
        btc = Asset("BTC", "crypto")
        usdt = Asset("USDT", "crypto")

        # asset == quote early return
        bad = Order("s", aapl, 10, "buy", quote=aapl)
        assert not hasattr(bad, "identifier")

        # String asset & negative quantity coerced to positive
        o_str = Order("s", "AAPL", -10, "buy", order_type="market")
        assert o_str.asset == aapl
        assert o_str.quantity == 10
        assert o_str.order_type is Order.OrderType.MARKET

        # Crypto tuple (base, quote)
        o_crypto = Order("s", (btc, usdt), 0.5, "buy")
        assert o_crypto.asset == btc
        assert o_crypto.quote == usdt
        assert "BTC" in o_crypto.pair and "USDT" in o_crypto.pair

        # Invalid side / order_class / order_type
        with pytest.raises(ValueError, match="Invalid side"):
            Order("s", aapl, 10, "bogus")
        with pytest.raises(ValueError, match="Invalid order_class"):
            Order("s", aapl, 10, "buy", order_class="bogus")
        with pytest.raises(ValueError, match="Invalid order_type"):
            Order("s", aapl, 10, "buy", order_type="bogus")

        # Deprecated params (valid & conflicting)
        o_dep = Order("s", aapl, 10, "buy", type="limit", limit_price=100.0)
        assert o_dep.order_type is Order.OrderType.LIMIT
        with pytest.raises(ValueError, match="cannot set both"):
            Order("s", aapl, 10, "buy", type="limit", order_type="market")

        o_dep_br = Order(
            "s",
            aapl,
            10,
            "buy",
            order_class="bracket",
            take_profit_price=120.0,
            stop_loss_price=90.0,
            stop_loss_limit_price=89.0,
        )
        assert len(o_dep_br.child_orders) == 2

        # Multiple SL modifiers / secondary modifiers raise ValueError
        with pytest.raises(ValueError, match="only specify one"):
            Order("s", aapl, 10, "sell", stop_price=95, stop_limit_price=94, trail_price=2.0)
        with pytest.raises(ValueError, match="only specify one"):
            Order(
                "s",
                aapl,
                10,
                "buy",
                order_class="bracket",
                secondary_stop_price=90,
                secondary_stop_limit_price=89,
                secondary_trail_percent=0.05,
            )

        # Deprecated order_class passed via order_type (str and enum)
        o_cls_str = Order("s", aapl, 10, "buy", order_type="oto", secondary_limit_price=120.0)
        assert o_cls_str.order_class is Order.OrderClass.OTO
        assert len(o_cls_str.child_orders) == 1
        o_cls_enum = Order("s", aapl, 10, "buy", order_type=Order.OrderClass.OTO, secondary_limit_price=120.0)
        assert o_cls_enum.order_class is Order.OrderClass.OTO

        # Smart limit auto-config & auto-type inference
        o_sl1 = Order("s", aapl, 10, "buy", order_type="smart_limit")
        assert isinstance(o_sl1.smart_limit, SmartLimitConfig)
        o_sl2 = Order("s", aapl, 10, "buy", smart_limit=SmartLimitConfig(preset="fast"))
        assert o_sl2.order_type is Order.OrderType.SMART_LIMIT

        # Price-based order type inference + stop_limit syncing both directions + ambiguous simple
        assert Order("s", aapl, 10, "buy").order_type is Order.OrderType.MARKET
        assert Order("s", aapl, 10, "buy", limit_price=100).order_type is Order.OrderType.LIMIT
        assert Order("s", aapl, 10, "sell", stop_price=95).order_type is Order.OrderType.STOP
        o_stplim = Order("s", aapl, 10, "sell", stop_price=95, stop_limit_price=94)
        assert o_stplim.order_type is Order.OrderType.STOP_LIMIT
        assert o_stplim.limit_price == 94.0
        o_stplim2 = Order("s", aapl, 10, "sell", order_type="stop_limit", stop_price=95, limit_price=94)
        assert o_stplim2.stop_limit_price == 94.0
        assert Order("s", aapl, 10, "sell", trail_price=2.0).order_type is Order.OrderType.TRAIL
        assert Order("s", aapl, 10, "sell", trail_percent=0.02).order_type is Order.OrderType.TRAIL
        with pytest.raises(ValueError, match="Order type could not be determined"):
            Order("s", aapl, 10, "buy", limit_price=100, stop_price=95)

    def test_order_classes_oco_bracket_oto_multileg(self):
        aapl = Asset("AAPL")
        perp = Asset("BTC", "crypto_future")

        # OCO auto-children
        oco = Order("s", aapl, 10, "sell", order_class="oco", limit_price=120, stop_price=90)
        assert oco.is_advanced_order() is True
        assert oco.is_parent() is True
        assert len(oco.child_orders) == 2
        assert oco.child_orders[0].dependent_order is oco.child_orders[1]
        assert oco.child_orders[1].dependent_order is oco.child_orders[0]

        # OCO explicit 2 children, invalid child (with parent_identifier attr to bypass setter), wrong count
        c1 = Order("s", aapl, 10, "sell", limit_price=120)
        c2 = Order("s", aapl, 10, "sell", stop_price=90)
        oco_exp = Order("s", aapl, 10, "sell", order_class="oco", child_orders=[c1, c2])
        assert len(oco_exp.child_orders) == 2
        with pytest.raises(ValueError, match="type Order"):
            Order("s", aapl, 10, "sell", order_class="oco", child_orders=[c1, SimpleNamespace()])
        with pytest.raises(ValueError, match="Order class is OCO"):
            Order("s", aapl, 10, "sell", order_class="oco")

        # BRACKET: buy -> sell_to_close, sell -> buy_to_close, perpetual -> reduce_only=True, trailing leg, errors
        br = Order(
            "s",
            perp,
            1,
            "buy",
            order_class="bracket",
            secondary_limit_price=55000,
            secondary_trail_percent=0.02,
            position_side="long",
            position_id="p1",
        )
        assert len(br.child_orders) == 2
        assert br.child_orders[0].side is Order.OrderSide.SELL_TO_CLOSE
        assert br.child_orders[0].reduce_only is True
        assert br.child_orders[1].order_type is Order.OrderType.TRAIL

        br_short = Order("s", aapl, 10, "sell", order_class="bracket", secondary_stop_price=110)
        assert len(br_short.child_orders) == 1
        assert br_short.child_orders[0].side is Order.OrderSide.BUY_TO_CLOSE

        with pytest.raises(ValueError, match="Order class is BRACKET"):
            Order("s", aapl, 10, "buy", order_class="bracket")

        # OTO: limit only, stop/trail only, explicit 1 child, errors
        oto_lim = Order("s", aapl, 10, "buy", order_class="oto", secondary_limit_price=120)
        assert len(oto_lim.child_orders) == 1
        oto_stp = Order("s", aapl, 10, "sell", order_class="oto", secondary_trail_price=2.0)
        assert len(oto_stp.child_orders) == 1
        assert oto_stp.child_orders[0].side is Order.OrderSide.BUY_TO_CLOSE
        oto_exp = Order("s", aapl, 10, "buy", order_class="oto", child_orders=[c1])
        assert len(oto_exp.child_orders) == 1

        with pytest.raises(ValueError, match="both secondary limit and stop"):
            Order("s", aapl, 10, "buy", order_class="oto", secondary_limit_price=120, secondary_stop_price=90)
        with pytest.raises(ValueError, match="no child order"):
            Order("s", aapl, 10, "buy", order_class="oto")
        with pytest.raises(ValueError, match="must be of type Order"):
            Order("s", aapl, 10, "buy", order_class="oto", child_orders=[SimpleNamespace()])
        with pytest.raises(ValueError, match="exactly one child"):
            Order("s", aapl, 10, "buy", order_class="oto", child_orders=[c1, c2])

        # MULTILEG: is_parent even without child_orders; quantity setter does not overwrite children
        leg1 = Order("s", aapl, 1, "buy")
        leg2 = Order("s", aapl, 2, "sell")
        ml = Order("s", aapl, 1, "buy", order_class="multileg", child_orders=[leg1])
        ml.add_child_order(leg2)
        assert ml.is_parent() is True
        ml.quantity = 5
        assert leg1.quantity == 1 and leg2.quantity == 2

        # Non-multileg quantity & identifier propagation to children
        oco.quantity = 25.5
        assert oco.child_orders[0].quantity == Decimal("25.5")
        oco.set_identifier("parent-id-99")
        assert oco.child_orders[0].parent_identifier == "parent-id-99"

    def test_order_predicates_trailing_stop_and_status(self):
        aapl = Asset("AAPL")

        # Buy/sell/stop predicates
        for side in ("buy", "buy_to_open", "buy_to_cover", "buy_to_close"):
            o = Order("s", aapl, 1, side)
            assert o.is_buy_order() is True and o.is_sell_order() is False
        for side in ("sell", "sell_short", "sell_to_open", "sell_to_close"):
            o = Order("s", aapl, 1, side)
            assert o.is_sell_order() is True and o.is_buy_order() is False
        o_none = Order("s", aapl, 1, None)
        assert o_none.is_buy_order() is False and o_none.is_sell_order() is False
        assert Order("s", aapl, 1, "sell", stop_price=95).is_stop_order() is True
        assert Order("s", aapl, 1, "buy").is_stop_order() is False

        # Trailing stop: non-trail no-op, trail_percent (buy & sell), trail_price (buy, sell, invalid side)
        o_mkt = Order("s", aapl, 1, "buy")
        o_mkt.update_trail_stop_price(100.0)
        assert o_mkt.get_current_trail_stop_price() is None

        t_buy_pct = Order("s", aapl, 1, "buy", trail_percent=Decimal("0.05"))
        t_buy_pct.update_trail_stop_price(100.0)
        assert t_buy_pct.get_current_trail_stop_price() == pytest.approx(105.0)
        t_buy_pct.update_trail_stop_price(110.0)  # price rose -> does NOT ratchet up
        assert t_buy_pct.get_current_trail_stop_price() == pytest.approx(105.0)
        t_buy_pct.update_trail_stop_price(90.0)  # price dropped -> ratchets down
        assert t_buy_pct.get_current_trail_stop_price() == pytest.approx(94.5)

        t_sell_pct = Order("s", aapl, 1, "sell", trail_percent=0.10)
        t_sell_pct.update_trail_stop_price(100.0)
        assert t_sell_pct.get_current_trail_stop_price() == pytest.approx(90.0)
        t_sell_pct.update_trail_stop_price(95.0)  # price dropped -> does NOT ratchet down
        assert t_sell_pct.get_current_trail_stop_price() == pytest.approx(90.0)
        t_sell_pct.update_trail_stop_price(120.0)  # price rose -> ratchets up
        assert t_sell_pct.get_current_trail_stop_price() == pytest.approx(108.0)

        t_buy_px = Order("s", aapl, 1, "buy", trail_price=Decimal("5.0"))
        t_buy_px.update_trail_stop_price(100.0)
        assert t_buy_px.get_current_trail_stop_price() == pytest.approx(105.0)
        t_buy_px.update_trail_stop_price(90.0)
        assert t_buy_px.get_current_trail_stop_price() == pytest.approx(95.0)

        t_sell_px = Order("s", aapl, 1, "sell", trail_price=5.0)
        t_sell_px.update_trail_stop_price(100.0)
        assert t_sell_px.get_current_trail_stop_price() == pytest.approx(95.0)
        t_sell_px.update_trail_stop_price(110.0)
        assert t_sell_px.get_current_trail_stop_price() == pytest.approx(105.0)

        t_unk = Order("s", aapl, 1, "unknown", trail_price=5.0)
        with pytest.raises(ValueError, match="side must be"):
            t_unk.update_trail_stop_price(100.0)

        # Status setter with _record_status_times enabled vs disabled + aliases + invalid status
        orig_rec = Order._record_status_times
        try:
            Order._record_status_times = True
            o = Order("s", aapl, 1, "buy")
            assert o.status_updated_at is None  # unprocessed -> unprocessed unchanged
            o.status = "filled"
            assert o.status is Order.OrderStatus.FILLED
            t_first = o.status_updated_at
            assert t_first is not None
            o.status = "fill"  # alias maps to same status -> unchanged
            assert o.status_updated_at == t_first
            o.status = "totally_unknown_status"  # logs error, sets raw string
            assert o.status == "totally_unknown_status"
            o.status = None  # ignored
            assert o.status == "totally_unknown_status"
            o.status = Order.OrderStatus.OPEN
            assert o.status is Order.OrderStatus.OPEN
        finally:
            Order._record_status_times = orig_rec

        # Status predicates & equivalence
        o_act = Order("s", aapl, 1, "buy", status="open")
        assert o_act.is_active() is True
        assert o_act.is_canceled() is False
        assert o_act.is_filled() is False
        assert o_act.equivalent_status("submitted") is True
        assert o_act.equivalent_status(Order("s", aapl, 1, "buy", status="new")) is True
        assert o_act.equivalent_status("accepted") is True
        assert o_act.equivalent_status("") is False
        assert o_act.equivalent_status("filled") is False

        assert Order.is_equivalent_status("", "open") is False
        assert Order.is_equivalent_status("open", "open") is True
        assert Order.is_equivalent_status("fill", "filled") is True
        assert Order.is_equivalent_status("filled", "fill") is True
        assert Order.is_equivalent_status("open", "submitted") is True
        assert Order.is_equivalent_status("open", "canceled") is False

        o_unk = Order("s", aapl, 1, "buy", status="unknown")
        assert o_unk.is_active() is False

        o_pf = Order("s", aapl, 1, "buy", position_filled=True)
        assert o_pf.is_filled() is True
        assert o_pf.is_active() is False

        # Parent filled with active child -> is_active() is True
        child_open = Order("s", aapl, 1, "sell", limit_price=120, status="open")
        parent_filled = Order("s", aapl, 1, "buy", order_class="oto", child_orders=[child_open], status="filled")
        assert parent_filled.is_active() is True
        child_open.status = "canceled"
        assert parent_filled.is_active() is False

    def test_order_repr_transactions_fill_price_position_events_and_serialization(self):
        aapl = Asset("AAPL")
        opt = Asset("AAPL", "option", expiration=dt.date(2025, 6, 20), strike=150, right="CALL")
        fut = Asset("ES", "future", expiration=dt.date(2025, 6, 20))
        pred = Asset("PRES", "prediction_contract", outcome="yes")
        btc = Asset("BTC", "crypto")
        usdt = Asset("USDT", "crypto")

        # __hash__ and __eq__
        o1 = Order("s", aapl, 10, "buy", identifier="id-1")
        o2 = Order("s", aapl, 10, "buy", identifier="id-1")
        o3 = Order("s", aapl, 10, "buy", identifier="id-2")
        assert o1 == o2 and hash(o1) == hash(o2)
        assert o1 != o3 and (o1 == "id-1") is False

        # __repr__ across asset types & child orders
        assert "AAPL" in repr(Order("s", aapl, 10, "buy", limit_price=150))
        o_tp = Order("s", aapl, 10, "buy")
        o_tp.take_profit_price = 180.0
        assert "@ $180.0" in repr(o_tp)
        assert "CALL" in repr(Order("s", opt, 1, "buy", stop_price=5.0))
        assert "2025-06-20" in repr(Order("s", fut, 1, "buy"))
        assert "BTC" in repr(Order("s", (btc, usdt), 1, "buy"))
        assert "None" in repr(Order("s", None, 1, "buy"))
        br = Order("s", aapl, 10, "buy", order_class="bracket", secondary_limit_price=120, secondary_stop_price=90)
        assert "child" in repr(br)
        br.order_class = None
        assert "child" in repr(br)

        # transactions, cash_pending, get_fill_price
        strat = MagicMock()
        strat.get_last_price.return_value = 100.0
        o_buy = Order("s", aapl, 10, "buy")
        assert o_buy.cash_pending(strat) == -1000.0
        o_buy.add_transaction(price=102.0, quantity=4)
        assert o_buy.cash_pending(strat) == -612.0
        o_buy.add_transaction(price=105.0, quantity=6)
        assert o_buy.cash_pending(strat) == 0
        assert o_buy.get_fill_price() == pytest.approx(103.8)
        o_buy.status = "filled"
        assert "@ $103.8" in repr(o_buy)

        o_sell = Order("s", aapl, 10, "sell")
        assert o_sell.cash_pending(strat) == 1000.0

        # get_fill_price edge cases: avg_fill_price, no tx, None price, zero qty, prediction_contract unrounded
        o_avg = Order("s", aapl, 10, "buy", avg_fill_price=101.2345)
        assert o_avg.get_fill_price() == 101.2345
        o_avg.avg_fill_price = None
        assert o_avg.get_fill_price() is None
        o_avg.add_transaction(price=None, quantity=5)
        assert o_avg.get_fill_price() is None
        o_zero_fill = Order("s", aapl, 10, "buy")
        o_zero_fill.add_transaction(price=10.0, quantity=0)
        assert o_zero_fill.get_fill_price() is None
        o_pred = Order("s", pred, 10, "buy")
        o_pred.add_transaction(price=0.51234, quantity=10)
        assert o_pred.get_fill_price() == pytest.approx(0.51234)

        # set_error, update_raw, was_transmitted, to_position, get_increment, is_option
        o_err = Order("s", aapl, 5, "buy")
        assert o_err.was_transmitted() is False
        o_err.update_raw(None)
        assert o_err.was_transmitted() is False
        o_err.update_raw({"id": "123"})
        assert o_err.was_transmitted() is True
        o_err.set_error(RuntimeError("rejected"))
        assert o_err.status is Order.OrderStatus.ERROR
        assert "rejected" in o_err.error_message

        assert Order("s", None, 5, "buy").to_position(5) is None
        pos_buy = Order("s", aapl, 5, "buy", avg_fill_price=100.0).to_position(5.0)
        assert pos_buy.quantity == 5.0
        pos_sell = Order("s", aapl, 5, "sell").to_position(Decimal("5"))
        assert pos_sell.quantity == -5.0

        assert Order("s", aapl, 5, "buy").get_increment() == 5.0
        assert Order("s", aapl, 5, "sell").get_increment() == -5.0
        assert Order("s", opt, 5, "buy").get_increment() == -5.0
        assert Order("s", opt, 5, "sell").get_increment() == 5.0
        assert Order("s", opt, 5, "buy").is_option() is True

        # Event setters & waiters (set before wait so zero latency)
        o_ev = Order("s", aapl, 1, "buy")
        o_ev.set_new()
        o_ev.set_partially_filled()
        o_ev.wait_to_be_registered()
        o_ev.set_canceled()
        o_ev.wait_to_be_closed()
        o_ev2 = Order("s", aapl, 1, "buy")
        o_ev2.set_filled()
        o_ev2.wait_to_be_closed()

        # to_minimal_dict
        o_min = Order(
            "s",
            aapl,
            10,
            "buy",
            limit_price=150.0,
            stop_price=140.0,
            order_class="oco",
            smart_limit=SmartLimitConfig(preset="fast"),
            position_side="long",
            position_id="pid",
        )
        o_min.decision_journal = {"reason": "momentum"}
        o_min.trade_decision_journal = {"entry": "breakout"}
        md = o_min.to_minimal_dict()
        assert md["limit"] == 150.0
        assert md["stop"] == 140.0
        assert md["position_side"] == "long"
        assert md["position_id"] == "pid"
        assert md["smart_limit"]["preset"] == "fast"
        assert md["decision_journal"] == {"reason": "momentum"}
        assert md["trade_decision_journal"] == {"entry": "breakout"}

        # Bare simple order to_minimal_dict (False branches) + from_dict with asset=None
        o_bare = Order("s", None, 0, None)
        md_bare = o_bare.to_minimal_dict()
        assert md_bare["asset"] is None and md_bare["qty"] == 0 and "limit" not in md_bare
        assert Order.from_dict({"strategy": "s", "asset": None, "quantity": 1, "side": "buy"}).asset is None

        # to_dict & from_dict: UUID, datetime, Decimal, smart_limit, circular dependent_order, child_orders, bad ISO string
        uid = uuid.uuid4()
        br_ser = Order(
            "s",
            aapl,
            Decimal("10"),
            "buy",
            order_class="bracket",
            secondary_limit_price=120.0,
            secondary_stop_price=90.0,
            quote=Asset("USD", "forex"),
            identifier=uid,
            date_created=dt.datetime(2025, 1, 6, 9, 30, tzinfo=dt.timezone.utc),
            good_till_date=dt.datetime(2025, 1, 10, 16, 0, tzinfo=dt.timezone.utc),
            smart_limit=SmartLimitConfig(preset="patient", slippage=0.02),
            avg_fill_price=105.25,
            custom_params={"note": "T-not-iso"},
        )
        br_ser.tag = "T_not_a_date"
        br_ser.custom_decimal = Decimal("3.14")
        br_ser.custom_uuid = uid
        # Self-cycle in child_orders tests _SERIALIZING_ORDERS cycle guard
        br_ser.child_orders[0].dependent_order = br_ser.child_orders[1]
        br_ser.child_orders[1].dependent_order = br_ser.child_orders[0]
        br_ser.child_orders[0].extra_self_list = [br_ser]  # triggers `id(self) in active`

        d_ser = br_ser.to_dict()
        assert d_ser["identifier"] == str(uid)
        assert d_ser["avg_fill_price"] == 105.25
        assert d_ser["custom_decimal"] == pytest.approx(3.14)
        assert d_ser["custom_uuid"] == str(uid)
        assert d_ser["child_orders"][0]["dependent_order"] == br_ser.child_orders[1].identifier
        assert d_ser["child_orders"][0]["extra_self_list"] == [str(uid)]

        restored = Order.from_dict(d_ser)
        assert restored.identifier == str(uid)
        assert isinstance(restored.good_till_date, dt.datetime)
        assert restored.tag == "T_not_a_date"
        assert isinstance(restored.smart_limit, SmartLimitConfig)
        assert len(restored.child_orders) == 2
        assert restored.child_orders[0].dependent_order is restored.child_orders[1]
        assert restored.child_orders[1].dependent_order is restored.child_orders[0]

        # _relink_dependent_orders keeps unresolved id as string
        orphan = Order("s", aapl, 1, "buy")
        orphan.dependent_order = "missing-id"
        Order._relink_dependent_orders([orphan])
        assert orphan.dependent_order == "missing-id"
