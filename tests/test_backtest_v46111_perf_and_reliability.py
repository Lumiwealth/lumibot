"""Regression & performance tests for v4.6.111 live-profiled backtest speedups and fixes."""

from __future__ import annotations

import datetime
import io
import json
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lumibot.backtesting.market_input_evidence import MarketInputEvidence
from lumibot.components.agents.manager import AgentManager
from lumibot.components.agents.schemas import BoundTool
from lumibot.entities import Asset, Order, Position
from lumibot.tools.backtest_cache import BacktestCacheManager, BacktestCacheSettings, _FallbackReadClient
from lumibot.tools.shared_bar_cache import _read_partition_frame


class _StubS3:
    def __init__(self, objects: dict[tuple[str, str], bytes]):
        self.objects = objects
        self.calls: list[tuple[str, str, str]] = []
        self._lock = threading.Lock()

    def head_object(self, *, Bucket: str, Key: str):
        with self._lock:
            self.calls.append(("head", Bucket, Key))
        data = self.objects.get((Bucket, Key))
        if data is None:
            raise FileNotFoundError(f"404 {Bucket}/{Key}")
        return {"ContentLength": len(data)}

    def get_object(self, *, Bucket: str, Key: str, **_kwargs):
        with self._lock:
            self.calls.append(("get", Bucket, Key))
        data = self.objects.get((Bucket, Key))
        if data is None:
            err = RuntimeError("NoSuchKey")
            err.response = {"Error": {"Code": "NoSuchKey"}}
            raise err
        return {
            "Body": io.BytesIO(data),
            "ContentLength": len(data),
            "ETag": '"abc"',
            "VersionId": "v1",
        }


def test_fallback_read_client_overlaps_primary_get_and_fallback_head():
    stub = _StubS3(
        {
            ("dev-bkt", "dev/v1/a.parquet"): b"1234567890",
            ("prod-bkt", "prod/v1/a.parquet"): b"12345",
            ("dev-bkt", "dev/v1/b.parquet"): b"123",
            ("prod-bkt", "prod/v1/b.parquet"): b"123456789012345",
        }
    )
    settings = BacktestCacheSettings(
        backend="s3",
        mode="s3_readwrite",
        bucket="dev-bkt",
        prefix="dev",
        version="v1",
        fallback_bucket="prod-bkt",
        fallback_prefix="prod",
        fallback_prefer_larger=True,
    )
    mgr = BacktestCacheManager(settings)
    client = _FallbackReadClient(stub, settings, mgr)

    # Case 1: primary >= fallback -> no primary head_object call!
    resp_a = client.get_object(Bucket="dev-bkt", Key="dev/v1/a.parquet")
    assert resp_a["Body"].read() == b"1234567890"
    assert ("head", "dev-bkt", "dev/v1/a.parquet") not in stub.calls

    # Case 2: fallback > primary -> serves fallback without ETag/VersionId
    resp_b = client.get_object(Bucket="dev-bkt", Key="dev/v1/b.parquet")
    assert resp_b["Body"].read() == b"123456789012345"
    assert "ETag" not in resp_b
    assert "VersionId" not in resp_b


def test_remote_key_for_fast_path_matches_resolved_relative(tmp_path, monkeypatch):
    monkeypatch.setattr("lumibot.tools.backtest_cache.LUMIBOT_CACHE_FOLDER", str(tmp_path))
    settings = BacktestCacheSettings(backend="s3", mode="s3_readwrite", bucket="b", prefix="p", version="v1")
    mgr = BacktestCacheManager(settings)
    inside = tmp_path / "shared-bars" / "alpaca" / "test.parquet"
    assert mgr.remote_key_for(inside) == "p/v1/shared-bars/alpaca/test.parquet"
    outside = tmp_path.parent / "outside_file.parquet"
    assert mgr.remote_key_for(outside) is None


def test_read_partition_frame_parquet_file_preserves_attrs():
    idx = pd.date_range("2025-01-02 09:30", periods=3, freq="min", tz="UTC", name="timestamp")
    df = pd.DataFrame({"open": [1.0, 2.0, 3.0], "high": [1.5, 2.5, 3.5], "low": [0.5, 1.5, 2.5], "close": [1.2, 2.2, 3.2], "volume": [10, 20, 30]}, index=idx)
    table = pa.Table.from_pandas(df)
    meta = dict(table.schema.metadata or {})
    meta[b"PANDAS_ATTRS"] = json.dumps({"sharedBars": {"schema": 1, "series": "abc"}}).encode()
    table = table.replace_schema_metadata(meta)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")

    out = _read_partition_frame(buf.getvalue())
    assert len(out) == 3
    assert out.attrs["sharedBars"]["series"] == "abc"
    assert list(out["close"]) == [1.2, 2.2, 3.2]


def test_market_input_evidence_fast_monotonic_unique_check():
    ev = MarketInputEvidence()
    idx = pd.date_range("2025-01-02 09:30", periods=5, freq="5min", tz="UTC")
    df_ok = pd.DataFrame({"open": [1.0] * 5, "high": [2.0] * 5, "low": [0.5] * 5, "close": [1.5] * 5, "volume": [100] * 5}, index=idx)
    asset = Asset("MES", asset_type=Asset.AssetType.CONT_FUTURE)
    ev.record(asset=asset, timestep="5minute", when=idx[-1].to_pydatetime(), frame=df_ok, purpose="test")
    assert "unsupported_index" not in ev.incomplete

    dup_idx = pd.DatetimeIndex([idx[0], idx[1], idx[1], idx[2]])
    df_dup = pd.DataFrame({"open": [1.0] * 4, "high": [2.0] * 4, "low": [0.5] * 4, "close": [1.5] * 4, "volume": [100] * 4}, index=dup_idx)
    ev.record(asset=asset, timestep="5minute", when=idx[-1].to_pydatetime(), frame=df_dup, purpose="test")
    assert "unsupported_index" in ev.incomplete


def test_broker_resolve_option_order_intent_counts_oco_pair_once():
    from lumibot.brokers.broker import Broker

    opt = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=datetime.date(2025, 3, 21), strike=600.0, right=Asset.OptionRight.CALL)

    class _DummyBroker:
        resolve_option_order_intent = Broker.resolve_option_order_intent

        def __init__(self, active):
            self._active = active

        def _position_for_order(self, order):
            return Position("strat", opt, 2)

        def get_active_tracked_orders(self, strategy, asset):
            return list(self._active)

    # Real OCO order creates two mutually exclusive child legs (limit + stop) linked via dependent_order.
    oco_parent = Order(
        "strat",
        opt,
        1,
        Order.OrderSide.SELL_TO_CLOSE,
        order_class=Order.OrderClass.OCO,
        limit_price=15.0,
        stop_price=5.0,
    )
    assert len(oco_parent.child_orders) == 2
    broker_oco = _DummyBroker(list(oco_parent.child_orders))
    extra_close = Order("strat", opt, 1, Order.OrderSide.SELL_TO_CLOSE)
    # With OCO deduplication, reserved is max(1, 1) = 1, leaving 1 closable contract (instead of 0!).
    resolved = broker_oco.resolve_option_order_intent(extra_close)
    assert resolved.side == Order.OrderSide.SELL_TO_CLOSE

    # Two independent (non-OCO) 1-contract close orders still reserve 2 contracts and reject a 3rd.
    indep_1 = Order("strat", opt, 1, Order.OrderSide.SELL_TO_CLOSE)
    indep_2 = Order("strat", opt, 1, Order.OrderSide.SELL_TO_CLOSE)
    broker_indep = _DummyBroker([indep_1, indep_2])
    with pytest.raises(ValueError, match="Option close quantity 1 exceeds remaining closable quantity 0"):
        broker_indep.resolve_option_order_intent(Order("strat", opt, 1, Order.OrderSide.SELL_TO_CLOSE))


def test_agent_manager_backtest_bar_tool_memoization_and_live_bypass():
    calls = {"count": 0}

    def _fetch_prices(symbol: str, length: int = 10, table_name: str | None = None):
        calls["count"] += 1
        return {"symbol": symbol, "length": length, "n": calls["count"]}

    clock = [datetime.datetime(2025, 1, 6, 10, 0, tzinfo=datetime.timezone.utc)]
    strategy = SimpleNamespace(
        is_backtesting=True,
        get_datetime=lambda: clock[0],
        vars=SimpleNamespace(get=lambda *a, **k: None, set=lambda *a, **k: None),
    )
    mgr = AgentManager(strategy)
    tool = BoundTool(name="market_historical_prices", description="hist", function=_fetch_prices, source="builtin")
    wrapped = mgr._with_tool_result_cache(tool)

    # Two committee agents calling the same tool on the same bar hit the cache (1 execution)
    r1 = wrapped.function(symbol="SPY", length=20)
    r2 = wrapped.function(symbol="SPY", length=20)
    assert r1 == r2 == {"symbol": "SPY", "length": 20, "n": 1}
    assert calls["count"] == 1

    # DuckDB table_name side effect bypasses cache
    r_tbl = wrapped.function(symbol="SPY", length=20, table_name="spy_bars")
    assert r_tbl["n"] == 2
    assert calls["count"] == 2

    # Advancing the simulated bar invalidates the cache
    clock[0] = datetime.datetime(2025, 1, 6, 10, 5, tzinfo=datetime.timezone.utc)
    r3 = wrapped.function(symbol="SPY", length=20)
    assert r3["n"] == 3
    assert calls["count"] == 3

    # Live trading ALWAYS bypasses backtest_bar cache
    strategy.is_backtesting = False
    r4 = wrapped.function(symbol="SPY", length=20)
    r5 = wrapped.function(symbol="SPY", length=20)
    assert r4["n"] == 4 and r5["n"] == 5


def test_scheduled_state_prunes_orphan_agent_runtime_state_preserving_user_vars(tmp_path, monkeypatch):
    from lumibot.strategies._strategy import _Strategy

    state_file = tmp_path / "state.json"
    monkeypatch.setenv("LUMIBOT_SCHEDULED_STATE_FILE", str(state_file))

    class _FakeVars:
        def __init__(self, data):
            self._data = dict(data)

        def all(self):
            return dict(self._data)

        def delete(self, key):
            self._data.pop(key, None)

    stub = SimpleNamespace(
        vars=_FakeVars({"user_flag": True, "entry_price": 420.5, "_agent_runtime_state": {"runs": ["x" * 5000]}}),
        _agents_manager=None,
        _agents=None,
        _last_backup_state=None,
        logger=SimpleNamespace(info=lambda *a, **k: None),
        _serialize_variables_for_backup=lambda payload: json.dumps(payload, sort_keys=True),
    )

    _Strategy._backup_variables_to_scheduled_state_file(stub)
    persisted = json.loads(state_file.read_text(encoding="utf-8"))
    assert "_agent_runtime_state" not in persisted
    assert persisted == {"entry_price": 420.5, "user_flag": True}
    assert "_agent_runtime_state" not in stub.vars.all()


def test_smart_limit_synthetic_quote_labels_estimated_price_source():
    from lumibot.backtesting.backtesting_broker import BacktestingBroker
    from lumibot.entities import Quote, SmartLimitConfig

    opt = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=datetime.date(2025, 3, 21), strike=600.0, right=Asset.OptionRight.CALL)
    recorded_sources: list[str] = []

    class _StubBroker:
        _smart_limit_backtest_price = BacktestingBroker._smart_limit_backtest_price
        _coerce_price = BacktestingBroker._coerce_price
        _is_invalid_price = BacktestingBroker._is_invalid_price
        _audit_enabled = lambda self: False
        _get_strategy_slippage_amount = lambda self, strategy, order: 0.0
        _record_fill_price_source = lambda self, src: recorded_sources.append(src)
        datetime = datetime.datetime(2025, 3, 1, 10, 30, tzinfo=datetime.timezone.utc)

        def __init__(self, quote_obj):
            self._quote_obj = quote_obj

        def get_quote(self, asset, quote=None):
            return self._quote_obj

    syn_quote = Quote(asset=opt, price=10.0, bid=9.90, ask=10.10, raw_data={"synthetic_quote": True, "price_source": "trade"})
    real_quote = Quote(asset=opt, price=10.0, bid=9.90, ask=10.10, raw_data={"source": "nbbo"})

    order_syn = Order("strat", opt, 1, Order.OrderSide.BUY_TO_OPEN, order_type=Order.OrderType.SMART_LIMIT, smart_limit=SmartLimitConfig())
    price_syn, _ = _StubBroker(syn_quote)._smart_limit_backtest_price(order_syn, None, 10.0, 10.1, 9.9)
    assert price_syn is not None
    assert getattr(order_syn, "_price_source") == "estimated_smart_limit"
    assert recorded_sources == ["estimated"]

    order_real = Order("strat", opt, 1, Order.OrderSide.BUY_TO_OPEN, order_type=Order.OrderType.SMART_LIMIT, smart_limit=SmartLimitConfig())
    price_real, _ = _StubBroker(real_quote)._smart_limit_backtest_price(order_real, None, 10.0, 10.1, 9.9)
    assert price_real is not None
    assert getattr(order_real, "_price_source") == "smart_limit"
    assert recorded_sources == ["estimated"]
