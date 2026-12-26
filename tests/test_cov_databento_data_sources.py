import queue
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import polars as pl
import pytest
import pytz

from lumibot.data_sources import databento_data as db_alias_mod
from lumibot.data_sources import databento_data_pandas as db_pandas_mod
from lumibot.data_sources import databento_data_polars as db_polars_mod
from lumibot.data_sources.databento_data import (
    DataBentoData,
    DataBentoDataPandas,
    DataBentoDataPolars,
)
from lumibot.entities import Asset, Bars, Quote
from lumibot.tools import databento_helper, databento_helper_polars


def _make_pd_ohlcv(periods=5, tz=pytz.UTC, end_offset_minutes=0):
    end = datetime.now(timezone.utc) + timedelta(minutes=end_offset_minutes)
    if tz is None:
        end = end.replace(tzinfo=None)
    idx = pd.date_range(end=end, periods=periods, freq="1min")
    if tz is not None and idx.tz is None:
        idx = idx.tz_localize(tz)
    return pd.DataFrame(
        {
            "open": [5000.0 + i for i in range(periods)],
            "high": [5001.0 + i for i in range(periods)],
            "low": [4999.0 + i for i in range(periods)],
            "close": [5000.5 + i for i in range(periods)],
            "volume": [100 + i for i in range(periods)],
        },
        index=idx,
    )


def _make_pl_ohlcv(periods=5, end_offset_minutes=-10, extra_cols=False, naive=False, int_volume=False):
    end = datetime.now(timezone.utc).replace(second=0, microsecond=0) + timedelta(minutes=end_offset_minutes)
    dts = [end - timedelta(minutes=periods - 1 - i) for i in range(periods)]
    if naive:
        dts = [d.replace(tzinfo=None) for d in dts]
    data = {
        "datetime": dts,
        "open": [5000.0 + i for i in range(periods)],
        "high": [5001.0 + i for i in range(periods)],
        "low": [4999.0 + i for i in range(periods)],
        "close": [5000.5 + i for i in range(periods)],
        "volume": [100 + i if int_volume else float(100 + i) for i in range(periods)],
    }
    if extra_cols:
        data["symbol"] = ["ESZ4"] * periods
    return pl.DataFrame(data)


# ===========================================================================
# 1. databento_data.py (alias module)
# ===========================================================================


class TestDataBentoAlias:
    def test_alias_exports(self):
        assert DataBentoData is DataBentoDataPolars
        assert db_alias_mod.__all__ == ["DataBentoData", "DataBentoDataPandas", "DataBentoDataPolars"]
        assert db_alias_mod.DataBentoDataPandas is DataBentoDataPandas


# ===========================================================================
# 2. databento_data_pandas.py
# ===========================================================================


class TestDataBentoDataPandas:
    def test_init_availability_check(self, monkeypatch):
        monkeypatch.setattr(databento_helper, "DATABENTO_AVAILABLE", False)
        with pytest.raises(ImportError, match="DataBento package not available"):
            DataBentoDataPandas(api_key="test-key")

        monkeypatch.setattr(databento_helper, "DATABENTO_AVAILABLE", True)
        ds = DataBentoDataPandas(api_key="test-key", timeout=15, max_retries=2, enable_live_stream=True)
        assert ds._api_key == "test-key"
        assert ds._timeout == 15
        assert ds._max_retries == 2
        assert ds.enable_live_stream is True
        assert ds.is_backtesting_mode is False

    def test_get_historical_prices_all_branches(self, monkeypatch):
        monkeypatch.setattr(databento_helper, "DATABENTO_AVAILABLE", True)
        ds = DataBentoDataPandas(api_key="test-key", enable_live_stream=False)

        stock = Asset("AAPL", asset_type=Asset.AssetType.STOCK)
        fut = Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 12, 19))
        cont = Asset("ES", asset_type=Asset.AssetType.CONT_FUTURE)

        # Unsupported asset type -> None
        assert ds.get_historical_prices(stock, 5) is None

        # Helper returns None -> None
        monkeypatch.setattr(databento_helper_polars, "get_price_data_from_databento_polars", lambda **kw: None)
        assert ds.get_historical_prices(fut, 5, timestep="day", timeshift=timedelta(hours=1)) is None

        # Helper raises Exception -> re-raised
        def _boom(**kw):
            raise RuntimeError("api failure")

        monkeypatch.setattr(databento_helper_polars, "get_price_data_from_databento_polars", _boom)
        with pytest.raises(RuntimeError, match="api failure"):
            ds.get_historical_prices(fut, 5, timestep="hour")

        # Helper returns empty DataFrame -> None
        monkeypatch.setattr(
            databento_helper_polars, "get_price_data_from_databento_polars", lambda **kw: pd.DataFrame()
        )
        assert ds.get_historical_prices(fut, 5, timestep="minute") is None

        # Negative length triggers start_dt >= end_dt adjustment for day, hour, minute
        captured = []

        def _capture_empty(**kw):
            captured.append((kw["timestep"], kw["start"], kw["end"]))
            return None

        monkeypatch.setattr(databento_helper_polars, "get_price_data_from_databento_polars", _capture_empty)
        for ts in ("day", "hour", "minute"):
            ds.get_historical_prices(cont, -2000, timestep=ts)
        assert all(start < end for _, start, end in captured)

        # Polars DataFrame return -> converted to pandas with UTC index & cached in _data_store
        pl_df = _make_pl_ohlcv(periods=6, end_offset_minutes=-1)
        monkeypatch.setattr(databento_helper_polars, "get_price_data_from_databento_polars", lambda **kw: pl_df)
        bars_pl = ds.get_historical_prices(fut, 4, timestep="minute")
        assert isinstance(bars_pl, Bars)
        assert len(bars_pl.df) == 4
        assert (fut, ds._default_quote_asset) in ds._data_store

        # length=0 -> df_result.empty -> returns None
        assert ds.get_historical_prices(cont, 0, timestep="minute") is None

        # Polars-like object without "datetime" column & aware datetime.now() normalization
        class FakePlNoDatetime:
            def to_pandas(self):
                return _make_pd_ohlcv(periods=3, tz=None, end_offset_minutes=-1)

        class AwareDatetime(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime.now(timezone.utc)

        monkeypatch.setattr(databento_helper_polars, "get_price_data_from_databento_polars", lambda **kw: FakePlNoDatetime())
        with patch.object(db_pandas_mod, "datetime", AwareDatetime):
            bars_aware_now = ds.get_historical_prices(fut, 2, timestep="minute")
            assert isinstance(bars_aware_now, Bars) and len(bars_aware_now.df) == 2

    @pytest.mark.xfail(
        strict=True,
        reason="Known bug in DataBentoDataPandas.get_historical_prices: empty cutoff filter falls back to future bars.",
    )
    def test_pandas_historical_prices_rejects_future_only_frame(self, monkeypatch):
        ds = DataBentoDataPandas(api_key="k")
        cont = Asset("MES", Asset.AssetType.CONT_FUTURE)
        naive_future_df = _make_pd_ohlcv(periods=4, tz=None, end_offset_minutes=60)
        monkeypatch.setattr(
            databento_helper_polars, "get_price_data_from_databento_polars", lambda **kw: naive_future_df
        )
        bars_naive = ds.get_historical_prices(cont, 3, timestep="minute", quote=Asset("USD", "forex"))
        assert bars_naive is None or bars_naive.df.empty

    def test_get_last_price_quote_chains_delegate_and_parse(self, monkeypatch):
        monkeypatch.setattr(databento_helper, "DATABENTO_AVAILABLE", True)
        ds = DataBentoDataPandas(api_key="test-key", enable_live_stream=False)
        fut = Asset("ES", asset_type=Asset.AssetType.CONT_FUTURE)

        # get_chains always returns {}
        assert ds.get_chains(fut) == {}

        # _ensure_live_delegate when disabled
        assert ds._ensure_live_delegate() is None

        # get_last_price: seeds cache via get_historical_prices -> reads cached close, then hits warm cache directly
        df = _make_pd_ohlcv(periods=3, tz=pytz.UTC, end_offset_minutes=-1)
        monkeypatch.setattr(databento_helper_polars, "get_price_data_from_databento_polars", lambda **kw: df)
        p1 = ds.get_last_price(fut)
        assert p1 == float(df["close"].iloc[-1])
        # Second call hits warm cache without calling get_historical_prices
        assert ds.get_last_price(fut) == p1

        # Cached bars object with empty df falls through to databento_helper
        ds._data_store[(fut, ds._default_quote_asset)] = SimpleNamespace(df=pd.DataFrame())
        monkeypatch.setattr(databento_helper, "get_last_price_from_databento", lambda **kw: 5111.0)
        assert ds.get_last_price(fut) == 5111.0

        # Fallback to databento_helper.get_last_price_from_databento when cache empty & historical fails
        ds._data_store.clear()
        monkeypatch.setattr(
            databento_helper_polars,
            "get_price_data_from_databento_polars",
            MagicMock(side_effect=RuntimeError("hist fail")),
        )
        monkeypatch.setattr(databento_helper, "get_last_price_from_databento", lambda **kw: 5123.5)
        assert ds.get_last_price(fut) == 5123.5

        # Helper returns None
        monkeypatch.setattr(databento_helper, "get_last_price_from_databento", lambda **kw: None)
        assert ds.get_last_price(fut) is None

        # Helper raises Exception -> None
        monkeypatch.setattr(
            databento_helper, "get_last_price_from_databento", MagicMock(side_effect=RuntimeError("boom"))
        )
        assert ds.get_last_price(fut) is None

        # get_quote without live delegate wraps get_last_price
        monkeypatch.setattr(databento_helper, "get_last_price_from_databento", lambda **kw: 5200.0)
        q = ds.get_quote(fut)
        assert isinstance(q, Quote) and q.price == 5200.0 and q.bid == 5200.0 and q.ask == 5200.0

        # Live delegate enabled: init failure -> returns None; init success -> delegates get_last_price & get_quote
        ds.enable_live_stream = True
        ds.is_backtesting_mode = True
        assert ds._ensure_live_delegate() is None
        ds.is_backtesting_mode = False

        with patch.object(db_pandas_mod, "DataBentoDataPolars", side_effect=RuntimeError("delegate err")):
            assert ds._ensure_live_delegate() is None

        fake_delegate = MagicMock()
        fake_delegate.get_last_price.return_value = 5300.25
        fake_quote = Quote(asset=fut, price=5300.25, bid=5300.0, ask=5300.5)
        fake_delegate.get_quote.return_value = fake_quote

        with patch.object(db_pandas_mod, "DataBentoDataPolars", return_value=fake_delegate):
            assert ds._ensure_live_delegate() is fake_delegate
            assert ds._ensure_live_delegate() is fake_delegate  # cached
            assert ds.get_last_price(fut) == 5300.25
            assert ds.get_quote(fut) is fake_quote

            # Delegate returning None falls through
            fake_delegate.get_last_price.return_value = None
            fake_delegate.get_quote.return_value = None
            assert ds.get_last_price(fut) == 5200.0
            assert ds.get_quote(fut).price == 5200.0

        # _parse_source_symbol_bars branches
        assert ds._parse_source_symbol_bars(None, fut) is None
        assert ds._parse_source_symbol_bars(pd.DataFrame(), fut) is None
        assert ds._parse_source_symbol_bars(pd.DataFrame({"close": [1.0]}), fut) is None
        parsed = ds._parse_source_symbol_bars(df, fut)
        assert isinstance(parsed, Bars)
        with patch.object(db_pandas_mod, "Bars", side_effect=RuntimeError("bars fail")):
            assert ds._parse_source_symbol_bars(df, fut) is None


# ===========================================================================
# 3. databento_data_polars.py
# ===========================================================================


class TestDataBentoDataPolars:
    def test_init_should_use_live_api_chains_and_resolve_symbol(self, monkeypatch):
        # Missing databento package raises ImportError
        monkeypatch.setattr(db_polars_mod, "db", None)
        with pytest.raises(ImportError, match="DataBento package not available"):
            DataBentoDataPolars(api_key="test-key", enable_live_stream=False)

        monkeypatch.setattr(db_polars_mod, "db", SimpleNamespace(Live=MagicMock()))

        # Init with enable_live_stream=False
        ds = DataBentoDataPolars(api_key="test-key", enable_live_stream=False)
        now = datetime.now(timezone.utc)
        assert ds._should_use_live_api(now - timedelta(hours=1), now) is False

        ds.enable_live_stream = True
        assert ds._should_use_live_api(None, now) is False
        assert ds._should_use_live_api(now, None) is False
        # Naive datetimes & reversed order (end < start)
        assert ds._should_use_live_api(now.replace(tzinfo=None), (now - timedelta(hours=2)).replace(tzinfo=None)) is True
        # Old window (>24h ago) -> False
        assert ds._should_use_live_api(now - timedelta(days=5), now - timedelta(days=3)) is False

        # get_chains
        fut_cont = Asset("ES", asset_type=Asset.AssetType.CONT_FUTURE)
        assert ds.get_chains(fut_cont, exchange="CME") == {"Chains": {}, "Multiplier": 1, "Exchange": "CME"}

        # _resolve_futures_symbol: stock, future with expiration, cont_future, future without expiration, empty alts
        stock = Asset("AAPL")
        assert ds._resolve_futures_symbol(stock) == "AAPL"

        fut_exp = Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 12, 19))
        sym_exp = ds._resolve_futures_symbol(fut_exp, reference_date=datetime(2025, 10, 1, tzinfo=timezone.utc))
        assert isinstance(sym_exp, str) and "ES" in sym_exp

        sym_cont = ds._resolve_futures_symbol(fut_cont, reference_date=datetime(2025, 10, 1, tzinfo=timezone.utc))
        assert isinstance(sym_cont, str) and len(sym_cont) > 0

        fut_no_exp = Asset("ES", asset_type=Asset.AssetType.FUTURE)
        with patch.object(db_polars_mod, "_generate_databento_symbol_alternatives", return_value=[]):
            sym_fallback = ds._resolve_futures_symbol(fut_no_exp, reference_date=datetime(2025, 10, 1, tzinfo=timezone.utc))
            assert isinstance(sym_fallback, str) and len(sym_fallback) > 0

        # _init_live_streaming failure sets enable_live_stream = False
        with patch.object(db_polars_mod.threading, "Thread", side_effect=RuntimeError("no threads")):
            ds_fail = DataBentoDataPolars(api_key="test-key", enable_live_stream=True)
            assert ds_fail.enable_live_stream is False

    def test_live_stream_worker_subscribe_consumer_finalizer_and_del(self, monkeypatch):
        monkeypatch.setattr(db_polars_mod.time, "sleep", lambda s: None)

        # Build synthetic DataBento record classes with exact __name__
        class ErrorMsg:
            def __init__(self, err):
                self.err = err

        class SymbolMappingMsg:
            def __init__(self, instrument_id, raw_symbol=None, stype_out_symbol=None):
                self.instrument_id = instrument_id
                self.raw_symbol = raw_symbol
                self.stype_out_symbol = stype_out_symbol

        class TradeMsg:
            def __init__(self, instrument_id, price, size, ts_event):
                self.instrument_id = instrument_id
                self.price = price
                self.size = size
                self.ts_event = ts_event

        class QuoteMsg:
            def __init__(self, symbol, bid_px, ask_px, bid_sz, ask_sz, ts_event):
                self.symbol = symbol
                self.bid_px = bid_px
                self.ask_px = ask_px
                self.bid_sz = bid_sz
                self.ask_sz = ask_sz
                self.ts_event = ts_event

        now_ns = int((datetime.now(timezone.utc) - timedelta(minutes=2)).timestamp() * 1e9)
        old_ns = int((datetime.now(timezone.utc) - timedelta(minutes=10)).timestamp() * 1e9)

        # 1) Producer worker: quote sub raises, ErrorMsg <= 3, valid records (>3), queue.Full, clean exit
        records_batch = [
            ErrorMsg("transient 1"),
            SymbolMappingMsg(42, raw_symbol="ESZ4"),
            TradeMsg(42, int(5010.25 * 1e9), 5, old_ns),
            TradeMsg(42, 5011.50, 3, now_ns),
            TradeMsg(42, 5012.00, 2, now_ns + 1000),
            TradeMsg(42, 5010.00, 1, now_ns + 2000),
            QuoteMsg("ESZ4", None, 5012.0, None, None, None),
            QuoteMsg("ESZ4", int(5011.0 * 1e9), int(5011.5 * 1e9), 10, 12, now_ns),
        ]

        class FakeLiveClient:
            def __init__(self, key):
                self.key = key
                self.sub_calls = 0

            def subscribe(self, **kw):
                self.sub_calls += 1
                if kw.get("schema") == "quotes":
                    raise RuntimeError("quotes unavailable")

            def __iter__(self):
                return iter(records_batch)

        monkeypatch.setattr(db_polars_mod, "db", SimpleNamespace(Live=FakeLiveClient))
        ds = DataBentoDataPolars(api_key="k", enable_live_stream=False)

        ds._live_stream_worker("ESZ4", datetime.now(timezone.utc) - timedelta(minutes=15))
        assert ds._last_ts_event["ESZ4"] == now_ns
        assert ds._record_queue.qsize() == len(records_batch) - 1  # ErrorMsg skipped

        # Exercise >3 consecutive ErrorMsg break & queue.Full & _stop_streaming break
        class ErrorBurstClient(FakeLiveClient):
            def __iter__(self):
                return iter([ErrorMsg("e1"), ErrorMsg("e2"), ErrorMsg("e3"), ErrorMsg("e4")])

        monkeypatch.setattr(db_polars_mod, "db", SimpleNamespace(Live=ErrorBurstClient))
        ds._live_stream_worker("ESZ4", datetime.now(timezone.utc))

        # Queue full handling
        small_q = queue.Queue(maxsize=1)
        small_q.put(("X", object()))
        orig_q = ds._record_queue
        ds._record_queue = small_q
        monkeypatch.setattr(db_polars_mod, "db", SimpleNamespace(Live=FakeLiveClient))
        ds._live_stream_worker("ESZ4", datetime.now(timezone.utc))
        ds._record_queue = orig_q

        # Reconnect backoff + resume from _last_ts_event + max_reconnect_attempts reached
        attempts = []

        class FailingLiveClient:
            def __init__(self, key):
                attempts.append(1)
                raise RuntimeError("connection lost")

        monkeypatch.setattr(db_polars_mod, "db", SimpleNamespace(Live=FailingLiveClient))
        ds._live_stream_worker("ESZ4", datetime.now(timezone.utc))
        assert len(attempts) == 5

        # _stop_streaming mid-iteration
        class StopMidClient(FakeLiveClient):
            def __iter__(self):
                ds._stop_streaming = True
                yield TradeMsg(42, 5000.0, 1, now_ns)

        ds._stop_streaming = False
        monkeypatch.setattr(db_polars_mod, "db", SimpleNamespace(Live=StopMidClient))
        ds._live_stream_worker("ESZ4", datetime.now(timezone.utc))

        # 2) Consumer loop: process queued records + queue.Empty + bad record error -> stop
        class BadRecord:
            pass

        BadTrade = type("TradeMsg", (), {"price": property(lambda self: 1 / 0)})
        ds._record_queue.put(("ESZ4", BadTrade()))
        ds._stop_streaming = False

        orig_get = ds._record_queue.get
        empty_hits = [0]

        def _get_then_stop(timeout=1.0):
            try:
                return orig_get(block=False)
            except queue.Empty:
                empty_hits[0] += 1
                if empty_hits[0] >= 2:
                    ds._stop_streaming = True
                raise

        ds._record_queue.get = _get_then_stop
        ds._consumer_loop()

        assert ds._symbol_mapping[42] == "ESZ4"
        assert ds._get_live_trade("ESZ4") is not None
        assert ds._get_live_quote("ESZ4") is not None
        assert "ESZ4" in ds._minute_bars

        # _aggregate_trade skips already finalized minute & initializes unseen symbol
        old_min = datetime.fromtimestamp(old_ns / 1e9, tz=timezone.utc).replace(second=0, microsecond=0)
        assert old_min in ds._finalized_minutes["ESZ4"]
        prev_vol = ds._minute_bars["ESZ4"][old_min]["volume"]
        ds._aggregate_trade("ESZ4", 5099.0, 99, old_min)
        assert ds._minute_bars["ESZ4"][old_min]["volume"] == prev_vol

        cur_min = datetime.now(timezone.utc).replace(second=0, microsecond=0)
        ds._aggregate_trade("NQZ4", 18000.0, 1, cur_min)
        ds._aggregate_trade("NQZ4", 18005.0, 2, cur_min)
        assert ds._minute_bars["NQZ4"][cur_min]["high"] == 18005.0
        assert ds._minute_bars["NQZ4"][cur_min]["volume"] == 3

        # 3) Finalizer loop: finalize old bar, prune very old bar, and handle exception
        very_old = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(minutes=800)
        just_past = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(minutes=5)
        ds._minute_bars["NQZ4"][very_old] = {
            "datetime": very_old,
            "open": 1.0,
            "high": 1.0,
            "low": 1.0,
            "close": 1.0,
            "volume": 1.0,
        }
        ds._minute_bars["NQZ4"][just_past] = {
            "datetime": just_past,
            "open": 2.0,
            "high": 2.0,
            "low": 2.0,
            "close": 2.0,
            "volume": 2.0,
        }
        ds._stop_streaming = False
        sleep_calls = [0]

        def _sleep_finalizer(secs):
            sleep_calls[0] += 1
            if sleep_calls[0] == 2:
                raise RuntimeError("sleep boom")
            if sleep_calls[0] >= 3:
                ds._stop_streaming = True

        monkeypatch.setattr(db_polars_mod.time, "sleep", _sleep_finalizer)
        ds._finalizer_loop()
        assert just_past in ds._finalized_minutes["NQZ4"]
        assert very_old not in ds._minute_bars["NQZ4"]

        # 4) _subscribe_to_symbol: normal, duplicate skip, and thread failure
        started_threads = []

        class FakeThread:
            def __init__(self, target=None, args=(), daemon=True, name=None):
                self._alive = True

            def start(self):
                started_threads.append(self)

            def is_alive(self):
                return self._alive

            def join(self, timeout=None):
                self._alive = False

        monkeypatch.setattr(db_polars_mod.threading, "Thread", FakeThread)
        ds._subscribe_to_symbol("CLZ4")
        assert "CLZ4" in ds._subscribed_symbols
        ds._subscribe_to_symbol("CLZ4")  # already subscribed -> no-op
        assert len(started_threads) == 1

        monkeypatch.setattr(db_polars_mod.threading, "Thread", MagicMock(side_effect=RuntimeError("thread err")))
        ds._subscribe_to_symbol("GCZ4")
        assert "GCZ4" not in ds._subscribed_symbols

        # 5) __del__ joins producer, consumer, and finalizer threads cleanly
        ds._consumer_thread = FakeThread()
        ds._finalizer_thread = FakeThread()
        ds.__del__()
        assert ds._stop_streaming is True
        assert ds._consumer_thread.is_alive() is False
        assert ds._finalizer_thread.is_alive() is False

        # Also test real _init_live_streaming startup + immediate shutdown via __del__
        monkeypatch.setattr(db_polars_mod.threading, "Thread", FakeThread)
        ds_live_init = DataBentoDataPolars(api_key="k", enable_live_stream=True)
        assert ds_live_init._consumer_thread is not None
        assert ds_live_init._finalizer_thread is not None
        ds_live_init.__del__()

    def test_get_historical_prices_live_tail_merge_last_price_and_quote(self, monkeypatch):
        monkeypatch.setattr(db_polars_mod, "db", SimpleNamespace(Live=MagicMock()))
        monkeypatch.setattr(db_polars_mod.time, "sleep", lambda s: None)

        ds = DataBentoDataPolars(api_key="test-key", enable_live_stream=False)
        stock = Asset("AAPL")
        fut = Asset("ES", asset_type=Asset.AssetType.CONT_FUTURE)

        # Unsupported asset -> None
        assert ds.get_historical_prices(stock, 5) is None

        # Historical helper returns None or empty -> None
        monkeypatch.setattr(databento_helper_polars, "get_price_data_from_databento_polars", lambda **kw: None)
        assert ds.get_historical_prices(fut, 5, timestep="hour", timeshift=timedelta(minutes=5)) is None
        monkeypatch.setattr(
            databento_helper_polars, "get_price_data_from_databento_polars", lambda **kw: pl.DataFrame()
        )
        assert ds.get_historical_prices(fut, 5, timestep="day") is None

        # _get_live_tail empty & no matching bars
        assert ds._get_live_tail("NONE", datetime.now(timezone.utc)) is None
        sym = ds._resolve_futures_symbol(fut)
        now_min = datetime.now(timezone.utc).replace(second=0, microsecond=0)
        ds._minute_bars[sym][now_min] = {
            "datetime": now_min,
            "open": 5000.0,
            "high": 5001.0,
            "low": 4999.0,
            "close": 5000.5,
            "volume": 10.0,
        }
        # Only bar is current_minute -> not finalized -> returns None
        assert ds._get_live_tail(sym, now_min - timedelta(minutes=10)) is None

        # Add finalized live tail bars (3 and 2 minutes ago)
        for offset, px in ((3, 5020.0), (2, 5025.0)):
            m = now_min - timedelta(minutes=offset)
            ds._minute_bars[sym][m] = {
                "datetime": m,
                "open": px,
                "high": px + 1.0,
                "low": px - 1.0,
                "close": px + 0.5,
                "volume": 25.0,
            }

        # Historical df ending 10 minutes ago, with naive datetimes, int volume (dtype cast!), and extra 'symbol' col
        hist_df = _make_pl_ohlcv(periods=4, end_offset_minutes=-10, extra_cols=True, naive=True, int_volume=True)
        monkeypatch.setattr(databento_helper_polars, "get_price_data_from_databento_polars", lambda **kw: hist_df)

        # Enable live stream (stub _subscribe_to_symbol so no thread spawns)
        ds.enable_live_stream = True
        subbed = []
        monkeypatch.setattr(ds, "_subscribe_to_symbol", lambda s, *a, **kw: (subbed.append(s), ds._subscribed_symbols.add(s)))

        bars_merged = ds.get_historical_prices(fut, 10, timestep="minute", return_polars=True)
        assert isinstance(bars_merged, Bars)
        assert len(bars_merged) == 6  # 4 historical + 2 live tail
        assert sym in subbed

        # Merge exception inside tail merge -> gracefully returns historical bars
        with patch.object(db_polars_mod.pl, "concat", side_effect=RuntimeError("concat err")):
            bars_fallback = ds.get_historical_prices(fut, 10, timestep="minute")
            assert isinstance(bars_fallback, Bars) and len(bars_fallback) == 4

        # No live tail bars (both symbol present with no newer bars, and symbol absent)
        ds._minute_bars[sym] = {}
        bars_no_tail = ds.get_historical_prices(fut, 4, timestep="minute")
        assert isinstance(bars_no_tail, Bars) and len(bars_no_tail) == 4
        ds._minute_bars.pop(sym, None)
        assert ds.get_historical_prices(fut, 4, timestep="minute") is not None

        # Outer live-tail merge exception caught
        with patch.object(ds, "_get_live_tail", side_effect=RuntimeError("tail err")):
            assert ds.get_historical_prices(fut, 4, timestep="minute") is not None

        # _is_live_entry_fresh edge cases
        assert ds._is_live_entry_fresh(None) is False
        assert ds._is_live_entry_fresh({}) is False
        assert ds._is_live_entry_fresh({"received_at": datetime.now(timezone.utc) - timedelta(seconds=60)}) is False

        # get_last_price & get_quote across all cache freshness states
        ds._subscribed_symbols.clear()
        # 1) Stale/empty caches -> warns once, falls back to historical
        p_hist = ds.get_last_price(fut)
        assert p_hist == float(hist_df["close"].tail(1).item())
        ds._warn_stale(sym, "repeat")  # already warned -> suppressed

        q_fallback = ds.get_quote(fut)
        assert q_fallback.price == p_hist
        assert q_fallback.bid == p_hist - 0.125
        assert q_fallback.ask == p_hist + 0.125
        assert q_fallback.raw_data["source"] == "databento_live"

        # 2) Fresh trade only -> get_last_price & get_quote use trade + synthetic bid/ask
        ds._record_live_trade(sym, 5050.0, 5, datetime.now(timezone.utc))
        assert ds.get_last_price(fut) == 5050.0
        q_trade = ds.get_quote(fut)
        assert q_trade.price == 5050.0 and q_trade.bid == 5049.875 and q_trade.ask == 5050.125

        # 3) Fresh quote + fresh trade -> quote bid/ask + trade price
        ds._record_live_quote(sym, 5049.5, 5050.5, 10.0, 12.0, datetime.now(timezone.utc))
        q_both = ds.get_quote(fut)
        assert q_both.bid == 5049.5 and q_both.ask == 5050.5 and q_both.price == 5050.0

        # 4) Fresh quote + stale trade -> midpoint (bid+ask)/2
        ds._latest_trades[sym]["received_at"] = datetime.now(timezone.utc) - timedelta(seconds=60)
        q_mid = ds.get_quote(fut)
        assert q_mid.price == 5050.0 and q_mid.bid == 5049.5 and q_mid.ask == 5050.5

        # 5) REST mode (enable_live_stream=False) & historical returning None -> None price/quote
        ds.enable_live_stream = False
        q_rest = ds.get_quote(fut)
        assert q_rest.raw_data["source"] == "databento_rest"

        monkeypatch.setattr(databento_helper_polars, "get_price_data_from_databento_polars", lambda **kw: None)
        assert ds.get_last_price(fut) is None
        q_none = ds.get_quote(fut)
        assert q_none.price is None and q_none.bid is None and q_none.ask is None
