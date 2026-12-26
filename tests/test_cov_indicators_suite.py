"""Comprehensive offline unit tests for lumibot.indicators (v1 & v2).

Covers:
- lumibot/indicators/primitives.py
- lumibot/indicators/drawings.py
- lumibot/indicators/base.py
- lumibot/indicators/builtin.py
- lumibot/indicators/execution.py
- lumibot/indicators/indicator_registry.py
- lumibot/indicators/runner.py
- lumibot/indicators/indicators.py
"""

from __future__ import annotations

import copy
import logging
import math
import pickle
from datetime import datetime
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from lumibot.entities import Asset, Data
from lumibot.indicators.base import (
    Bar,
    Indicator,
    InputSpec,
    InvalidIndicatorInputError,
    Level,
    OutputSpec,
    _clean,
    _copy_state,
    _is_color as base_is_color,
    iter_bars,
    to_bar,
)
from lumibot.indicators.builtin import (
    BUILTIN_INDICATORS,
    EMAIndicator,
    RSIIndicator,
    SMAIndicator,
    StochasticIndicator,
    SupertrendIndicator,
    VWAPIndicator,
)
from lumibot.indicators.drawings import (
    Drawings,
    MAX_DRAWINGS_PER_KIND,
    MAX_POLYLINE_POINTS,
    MAX_TABLES,
    _is_color as draw_is_color,
    _to_ms,
)
from lumibot.indicators.execution import (
    InProcessExecutor,
    IndicatorExecutor,
    get_indicator_executor,
    prepare_indicator,
    set_indicator_executor,
    use_indicator_executor,
)
from lumibot.indicators.indicator_registry import (
    IndicatorRegistry,
    UnknownIndicatorError,
    UnknownIndicatorVersionError,
    register as global_register,
    registry as global_registry,
)
from lumibot.indicators.indicators import IndicatorRow, Indicators, IndicatorValues
from lumibot.indicators.primitives import (
    Previous,
    RollingMax,
    RollingMin,
    RollingSMA,
    RollingStdev,
    SeededEMA,
    SeededRMA,
    safe_div,
)
from lumibot.indicators.runner import IndicatorRunner


# ---------------------------------------------------------------------------
# Shared test helpers
# ---------------------------------------------------------------------------


def _make_ohlcv(
    n: int = 40,
    *,
    start: str = "2024-01-02 09:30:00",
    freq: str = "1D",
    tz: str | None = "UTC",
    seed: int = 7,
    include_volume: bool = True,
) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    idx = pd.date_range(start=start, periods=n, freq=freq, tz=tz)
    close = 100.0 + np.cumsum(rng.normal(0.15, 1.2, size=n))
    close = np.maximum(close, 5.0)
    open_ = np.concatenate([[close[0]], close[:-1]])
    high = np.maximum(open_, close) + rng.uniform(0.2, 1.5, size=n)
    low = np.minimum(open_, close) - rng.uniform(0.2, 1.5, size=n)
    data = {"open": open_, "high": high, "low": low, "close": close}
    if include_volume:
        data["volume"] = rng.integers(1_000, 50_000, size=n).astype(float)
    return pd.DataFrame(data, index=idx)


def _bars_from_df(df: pd.DataFrame) -> list[Bar]:
    return list(iter_bars(df))


class _DummyStrategy:
    def __init__(self, now, df=None, *, is_backtesting=False, broker=None, use_prefetch=False):
        self._now = now
        self._df = df
        self.is_backtesting = is_backtesting
        self.broker = broker
        self.quote_asset = None
        self.history_calls = []
        if use_prefetch:
            self._prefetch_indicator_history = self._prefetch

    def get_datetime(self):
        return self._now

    def set_datetime(self, now):
        self._now = now

    def _prefetch(self, asset, **kwargs):
        self.history_calls.append(("prefetch", asset, kwargs))
        return SimpleNamespace(df=self._df) if self._df is not None else None

    def get_historical_prices(self, asset, **kwargs):
        self.history_calls.append(("get_historical_prices", asset, kwargs))
        return SimpleNamespace(df=self._df) if self._df is not None else None


# ===========================================================================
# 1. primitives.py
# ===========================================================================


class TestPrimitives:
    @pytest.mark.parametrize("bad_len", [0, -5, True, False, 2.5, "3", None])
    def test_invalid_length_rejected(self, bad_len):
        for cls in (RollingSMA, SeededEMA, SeededRMA, RollingStdev, RollingMax, RollingMin):
            with pytest.raises(ValueError, match="positive integer"):
                cls(bad_len)

    def test_rolling_sma_values_none_resync_and_state_equality(self):
        sma = RollingSMA(3)
        assert sma.update(None) is None
        assert sma.update(10.0) is None
        assert sma.update(None) is None
        assert sma.update(20.0) is None
        assert sma.update(30.0) == pytest.approx(20.0)
        # Triggers popleft + resync every 3 updates
        assert sma.update(40.0) == pytest.approx(30.0)
        assert sma.update(50.0) == pytest.approx(40.0)
        assert sma.update(60.0) == pytest.approx(50.0)

        cloned = pickle.loads(pickle.dumps(sma))
        assert cloned == sma
        assert not (cloned != sma)
        assert sma != RollingSMA(3)
        assert sma != SeededEMA(3)
        assert RollingSMA.__hash__ is None

    def test_seeded_ema_and_rma_including_length_one(self):
        ema1 = SeededEMA(1)
        assert ema1.update(None) is None
        assert ema1.update(42.0) == pytest.approx(42.0)
        assert ema1.update(50.0) == pytest.approx(50.0)

        ema3 = SeededEMA(3)
        assert ema3.update(None) is None
        assert ema3.update(2.0) is None
        assert ema3.update(4.0) is None
        # Seed = (2 + 4 + 6) / 3 = 4.0
        assert ema3.update(6.0) == pytest.approx(4.0)
        # alpha = 2 / (3 + 1) = 0.5 -> 4.0 + 0.5 * (10.0 - 4.0) = 7.0
        assert ema3.update(10.0) == pytest.approx(7.0)

        rma3 = SeededRMA(3)
        assert rma3.update(3.0) is None
        assert rma3.update(6.0) is None
        assert rma3.update(9.0) == pytest.approx(6.0)
        # (6 * 2 + 12) / 3 = 8.0
        assert rma3.update(12.0) == pytest.approx(8.0)

    def test_rolling_stdev_accuracy_constant_and_resync(self):
        sd = RollingStdev(3)
        assert sd.update(None) is None
        assert sd.update(2.0) is None
        assert sd.update(4.0) is None
        # Pop stdev of [2, 4, 6] = sqrt(((4+0+4)/3))
        assert sd.update(6.0) == pytest.approx(math.sqrt(8.0 / 3.0))
        # Slide window -> [4, 6, 8]
        assert sd.update(8.0) == pytest.approx(math.sqrt(8.0 / 3.0))
        # Constant series -> 0.0 (and triggers _resync)
        sd.update(5.0)
        sd.update(5.0)
        assert sd.update(5.0) == pytest.approx(0.0)
        assert sd.update(5.0) == pytest.approx(0.0)
        assert copy.deepcopy(sd) == sd

    def test_rolling_max_and_min_monotonic_and_expiry(self):
        rmax = RollingMax(3)
        rmin = RollingMin(3)
        assert rmax.update(None) is None
        assert rmin.update(None) is None
        seq = [5.0, 9.0, 3.0, 4.0, 2.0, 1.0, 7.0]
        max_out = [rmax.update(x) for x in seq]
        min_out = [rmin.update(x) for x in seq]
        assert max_out == [None, None, 9.0, 9.0, 4.0, 4.0, 7.0]
        assert min_out == [None, None, 3.0, 3.0, 2.0, 1.0, 1.0]

    def test_previous_and_safe_div(self):
        prev = Previous()
        assert prev.update(None) is None
        assert prev.update(10.0) is None
        assert prev.update(None) is None
        assert prev.update(15.0) == 10.0
        assert prev.update(20.0) == 15.0

        assert safe_div(10.0, 2.0) == 5.0
        assert safe_div(None, 2.0) is None
        assert safe_div(10.0, None) is None
        assert safe_div(10.0, 0.0) is None


# ===========================================================================
# 2. drawings.py
# ===========================================================================


class TestDrawings:
    def test_color_and_time_validation(self):
        assert draw_is_color("#2962FF")
        assert draw_is_color("#2962FF80")
        assert draw_is_color("chart.fg")
        assert draw_is_color("chart.bg")
        assert not draw_is_color(123)
        assert not draw_is_color("2962FF")
        assert not draw_is_color("#12345")
        assert not draw_is_color("#ZZZZZZ")

        assert _to_ms(1_700_000_000, "x") == 1_700_000_000_000
        assert _to_ms(1_700_000_000.5, "x") == 1_700_000_000_500
        assert _to_ms(1_700_000_000_123, "x") == 1_700_000_000_123
        assert _to_ms(pd.Timestamp("2024-01-02 00:00:00"), "x") == _to_ms("2024-01-02T00:00:00Z", "x")
        ny_ts = pd.Timestamp("2024-01-02 09:30:00", tz="America/New_York")
        utc_ts = pd.Timestamp("2024-01-02 14:30:00", tz="UTC")
        assert _to_ms(ny_ts, "x") == _to_ms(utc_ts, "x")

        for bad in (None, True, False, float("nan"), float("inf"), 0, 42, -5, "not-a-date", pd.NaT, object()):
            with pytest.raises(ValueError):
                _to_ms(bad, "x1")

    def test_primitives_box_line_label_polyline_linefill_and_updates(self):
        d = Drawings()
        t1 = pd.Timestamp("2024-01-02", tz="UTC")
        t2 = pd.Timestamp("2024-01-03", tz="UTC")

        b_id = d.box(t1, 100, t2, 95, bg_color="#26A69A33", text="Zone\n1", border_width=1.5, text_wrap="auto")
        l1 = d.line(t1, 100, t2, 105, color="chart.fg", width=2, style="dashed", arrow="right", extend="right")
        l2 = d.line(t1, 90, t2, 95, color="#FF0000")
        lbl = d.label(t2, 105, text="Hi", style="flag", tooltip="tip", text_formatting="bold")
        poly = d.polyline([(t1, 100), {"x": t2, "y": 105}], curved=True, closed=True, fill_color="#2962FF22")
        fill = d.linefill(l1, l2, color="#00FF0033")

        assert len(d) == 6
        assert [item["id"] for item in d.to_list()] == [b_id, l1, l2, lbl, poly, fill]
        assert d.get(b_id)["border_width"] == 1.5
        assert d.get("missing") is None

        # Update valid fields
        assert d.update(b_id, y2=92.5, text="Updated") is True
        assert d.get(b_id)["y2"] == 92.5
        assert d.update("nonexistent", y2=1.0) is False

        # Locked field / unknown field errors
        with pytest.raises(ValueError, match="no field"):
            d.update(fill, line1=l2)
        with pytest.raises(ValueError, match="no field"):
            d.update(b_id, bogus=1)

        # Cascade delete line -> removes linefill; also delete non-line (box)
        assert d.delete(l1) is True
        assert d.get(fill) is None
        assert d.delete(l1) is False
        assert d.delete(b_id) is True
        assert d.get(b_id) is None

        # Linefill referencing missing line fails
        with pytest.raises(ValueError, match="is not a line"):
            d.linefill(l1, l2)
        with pytest.raises(ValueError, match="is not a line"):
            d.linefill(l2, "l999")

    def test_validation_errors_across_field_types(self):
        d = Drawings()
        t1 = pd.Timestamp("2024-01-02", tz="UTC")
        t2 = pd.Timestamp("2024-01-03", tz="UTC")

        with pytest.raises(ValueError, match="finite price"):
            d.box(t1, float("nan"), t2, 95)
        with pytest.raises(ValueError, match="finite price"):
            d.box(t1, True, t2, 95)
        with pytest.raises(ValueError, match="above 0 and at most 10"):
            d.line(t1, 1, t2, 2, width=0)
        with pytest.raises(ValueError, match="above 0 and at most 10"):
            d.line(t1, 1, t2, 2, width=True)
        with pytest.raises(ValueError, match="from 0 to 10"):
            d.table(frame_width=-1)
        with pytest.raises(ValueError, match="whole number from 1"):
            d.table(columns=0)
        with pytest.raises(ValueError, match="whole number from 1"):
            d.table(rows=True)
        with pytest.raises(ValueError, match="#RRGGBB"):
            d.line(t1, 1, t2, 2, color="red")
        with pytest.raises(ValueError, match="#RRGGBB"):
            d.line(t1, 1, t2, 2, color=None)
        with pytest.raises(ValueError, match="must be one of"):
            d.line(t1, 1, t2, 2, style="zigzag")
        with pytest.raises(ValueError, match="at most 80"):
            d.label(t1, 1, text="a" * 81)
        with pytest.raises(ValueError, match="control characters"):
            d.label(t1, 1, text="bad\x01text")
        with pytest.raises(ValueError, match="control characters"):
            d.label(t1, 1, text="bad\x7ftext")
        with pytest.raises(ValueError, match="True or False"):
            d.polyline([(t1, 1), (t2, 2)], curved="yes")
        with pytest.raises(ValueError, match="list of"):
            d.polyline(123)
        with pytest.raises(ValueError, match="needs from 2"):
            d.polyline([(t1, 1)])
        with pytest.raises(ValueError, match="needs from 2"):
            d.polyline([(t1, i) for i in range(MAX_POLYLINE_POINTS + 1)])
        with pytest.raises(ValueError, match="no option"):
            d.box(t1, 1, t2, 2, nonexistent=1)

        # Direct _check ref error via internal add
        with pytest.raises(ValueError, match="id of a line"):
            d._add("linefill", {"line1": "b1", "line2": "l1", "color": "#2962FF"})

    def test_tradingview_drawing_helpers(self):
        d = Drawings()
        t1 = pd.Timestamp("2024-01-02", tz="UTC")
        t2 = pd.Timestamp("2024-01-03", tz="UTC")

        assert d.get(d.ray(t1, 10, t2, 12))["extend"] == "right"
        assert d.get(d.extended_line(t1, 10, t2, 12))["extend"] == "both"
        assert d.get(d.horizontal_line(15, t1))["extend"] == "both"
        assert d.get(d.horizontal_ray(t1, 15))["extend"] == "right"
        assert d.get(d.vertical_line(t1, 15))["extend"] == "both"
        v_id, h_id = d.crossline(t1, 15)
        assert d.get(v_id)["kind"] == "line" and d.get(h_id)["kind"] == "line"

        tl, tlbl = d.trend_angle(t1, 100, t2, 101, color="#112233")
        assert "45.0°" in d.get(tlbl)["text"]
        _, tlbl0 = d.trend_angle(t1, 0, t2, 5, label_color="#445566")
        assert "0.0°" in d.get(tlbl0)["text"]

        il, ilbl = d.info_line(t1, 100, t2, 110)
        assert "+10.00 (+10.00%)" == d.get(ilbl)["text"]
        _, ilbl0 = d.info_line(t1, 0, t2, 10, label_color="#112233")
        assert "(+0.00%)" in d.get(ilbl0)["text"]

        assert d.get(d.text(t1, 100, "Note", color="#FF0000"))["text_color"] == "#FF0000"
        assert d.get(d.callout(t1, 100, "Call"))["style"] == "label_down"
        assert d.get(d.note(t1, 100, "Short", tooltip="Long"))["tooltip"] == "Long"
        assert d.get(d.pin(t1, 100, "Hover"))["style"] == "circle"
        assert d.get(d.flag_mark(t1, 100, "F"))["style"] == "flag"
        assert d.get(d.price_label(t1, 1234.5))["text"] == "1,234.50"
        pl, plbl = d.price_note(t1, 50.0, t2, color="#00AA00")
        assert d.get(pl)["color"] == "#00AA00" and d.get(plbl)["text"] == "50.00"
        sp, splbl = d.signpost(t1, 60.0, "Event")
        assert d.get(sp)["style"] == "dotted" and d.get(splbl)["text"] == "Event"

    def test_tables_cells_merges_caps_fork_and_snapshot(self):
        d = Drawings()
        tid = d.table("bottom_left", columns=3, rows=2, frame_width=1.5, border_width=0)
        assert d.cell("missing", 0, 0, "x") is False
        assert d.merge_cells("missing", 0, 0, 1, 0) is False

        assert d.cell(tid, 1, 1, "B2", width=25.5, height=10, text_color="#FFFFFF") is True
        assert d.cell(tid, 0, 0, "A1", bg_color="#00000080") is True
        # Cells sorted row-major
        cells = d.get(tid)["cells"]
        assert [(c["column"], c["row"]) for c in cells] == [(0, 0), (1, 1)]

        with pytest.raises(ValueError, match="no option"):
            d.cell(tid, 0, 0, "x", bogus=1)
        with pytest.raises(ValueError, match="whole number"):
            d.cell(tid, 3, 0, "x")
        with pytest.raises(ValueError, match="whole number"):
            d.cell(tid, 0, True, "x")
        with pytest.raises(ValueError, match="percent"):
            d.cell(tid, 0, 0, "x", width=101)
        with pytest.raises(ValueError, match="percent"):
            d.cell(tid, 0, 0, "x", width=True)

        assert d.merge_cells(tid, 0, 0, 1, 0) is True
        assert d.merge_cells(tid, 2, 0, 2, 1) is True  # non-overlapping
        with pytest.raises(ValueError, match="overlaps"):
            d.merge_cells(tid, 1, 0, 1, 1)
        with pytest.raises(ValueError, match="whole number"):
            d.merge_cells(tid, -1, 0, 1, 0)
        with pytest.raises(ValueError, match="at or after"):
            d.merge_cells(tid, 1, 0, 0, 0)
        with pytest.raises(ValueError, match="at least two"):
            d.merge_cells(tid, 0, 0, 0, 0)

        with pytest.raises(ValueError, match="no field"):
            d.update(tid, columns=4)

        # Fork isolation
        forked = d.fork()
        forked.cell(tid, 2, 1, "C2")
        assert len(d.get(tid)["cells"]) == 2
        assert len(forked.get(tid)["cells"]) == 3

        # Snapshot round-trip & empty snapshot
        snap = forked.snapshot()
        restored = Drawings.from_snapshot(snap)
        assert restored.to_list() == forked.to_list()
        assert len(Drawings.from_snapshot(None)) == 0
        assert len(Drawings.from_snapshot({})) == 0

        # Cap enforcement on tables (MAX_TABLES = 9)
        t_ids = [d.table() for _ in range(MAX_TABLES + 2)]
        assert len([x for x in d.to_list() if x["kind"] == "table"]) == MAX_TABLES
        assert d.get(tid) is None
        assert d.get(t_ids[-1]) is not None

        # Cap enforcement on boxes (MAX_DRAWINGS_PER_KIND = 500)
        t1 = 1_700_000_000_000
        first_box = d.box(t1, 1, t1, 2)
        for _ in range(MAX_DRAWINGS_PER_KIND):
            d.box(t1, 1, t1, 2)
        assert d.get(first_box) is None
        assert sum(1 for x in d.to_list() if x["kind"] == "box") == MAX_DRAWINGS_PER_KIND


# ===========================================================================
# 3. base.py
# ===========================================================================


class TestBase:
    def test_input_spec_validation_and_describe(self):
        with pytest.raises(ValueError, match="input type"):
            InputSpec("x", "invalid", 1)

        src = InputSpec("src", "source", "close")
        assert src.options is not None and "hlc3" in src.options
        assert src.describe()["label"] == "src"
        assert src.validate("hl2") == "hl2"

        i_spec = InputSpec("n", "int", 5, min=1, max=10, step=1, label="N")
        assert i_spec.validate(5) == 5
        assert i_spec.describe()["label"] == "N"
        for bad in (True, 1.5, "5", 0, 11):
            with pytest.raises(InvalidIndicatorInputError):
                i_spec.validate(bad)

        f_spec = InputSpec("m", "float", 2.0, min=0.5, max=5.0)
        assert f_spec.validate(2) == 2.0
        for bad in (False, "2.0", float("nan"), float("inf"), 0.1, 6.0):
            with pytest.raises(InvalidIndicatorInputError):
                f_spec.validate(bad)

        b_spec = InputSpec("flag", "bool", True)
        assert b_spec.validate(False) is False
        with pytest.raises(InvalidIndicatorInputError):
            b_spec.validate(1)

        c_spec = InputSpec("col", "color", "#2962FF")
        assert c_spec.validate("#FFFFFF") == "#FFFFFF"
        with pytest.raises(InvalidIndicatorInputError):
            c_spec.validate("blue")
        with pytest.raises(InvalidIndicatorInputError):
            c_spec.validate(123)

        e_spec = InputSpec("mode", "enum", "a", options=("a", "b"))
        assert e_spec.validate("b") == "b"
        with pytest.raises(InvalidIndicatorInputError):
            e_spec.validate("c")

    def test_output_spec_and_level_validation(self):
        assert base_is_color("#112233")
        assert base_is_color("#11223344")
        assert base_is_color("chart.fg")
        assert not base_is_color(99)
        assert not base_is_color("#GGGGGG")

        spec = OutputSpec(
            "x",
            "X",
            kind="line",
            color="#2962FF",
            line_width=2,
            line_style="dashed",
            palette=("#00FF00", "#FF0000"),
            color_by="c",
            gradient=(0, 100),
            offset=-1,
            display="pane",
            precision=2,
            pane="price",
            track_price=True,
            text="hi",
            text_color="#FFFFFF",
        )
        assert spec.references() == ["c"]
        desc = spec.describe()
        assert desc["gradient"] == [0.0, 100.0]
        assert desc["palette"] == ["#00FF00", "#FF0000"]

        fill = OutputSpec("f", "F", kind="fill", between=("a", 50))
        assert fill.references() == ["a"]
        assert fill.describe()["between"] == ["a", 50]

        candle = OutputSpec("cd", "CD", kind="candle", candle=("o", "h", "l", "c"))
        assert candle.references() == ["o", "h", "l", "c"]

        arrow = OutputSpec("ar", "AR", kind="arrow", palette=("#00FF00", "#FF0000"), min_height=10, max_height=80)
        assert arrow.min_height == 10

        # Invalid OutputSpec combinations
        invalid_kwargs = [
            {"kind": "bogus"},
            {"color": "notcolor"},
            {"line_width": 0},
            {"line_width": True},
            {"line_style": "wavy"},
            {"palette": ("bad",)},
            {"palette": ("#111111", "#222222"), "gradient": (5, 5)},
            {"palette": ("#111111",), "gradient": (0, 1)},
            {"color_by": "other"},
            {"offset": True},
            {"offset": 1.5},
            {"display": "hidden"},
            {"precision": -1},
            {"precision": True},
            {"pane": "top"},
            {"shape": "star"},
            {"location": "middle"},
            {"size": "giant"},
            {"text": "x" * 41},
            {"text_color": "nope"},
            {"kind": "fill"},
            {"kind": "line", "between": ("a", "b")},
            {"kind": "candle"},
            {"kind": "line", "candle": ("o", "h", "l", "c")},
            {"min_height": 0},
            {"max_height": 2000},
            {"min_height": 50, "max_height": 10},
            {"kind": "arrow", "palette": ("#111111",)},
        ]
        for kw in invalid_kwargs:
            with pytest.raises(ValueError):
                OutputSpec("id", "lbl", **kw)

        lvl = Level(70, "OB", style="dotted", color="#FF0000", line_width=2)
        assert lvl.describe()["value"] == 70
        with pytest.raises(ValueError):
            Level(70, style="bad")
        with pytest.raises(ValueError):
            Level(70, color="bad")
        with pytest.raises(ValueError):
            Level(70, line_width=0)

    def test_bar_to_bar_iter_bars_and_helpers(self):
        b = Bar(pd.Timestamp("2024-01-02", tz="UTC"), 10.0, 14.0, 8.0, 12.0, 100.0)
        assert b.hl2 == 11.0
        assert b.hlc3 == pytest.approx((14 + 8 + 12) / 3)
        assert b.ohlc4 == pytest.approx((10 + 14 + 8 + 12) / 4)
        assert b.hlcc4 == pytest.approx((14 + 8 + 24) / 4)
        assert b.source("close") == 12.0
        with pytest.raises(InvalidIndicatorInputError):
            b.source("vwap")

        # to_bar idempotence & overrides
        assert to_bar(b) is b
        b2 = to_bar(b, time=1_700_000_000_000)
        assert b2.time == pd.Timestamp(1_700_000_000_000, unit="ms", tz="UTC")
        b_naive = to_bar({"time": "2024-01-02", "open": 1, "high": 2, "low": 1, "close": 2, "volume": "bad"})
        assert b_naive.time.tzinfo is not None and b_naive.volume is None
        b_nan_vol = to_bar(SimpleNamespace(t=None, o=1, h=2, l=1, c=2, v=float("nan")))
        assert b_nan_vol.time is None and b_nan_vol.volume is None
        with pytest.raises(ValueError, match="finite number"):
            to_bar({"o": None, "h": 2, "l": 1, "c": 2})

        # iter_bars on DataFrame without volume & with missing columns
        df_no_vol = _make_ohlcv(3, include_volume=False)
        bars = list(iter_bars(df_no_vol))
        assert len(bars) == 3 and all(bar.volume is None for bar in bars)
        with pytest.raises(ValueError, match="missing columns"):
            list(iter_bars(pd.DataFrame({"open": [1.0]})))

        # _copy_state fallback when unpicklable
        fn = lambda x: x  # noqa: E731
        unpicklable = {"fn": fn, "xs": [1, 2]}
        copied = _copy_state(unpicklable)
        assert copied["xs"] == [1, 2] and copied["xs"] is not unpicklable["xs"]

        # _clean
        assert _clean(None) is None
        assert _clean(np.float64(3.5)) == 3.5
        assert _clean(float("nan")) is None
        assert _clean(float("inf")) is None

    def test_indicator_lifecycle_rollback_drawings_errors_and_snapshots(self):
        class _DrawingProbe(Indicator):
            key = "probe"
            version = 1
            title = "Probe"
            inputs = [InputSpec("fail_at", "float", -1.0)]
            outputs = [
                OutputSpec("val", "Val"),
                OutputSpec("fill_close", "Fill", kind="fill", between=("val", "close")),
            ]
            levels = [Level(0.0, "Zero")]

            def init_state(self):
                return {"count": 0, "box_id": None}

            def step(self, state, bar):
                if bar.close == self.inputs["fail_at"]:
                    raise RuntimeError("boom")
                state["count"] += 1
                if state["box_id"] is None and bar.time is not None:
                    state["box_id"] = self.draw.box(bar.time, bar.high, bar.time, bar.low, text="B")
                elif state["box_id"] is not None and bar.time is not None:
                    self.draw.update(state["box_id"], x2=bar.time)
                return {"val": float(state["count"])}

        ind = _DrawingProbe()
        assert "Probe" in _DrawingProbe.describe()["title"]
        assert ind.current_levels()[0]["value"] == 0.0
        assert "_DrawingProbe" in repr(ind)
        assert ind.draw is ind._board

        t1 = pd.Timestamp("2024-01-02", tz="UTC")
        t2 = pd.Timestamp("2024-01-03", tz="UTC")

        # Forming bar does not commit state or drawings
        out_form = ind.update({"t": t1, "o": 1, "h": 2, "l": 1, "c": 1.5}, closed=False)
        assert out_form["val"] == 1.0
        assert ind.bars_seen == 0
        assert len(ind.drawings()) == 1
        assert len(ind.draw) == 0

        # Closed bar commits
        out_close = ind.update({"t": t1, "o": 1, "h": 2, "l": 1, "c": 1.5}, closed=True)
        assert out_close["val"] == 1.0
        assert ind.bars_seen == 1
        assert len(ind.drawings()) == 1

        # Out-of-order bar rejected
        with pytest.raises(ValueError, match="must be after"):
            ind.update({"t": t1, "o": 1, "h": 2, "l": 1, "c": 1.5}, closed=True)

        # Failing step leaves state intact
        ind_fail = _DrawingProbe(fail_at=99.0)
        ind_fail.update({"t": t1, "o": 1, "h": 2, "l": 1, "c": 1.5}, closed=True)
        with pytest.raises(RuntimeError, match="boom"):
            ind_fail.update({"t": t2, "o": 1, "h": 2, "l": 1, "c": 99.0}, closed=True)
        assert ind_fail.bars_seen == 1

        # Unknown input rejected
        with pytest.raises(InvalidIndicatorInputError):
            _DrawingProbe(nope=1)

        # Snapshot & restore
        snap = ind.snapshot()
        ind2 = _DrawingProbe()
        ind2.restore(snap)
        assert ind2.bars_seen == 1
        assert ind2.drawings() == ind.drawings()
        assert ind2.update({"t": t2, "o": 1, "h": 3, "l": 1, "c": 2.0}, closed=True)["val"] == 2.0

        # Snapshot mismatch checks
        with pytest.raises(ValueError, match="snapshot is for"):
            ind2.restore({**snap, "key": "other"})
        with pytest.raises(ValueError, match="snapshot is for"):
            ind2.restore({**snap, "version": 99})
        with pytest.raises(ValueError, match="inputs differ"):
            _DrawingProbe(fail_at=5.0).restore(snap)

        # compute leaves live instance untouched
        res = ind.compute([{"t": t1, "o": 1, "h": 2, "l": 1, "c": 1}, {"t": t2, "o": 1, "h": 2, "l": 1, "c": 2}])
        assert res["val"] == [1.0, 2.0]
        assert ind.bars_seen == 1

        # Base Indicator step raises NotImplementedError & check_outputs catches duplicates/bad refs
        base_ind = Indicator()
        assert base_ind.init_state() == {}
        with pytest.raises(NotImplementedError):
            base_ind.step({}, Bar(None, 1, 2, 1, 1, None))

        class _DupOutputs(Indicator):
            key = "dup"
            outputs = [OutputSpec("a", "A"), OutputSpec("a", "A2")]

        with pytest.raises(ValueError, match="duplicate output ids"):
            _DupOutputs.check_outputs()

        class _BadRef(Indicator):
            key = "badref"
            outputs = [OutputSpec("a", "A", palette=("#111111",), color_by="missing")]

        with pytest.raises(ValueError, match="unknown output"):
            _BadRef.check_outputs()


# ===========================================================================
# 4. builtin.py
# ===========================================================================


class TestBuiltinIndicators:
    def test_all_builtins_compute_stream_rollback_and_snapshot(self):
        df = _make_ohlcv(50, seed=11)
        bars = _bars_from_df(df)
        for cls in BUILTIN_INDICATORS:
            ind = cls()
            desc = cls.describe()
            assert desc["key"] == cls.key
            series = ind.compute(df)
            assert set(series.keys()) == {s.id for s in cls.outputs}
            assert all(len(v) == len(df) for v in series.values())

            # Stream with forming updates -> must equal compute()
            stream = cls()
            half = len(bars) // 2
            for bar in bars[:half]:
                stream.update(bar, closed=False)
                stream.update(bar, closed=True)
            snap = stream.snapshot()
            restored = cls()
            restored.restore(snap)
            for idx, bar in enumerate(bars[half:], start=half):
                out = restored.update(bar, closed=True)
                for oid, val in out.items():
                    expected = series[oid][idx]
                    if expected is None:
                        assert val is None
                    else:
                        assert val == pytest.approx(expected, rel=1e-12, abs=1e-12)

    def test_rsi_edge_cases_all_gains_and_all_losses(self):
        t0 = pd.Timestamp("2024-01-01", tz="UTC")
        up_bars = [Bar(t0 + pd.Timedelta(days=i), 10 + i, 11 + i, 9 + i, 10 + i, 100) for i in range(6)]
        down_bars = [Bar(t0 + pd.Timedelta(days=i), 50 - i, 51 - i, 49 - i, 50 - i, 100) for i in range(6)]

        rsi_up = RSIIndicator(length=3).compute(up_bars)["rsi"]
        assert rsi_up[:3] == [None, None, None]
        assert rsi_up[-1] == pytest.approx(100.0)

        rsi_down = RSIIndicator(length=3).compute(down_bars)["rsi"]
        assert rsi_down[-1] == pytest.approx(0.0)

    def test_stoch_flat_range_and_vwap_edge_cases(self):
        t0 = pd.Timestamp("2024-01-01 10:00", tz="UTC")
        flat_bars = [Bar(t0 + pd.Timedelta(hours=i), 10, 10, 10, 10, 100) for i in range(5)]
        stoch = StochasticIndicator(period_k=3, smooth_k=1, period_d=2).compute(flat_bars)
        assert all(v is None for v in stoch["k"])

        vwap = VWAPIndicator()
        with pytest.raises(ValueError, match="needs a bar time"):
            vwap.update(Bar(None, 10, 12, 8, 10, 100))

        # Day 1 with volume, None volume, and Day 2 reset
        v1 = vwap.update(Bar(pd.Timestamp("2024-01-02 10:00", tz="UTC"), 10, 12, 8, 10, 100))["vwap"]
        assert v1 == pytest.approx(10.0)
        v2 = vwap.update(Bar(pd.Timestamp("2024-01-02 11:00", tz="UTC"), 20, 22, 18, 20, None))["vwap"]
        assert v2 == pytest.approx(10.0)
        # New UTC day with zero volume -> None
        v3 = vwap.update(Bar(pd.Timestamp("2024-01-03 10:00", tz="UTC"), 30, 30, 30, 30, 0.0))["vwap"]
        assert v3 is None
        v4 = vwap.update(Bar(pd.Timestamp("2024-01-03 11:00", tz="UTC"), 30, 33, 27, 30, 50.0))["vwap"]
        assert v4 == pytest.approx(30.0)

    def test_supertrend_flips_and_signals_toggle(self):
        # Construct sharp rally then crash to force both flips (down->up and up->down)
        t0 = pd.Timestamp("2024-01-01", tz="UTC")
        prices = [100, 100, 100, 100, 105, 115, 130, 145, 150, 148, 130, 105, 85, 70]
        bars = [
            Bar(t0 + pd.Timedelta(days=i), p, p + 1.0, p - 1.0, p, 1000.0)
            for i, p in enumerate(prices)
        ]
        out_on = SupertrendIndicator(length=3, factor=1.0, signals=True).compute(bars)
        assert any(v == 1.0 for v in out_on["buy"])
        assert any(v == 1.0 for v in out_on["sell"])
        assert any(v is not None for v in out_on["uptrend"])
        assert any(v is not None for v in out_on["downtrend"])

        out_off = SupertrendIndicator(length=3, factor=1.0, signals=False).compute(bars)
        assert all(v is None for v in out_off["buy"])
        assert all(v is None for v in out_off["sell"])


# ===========================================================================
# 5. execution.py
# ===========================================================================


class TestExecution:
    def test_executor_lifecycle_and_context_manager(self):
        default_exec = get_indicator_executor()
        assert isinstance(default_exec, InProcessExecutor)
        assert default_exec.name == "in_process"
        default_exec.close()

        prepared_calls = []

        class _TagExecutor(IndicatorExecutor):
            name = "tagger"

            def prepare(self, indicator):
                prepared_calls.append(indicator.key)
                return super().prepare(indicator)

        tagger = _TagExecutor()
        ind = SMAIndicator(length=5)
        assert prepare_indicator(ind, tagger) is ind
        assert prepared_calls == ["sma"]

        with use_indicator_executor(tagger) as active:
            assert active is tagger
            assert get_indicator_executor() is tagger
            prepare_indicator(EMAIndicator(length=5))
        assert get_indicator_executor() is default_exec
        assert prepared_calls == ["sma", "ema"]

        # Restores even on exception
        with pytest.raises(RuntimeError):
            with use_indicator_executor(tagger):
                raise RuntimeError("inside")
        assert get_indicator_executor() is default_exec

        # set_indicator_executor(None) restores default; bad executor raises TypeError
        prev = set_indicator_executor(tagger)
        assert prev is default_exec
        assert set_indicator_executor(None) is tagger
        assert get_indicator_executor() is default_exec
        with pytest.raises(TypeError, match="prepare"):
            set_indicator_executor(object())  # type: ignore[arg-type]


# ===========================================================================
# 6. indicator_registry.py
# ===========================================================================


class TestIndicatorRegistry:
    def test_registry_register_get_create_list_unregister_and_errors(self):
        reg = IndicatorRegistry()

        class _V1(Indicator):
            key = "demo_ind"
            version = 1
            title = "Demo"
            outputs = [OutputSpec("y", "Y")]

            def step(self, state, bar):
                return {"y": bar.close}

        class _V2(Indicator):
            key = "demo_ind"
            version = 2
            title = "Demo v2"
            outputs = [OutputSpec("y", "Y")]

            def step(self, state, bar):
                return {"y": bar.close * 2}

        class _V1Conflict(Indicator):
            key = "demo_ind"
            version = 1
            outputs = [OutputSpec("y", "Y")]

            def step(self, state, bar):
                return {"y": 0.0}

        # Invalid registrations
        with pytest.raises(TypeError):
            reg.register(object)
        with pytest.raises(TypeError):
            reg.register("not_a_class")  # type: ignore[arg-type]

        class _NoKey(Indicator):
            key = ""
            outputs = [OutputSpec("y", "Y")]

        class _BadVersion(Indicator):
            key = "bv"
            version = 0
            outputs = [OutputSpec("y", "Y")]

        class _BoolVersion(Indicator):
            key = "bv2"
            version = True  # type: ignore[assignment]
            outputs = [OutputSpec("y", "Y")]

        class _NoOutputs(Indicator):
            key = "noout"
            version = 1
            outputs = []

        for bad_cls in (_NoKey, _BadVersion, _BoolVersion, _NoOutputs):
            with pytest.raises(ValueError):
                reg.register(bad_cls)

        assert reg.register(_V1) is _V1
        # Idempotent re-register of identical class
        assert reg.register(_V1) is _V1
        # Conflicting class at same version fails
        with pytest.raises(ValueError, match="immutable"):
            reg.register(_V1Conflict)

        reg.register(_V2)
        assert "demo_ind" in reg
        assert reg.get("demo_ind") is _V2
        assert reg.get("demo_ind", 1) is _V1
        assert isinstance(reg.create("demo_ind", 1), _V1)

        assert len(reg.list(all_versions=False)) == 1
        assert reg.list(all_versions=False)[0]["version"] == 2
        assert [d["version"] for d in reg.list(all_versions=True)] == [1, 2]

        with pytest.raises(UnknownIndicatorError):
            reg.get("missing")
        with pytest.raises(UnknownIndicatorVersionError):
            reg.get("demo_ind", 99)

        # Unregister one version, unknown version, last version, all versions
        with pytest.raises(UnknownIndicatorError):
            reg.unregister("missing")
        with pytest.raises(UnknownIndicatorVersionError):
            reg.unregister("demo_ind", 99)

        reg.unregister("demo_ind", 1)
        assert reg.get("demo_ind") is _V2
        reg.unregister("demo_ind", 2)
        assert "demo_ind" not in reg

        reg.register(_V1)
        reg.register(_V2)
        reg.unregister("demo_ind")
        assert "demo_ind" not in reg

    def test_global_registry_builtins_and_decorator(self):
        assert "rsi" in global_registry
        assert "supertrend" in global_registry

        @global_register
        class _TempGlobal(Indicator):
            key = "_cov_temp_global_ind"
            version = 1
            outputs = [OutputSpec("x", "X")]

            def step(self, state, bar):
                return {"x": bar.close}

        try:
            assert global_registry.get("_cov_temp_global_ind") is _TempGlobal
        finally:
            global_registry.unregister("_cov_temp_global_ind")


# ===========================================================================
# 7. runner.py
# ===========================================================================


class TestIndicatorRunner:
    def test_runner_full_lifecycle_history_forming_replay_and_drawings(self):
        df = _make_ohlcv(12, seed=21)
        calls = []

        class _FakeSource:
            def get_historical_prices(self, asset, length, **kwargs):
                calls.append((asset, length, kwargs))
                return SimpleNamespace(df=df.iloc[:length])

        class _NoDrawingsProxy:
            def __init__(self, inner):
                self._inner = inner
                self.key = inner.key
                self.version = inner.version
                self.inputs = inner.inputs
                self.outputs = inner.outputs

            def update(self, bar, closed=True):
                return self._inner.update(bar, closed=closed)

            def reset(self, inputs=None):
                return self._inner.reset(inputs)

            def describe(self, inputs=None):
                return self._inner.describe(inputs)

        class _ProxyExec(IndicatorExecutor):
            def prepare(self, indicator):
                return _NoDrawingsProxy(indicator)

        asset = Asset("AAPL")
        quote = Asset("USD")
        runner = IndicatorRunner(_FakeSource(), asset, quote=quote, timestep="minute", max_bars=20)
        sma_id = runner.add("sma", length=3, instance_id="my_sma")
        assert sma_id == "my_sma"
        assert runner.instance_ids == ["my_sma"]
        assert isinstance(runner.instance("my_sma"), SMAIndicator)

        with pytest.raises(ValueError, match="already exists"):
            runner.add("sma", length=3, instance_id="my_sma")

        # Load with last_bar_closed=False
        snap = runner.load_history(6, last_bar_closed=False)
        assert calls[-1][2]["quote"] == quote
        assert len(snap["bars"]) == 5
        assert "forming" in snap
        assert snap["forming"]["indicators"]["my_sma"]["sma"] is not None

        # Add indicator AFTER history loaded -> replays kept 5 bars
        ema_id = runner.add(EMAIndicator(length=3))
        assert len(runner.outputs(ema_id)["ema"]) == 5

        # Forming on_bar does not append; closed on_bar appends
        next_bar = to_bar(df.iloc[6].to_dict(), time=df.index[6])
        forming_out = runner.on_bar(next_bar, closed=False)
        assert len(runner.outputs(sma_id)["sma"]) == 5
        assert forming_out[sma_id]["sma"] is not None
        closed_out = runner.on_bar(next_bar, closed=True)
        assert len(runner.outputs(sma_id)["sma"]) == 6
        assert closed_out[sma_id]["sma"] == pytest.approx(forming_out[sma_id]["sma"])

        # Drawings & remove
        assert runner.drawings(sma_id) == []
        runner.remove(ema_id)
        assert runner.instance_ids == [sma_id]

        # None result from data source + proxy without drawings()
        class _NoneSource:
            def get_historical_prices(self, asset, length, **kwargs):
                return None

        r2 = IndicatorRunner(_NoneSource(), asset, executor=_ProxyExec())
        pid = r2.add("sma", length=2)
        s2 = r2.load_history(5)
        assert s2["bars"] == []
        assert r2.drawings(pid) == []
        # Bar with time=None serializes cleanly in _bar_dict
        r2.on_bar({"o": 1, "h": 2, "l": 1, "c": 2}, closed=True)
        assert r2.snapshot()["bars"][0]["t"] is None


# ===========================================================================
# 8. indicators.py
# ===========================================================================


class TestIndicatorsAccessor:
    def test_indicator_values_and_row_spelling_and_warnings(self, caplog):
        series = pd.Series({"BBL_20_2.0": 95.0, "BBM-20 2.0": 100.0, "BBU_20_2.0": 105.0})
        row = IndicatorRow(series)

        assert row.BBL_20_2_0 == 95.0
        assert row["BBL_20_2.0"] == 95.0
        assert row["BBL_20_2_0"] == 95.0
        assert row["BBM_20_2_0"] == 100.0
        assert "BBL_20_2_0" in row
        assert "MISSING" not in row
        assert row.get("BBU_20_2_0") == 105.0
        assert row.get("NOPE", -1) == -1
        assert "IndicatorRow(" in repr(row)

        with caplog.at_level(logging.WARNING):
            assert row.get("NOPE") is None
        assert "does not exist" in caplog.text

        with pytest.raises(AttributeError):
            _ = row.NOPE
        with pytest.raises(AttributeError):
            _ = row.__not_a_dunder__
        with pytest.raises(KeyError):
            _ = row["NOPE"]

        as_d = row.as_dict()
        assert isinstance(as_d, IndicatorValues)
        assert as_d["BBL_20_2_0"] == 95.0
        assert "BBL_20_2_0" in as_d
        assert "NOPE" not in as_d
        assert as_d.get("NOPE", 42) == 42
        with pytest.raises(KeyError):
            _ = as_d["NOPE"]

    def test_builtin_dispatch_fast_sma_custom_fibonacci_and_causal_checks(self):
        df = _make_ohlcv(40, seed=3)
        asset = Asset("SPY")
        strat = _DummyStrategy(df.index[25], df)
        inds = Indicators(strat)

        # Private / unknown attribute
        with pytest.raises(AttributeError):
            _ = inds._nope
        with pytest.raises(AttributeError, match="no indicator named"):
            _ = inds.not_a_real_ta_indicator

        # Fast SMA path + offset + warmup None + non-fast fallback (extra kwarg)
        sma5 = inds.sma(asset, length=5)
        expected_sma5 = float(df["close"].iloc[21:26].mean())
        assert sma5 == pytest.approx(expected_sma5)
        sma5_fallback = inds.sma(asset, length=5, talib=False)
        assert sma5_fallback == pytest.approx(expected_sma5)
        sma5_off = inds.sma(asset, length=5, offset=2)
        assert sma5_off == pytest.approx(float(df["close"].iloc[19:24].mean()))
        assert inds.sma(asset, length=100) is None
        # Plain string asset key (no .symbol)
        assert inds.sma("SPY", length=5) == pytest.approx(expected_sma5)
        # Missing volume column in df hits `_compute` column check
        no_vol_inds = Indicators(_DummyStrategy(df.index[25], df.drop(columns=["volume"])))
        assert np.isfinite(no_vol_inds.ema(asset, length=5))

        # Multi-column ta indicator returns IndicatorRow
        bb = inds.bbands(asset, length=5, std=2)
        assert isinstance(bb, IndicatorRow)
        assert bb.BBM_5_2_0 == pytest.approx(expected_sma5)

        # dpo & ichimoku force lookahead=False
        dpo_val = inds.dpo(asset, length=5)
        assert dpo_val is not None

        # Causal parameter guards
        for bad_kw in (
            {"offset": -1},
            {"offset": 1.5},
            {"offset": "bad"},
            {"center": True},
            {"lookahead": True},
        ):
            with pytest.raises(ValueError, match="Only causal indicators"):
                inds.sma(asset, length=5, **bad_kw)

        # Custom indicator (receives copy, works for Series, DataFrame, scalar)
        with pytest.raises(TypeError, match="callable"):
            inds.custom("bad", 123, asset)  # type: ignore[arg-type]

        def _mutating_series(frame, mult=1.0, tags=None):
            frame["close"] = frame["close"] * 0  # must not mutate provider df
            return pd.Series(np.arange(len(frame), dtype=float) * mult, index=frame.index)

        val = inds.custom("seq", _mutating_series, asset, mult=2.0, tags=["unhashable"])
        assert val == pytest.approx(25 * 2.0)
        assert float(df["close"].iloc[0]) > 0.0
        # Cache hit on identical data
        assert inds.custom("seq", _mutating_series, asset, mult=2.0, tags=["unhashable"]) == pytest.approx(50.0)
        assert inds.cache_size >= 1

        # Custom returning scalar directly
        assert inds.custom("scalar_fn", lambda frame: 777.0, asset) == 777.0
        # Custom returning empty Series / empty DataFrame
        assert np.isnan(inds.custom("empty_s", lambda frame: pd.Series(dtype=float), asset))
        assert inds.custom("empty_df", lambda frame: pd.DataFrame(), asset) is None

        # Fibonacci up, down, length, and errors
        fib_up = inds.fibonacci(asset, direction="up", length=10)
        assert fib_up.retracement_0 == pytest.approx(fib_up.high)
        assert fib_up.retracement_1 == pytest.approx(fib_up.low)
        fib_dn = inds.fibonacci(asset, direction="down", length=10)
        assert fib_dn.retracement_0 == pytest.approx(fib_dn.low)
        assert fib_dn.retracement_1 == pytest.approx(fib_dn.high)
        assert inds.fibonacci(asset, length=100) is None

        with pytest.raises(ValueError, match="direction"):
            inds.fibonacci(asset, direction="sideways")
        with pytest.raises(ValueError, match="direction"):
            inds.fibonacci(asset, extra=1)
        with pytest.raises(ValueError, match="positive integer"):
            inds.fibonacci(asset, length=0)
        with pytest.raises(ValueError, match="positive integer"):
            inds.fibonacci(asset, length=True)

        # Fibonacci malformed data checks
        bad_df = pd.DataFrame({"close": [1.0, 2.0]}, index=df.index[:2])
        with pytest.raises(ValueError, match="high and low"):
            Indicators._fibonacci_range(bad_df)
        crossed_df = pd.DataFrame({"high": [10.0], "low": [12.0]}, index=df.index[:1])
        with pytest.raises(ValueError, match="non-crossed"):
            Indicators._fibonacci_range(crossed_df)

        # Invalidate specific asset vs all (note: "SPY" string key differs from Asset("SPY"))
        inds.invalidate(Asset("OTHER"))
        assert inds.cache_size >= 2
        inds.invalidate(asset)
        assert inds.cache_size == 1
        inds.invalidate()
        assert inds.cache_size == 0

    def test_fast_sma_fallback_branches(self):
        idx = pd.date_range("2024-01-01", periods=5, freq="1D", tz="UTC")
        df = pd.DataFrame({"close": [1.0, 2.0, 3.0, 4.0, 5.0]}, index=idx)
        assert Indicators._fast_sma(df, {"length": 3, "extra": 1}) == (False, None)
        assert Indicators._fast_sma(df, {"length": True}) == (False, None)
        assert Indicators._fast_sma(df, {"length": 3, "offset": -1}) == (False, None)
        assert Indicators._fast_sma(pd.DataFrame({"open": [1.0]}, index=idx[:1]), {"length": 1}) == (False, None)
        assert Indicators._fast_sma(pd.DataFrame({"close": ["a", "b"]}, index=idx[:2]), {"length": 2}) == (False, None)
        df_nan = pd.DataFrame({"close": [1.0, np.nan, 3.0]}, index=idx[:3])
        assert Indicators._fast_sma(df_nan, {"length": 3}) == (False, None)
        df_inf = pd.DataFrame({"close": [1.0, np.inf, 3.0]}, index=idx[:3])
        assert Indicators._fast_sma(df_inf, {"length": 3}) == (True, None)

    def test_calculate_and_calculate_window_and_index_errors(self):
        df = _make_ohlcv(30, seed=5)
        asset = Asset("QQQ")
        strat = _DummyStrategy(df.index[20], df)
        inds = Indicators(strat)

        assert inds.calculate(asset, "sma", parameters={"length": 5}) == pytest.approx(
            float(df["close"].iloc[16:21].mean())
        )
        assert inds.calculate(asset, "fibonacci", parameters={"direction": "up"}) is not None
        with pytest.raises(ValueError, match="Unknown indicator"):
            inds.calculate(asset, "_private")
        with pytest.raises(ValueError, match="Unknown indicator"):
            inds.calculate(asset, "nonexistent_xyz")

        # Window calculations
        win_val = inds.calculate_window(
            asset,
            "sma",
            start=df.index[10],
            end=df.index[15],
            parameters={"length": 3},
        )
        assert win_val == pytest.approx(float(df["close"].iloc[13:16].mean()))

        # Empty window -> None
        assert inds.calculate_window(
            asset,
            "sma",
            start=pd.Timestamp("2020-01-01", tz="UTC"),
            end=pd.Timestamp("2020-01-05", tz="UTC"),
            parameters={"length": 3},
        ) is None

        # Invalid window bounds & unknown window indicator
        with pytest.raises(ValueError, match="zoned start"):
            inds.validate_window("2024-01-02", "2024-01-05")
        with pytest.raises(ValueError, match="zoned start"):
            inds.validate_window(df.index[15], df.index[10])
        with pytest.raises(ValueError, match="zoned start"):
            inds.validate_window(df.index[10], df.index[25])  # after strategy now
        with pytest.raises(ValueError, match="Unknown window indicator"):
            inds.calculate_window(asset, "bogus", start=df.index[1], end=df.index[5])

        # Naive history df fails window check:
        # 1) calculate_window with aware now + naive df raises TypeError in _position_at
        # 2) _dispatch with naive now + naive df reaches the explicit ValueError check
        naive_df = _make_ohlcv(10, tz=None)
        strat_naive_aware = _DummyStrategy(df.index[9], naive_df)
        with pytest.raises(TypeError):
            Indicators(strat_naive_aware).calculate_window(asset, "sma", start=df.index[1], end=df.index[5])
        strat_naive = _DummyStrategy(naive_df.index[9], naive_df)
        with pytest.raises(ValueError, match="timezone-aware"):
            Indicators(strat_naive)._dispatch(
                asset, "day", "sma", {"length": 3}, None, window=(df.index[1], df.index[5])
            )

        # Duplicate / non-monotonic index rejected
        dup_df = pd.concat([df.iloc[:3], df.iloc[:1]])
        with pytest.raises(ValueError, match="unique, increasing"):
            Indicators(_DummyStrategy(df.index[3], dup_df)).sma(asset, length=2)

        # Empty / None history returns None
        assert Indicators(_DummyStrategy(df.index[5], None)).sma(asset, length=5) is None
        assert Indicators(_DummyStrategy(df.index[5], df.iloc[:0])).sma(asset, length=5) is None

    def test_get_v2_streaming_rewind_and_compute_history_fast_path(self):
        df = _make_ohlcv(20, seed=9)
        asset = Asset("MSFT")
        strat = _DummyStrategy(df.index[0] - pd.Timedelta(days=1), df, is_backtesting=True)
        inds = Indicators(strat)

        # Before first bar -> None
        assert inds.get("sma", asset, length=3) is None

        # Advance bar by bar + repeat call on same bar (count == end branch)
        strat.set_datetime(df.index[2])
        out2 = inds.get("sma", asset, length=3)
        assert out2["sma"] == pytest.approx(float(df["close"].iloc[:3].mean()))
        assert inds.get("sma", asset, length=3) == out2

        strat.set_datetime(df.index[4])
        out4 = inds.get("sma", asset, length=3)
        assert out4["sma"] == pytest.approx(float(df["close"].iloc[2:5].mean()))

        # Rewind -> rebuilds cleanly
        strat.set_datetime(df.index[2])
        assert inds.get("sma", asset, length=3)["sma"] == pytest.approx(out2["sma"])

        # Invalidate single asset & empty df / bad index
        inds.invalidate(asset)
        assert inds._streams == {}
        assert Indicators(_DummyStrategy(df.index[5], None)).get("sma", asset, length=3) is None
        dup_df = pd.concat([df.iloc[:2], df.iloc[:1]])
        with pytest.raises(ValueError, match="unique, increasing"):
            Indicators(_DummyStrategy(df.index[2], dup_df)).get("sma", asset, length=2)

        # Executor with compute_history fast path
        compute_calls = []

        class _BatchProxy:
            def __init__(self, inner, bad_len=False):
                self._inner = inner
                self.key = inner.key
                self.version = inner.version
                self.inputs = inner.inputs
                self.outputs = inner.outputs
                self._bad_len = bad_len

            def compute_history(self, bars_df):
                compute_calls.append(len(bars_df))
                if self._bad_len:
                    return {"sma": [1.0]}
                return self._inner.compute(bars_df)

        class _BatchExec(IndicatorExecutor):
            def __init__(self, bad_len=False):
                self._bad_len = bad_len

            def prepare(self, indicator):
                return _BatchProxy(indicator, bad_len=self._bad_len)

        with use_indicator_executor(_BatchExec()):
            strat.set_datetime(df.index[5])
            v5 = inds.get("sma", asset, length=3)
            strat.set_datetime(df.index[8])
            v8 = inds.get("sma", asset, length=3)
            assert v5["sma"] == pytest.approx(float(df["close"].iloc[3:6].mean()))
            assert v8["sma"] == pytest.approx(float(df["close"].iloc[6:9].mean()))
            assert len(compute_calls) == 1  # computed once for whole series!

            # Mutate last close -> fingerprint changes -> recomputes
            df2 = df.copy()
            df2.iloc[-1, df2.columns.get_loc("close")] += 1.0
            strat._df = df2
            inds.get("sma", asset, length=3)
            assert len(compute_calls) == 2

        # Wrong length from compute_history raises ValueError
        inds.invalidate()
        with use_indicator_executor(_BatchExec(bad_len=True)):
            with pytest.raises(ValueError, match="one value per row"):
                inds.get("sma", asset, length=3)

    def test_backtest_data_store_whole_series_and_record_consumed_input(self):
        df = _make_ohlcv(560, seed=13)
        asset = Asset("NVDA")
        quote = Asset("USD")
        data_obj = Data(asset, df.copy(), timestep="day", quote=quote)

        recorded = []

        class _StoreSource:
            def __init__(self, store):
                self._data_store = store

            def find_asset_in_data_store(self, a, timestep=None):
                if timestep == "minute":
                    raise TypeError("legacy 1-arg signature")
                for k in self._data_store:
                    if isinstance(k, tuple) and k[0] == a:
                        return k
                    if k == a:
                        return k
                return None

            def record_indicator_input(self, **kwargs):
                recorded.append(kwargs)

        store = {(asset, quote): data_obj, "ignored": "not_data"}
        source = _StoreSource(store)
        option_recorded = []
        option_source = SimpleNamespace(record_indicator_input=lambda **kw: option_recorded.append(kw))
        broker = SimpleNamespace(data_source=source, option_source=option_source)

        strat = _DummyStrategy(df.index[550], df=None, is_backtesting=True, broker=broker, use_prefetch=True)
        strat._sanitize_user_asset = lambda a: a
        strat.crypto_assets_to_tuple = lambda a, q: a
        inds = Indicators(strat)
        inds._fallback_length = 500

        # Prefix whole-series path (Series output: ema, and DataFrame output: macd)
        # Pass quote via calculate() so quote stays out of pandas-ta kwargs.
        ema_val = inds.calculate(asset, "ema", timestep="day", parameters={"length": 14, "adjust": False}, quote=quote)
        assert np.isfinite(ema_val)
        assert len(inds._whole_series) == 1
        assert len(recorded) >= 1

        # Second indicator on same bar hits _bar_slice_cache & _store_df_cache
        macd_row = inds.calculate(
            asset, "macd", timestep="day", parameters={"fast": 12, "slow": 26, "signal": 9}, quote=quote
        )
        assert isinstance(macd_row, IndicatorRow)
        assert len(inds._whole_series) == 2

        # Second call at a different bar reuses whole-series cache
        strat.set_datetime(df.index[551])
        ema_next = inds.calculate(asset, "ema", timestep="day", parameters={"length": 14, "adjust": False}, quote=quote)
        assert np.isfinite(ema_next)

        # Invalidate specific asset clears _whole_series entries for that asset
        inds.invalidate(asset)
        assert inds._whole_series == {}

        # Whole-series rejection branches (offset/fillna, non-finite setting, short prefix)
        located = (df, 550)
        assert inds._whole_series_value(("k",), "ema", {"length": 14, "offset": 1}, located, df.iloc[:551]) == (False, None)
        assert inds._whole_series_value(("k",), "ema", {"length": float("inf")}, located, df.iloc[:551]) == (False, None)
        assert inds._whole_series_value(("k",), "ema", {"length": 14}, (df, 10), df.iloc[:11]) == (False, None)
        # Non-zero start with window-stable indicator: valid when end >= 500 and >= 4*max+100
        ok_win, win_val = inds._whole_series_value(
            ("kw",), "ema", {"length": 14, "mamode": None}, (df, 550), df.iloc[51:551]
        )
        assert ok_win and np.isfinite(win_val)
        # Truncated window still near warmup of a long setting
        assert inds._whole_series_value(
            ("kw2",), "ema", {"length": 120}, (df, 550), df.iloc[51:551]
        ) == (False, None)
        # Non-window-stable with non-zero start
        assert inds._whole_series_value(
            ("kw3",), "obv", {}, (df, 550), df.iloc[51:551]
        ) == (False, None)
        # _compute returning non-matching result disables whole-series caching gracefully
        orig_compute = inds._compute
        inds._compute = lambda *a, **kw: pd.Series([1.0])
        try:
            assert inds._whole_series_value(("bad_res",), "ema", {"length": 14}, (df, 550), df.iloc[:551]) == (False, None)
        finally:
            inds._compute = orig_compute

        # _stored_backtest_series edge cases:
        # missing close, mismatched values, NaN equality, nested tuple key, non-unique columns fallback
        assert inds._stored_backtest_series(asset, df.drop(columns=["close"]).iloc[:5]) is None
        modified_obs = df.iloc[:20].copy()
        modified_obs.iloc[-1, modified_obs.columns.get_loc("close")] += 999.0
        assert inds._stored_backtest_series(asset, modified_obs, quote=quote) is None
        assert inds._stored_backtest_series(asset, df.iloc[:20], quote=Asset("EUR")) is None

        # Nested tuple key ((asset, quote), "day") & duplicate column fallback in _stored_backtest_series / _whole_series_value
        df_dup_col = pd.concat([df.iloc[:60], df.iloc[:60][["volume"]]], axis=1)
        dup_asset = Asset("DUP")
        dup_store = {((dup_asset, quote), "day"): Data(dup_asset, df_dup_col, timestep="day", quote=quote)}
        dup_strat = _DummyStrategy(
            df.index[55], df=None, is_backtesting=True, broker=SimpleNamespace(data_source=SimpleNamespace(_data_store=dup_store))
        )
        dup_inds = Indicators(dup_strat)
        loc_dup = dup_inds._stored_backtest_series(dup_asset, df_dup_col.iloc[:56], quote=quote)
        assert loc_dup is not None and loc_dup[1] == 55
        ok_dup, val_dup = dup_inds._whole_series_value(("dup",), "ema", {"length": 10}, loc_dup, df_dup_col.iloc[:56])
        assert ok_dup and np.isfinite(val_dup)

        # Option asset routes recording to option_source
        opt = Asset("NVDA", asset_type="option", expiration=datetime(2025, 1, 17).date(), strike=100.0, right="call")
        inds._record_consumed_input(opt, "day", df.iloc[:5])
        assert len(option_recorded) == 1

        # Bare (non-Data) object in _data_store + _find_in_store error fallbacks + required_length prefetch
        bare_asset = Asset("BARE")
        class _QuirkyStoreSource:
            def __init__(self, store, mode="typeerror"):
                self._data_store = store
                self._mode = mode

            def find_asset_in_data_store(self, a, timestep=None):
                if self._mode == "typeerror" and timestep is not None:
                    raise TypeError("1-arg only")
                if self._mode == "typeerror_always":
                    raise TypeError("broken")
                if self._mode == "runtime":
                    raise RuntimeError("boom")
                return None

        bare_store = {
            ((bare_asset, quote), "day"): SimpleNamespace(df=df.iloc[:10], timestep="day"),
            Asset("EMPTY"): SimpleNamespace(df=df.iloc[:0], timestep="day"),
        }
        for mode in ("typeerror", "typeerror_always", "runtime"):
            q_src = _QuirkyStoreSource(bare_store, mode=mode)
            q_strat = _DummyStrategy(df.index[8], df=df.iloc[:10], broker=SimpleNamespace(data_source=q_src))
            q_inds = Indicators(q_strat)
            assert q_inds.calculate(bare_asset, "sma", timestep="day", parameters={"length": 3}, quote=quote) == pytest.approx(
                float(df["close"].iloc[6:9].mean())
            )
            # Requesting minute timestep does not match stored day timestep -> falls back to prefetch
            q_inds.calculate(bare_asset, "sma", timestep="minute", parameters={"length": 3}, quote=quote, exchange="NYSE")
            # Empty DataFrame in store returns None from _read_store_df
            assert q_inds._read_store_df(q_src, Asset("EMPTY"), "day") is None

        # Prefetch populates store so _full_history re-reads it from store (line 804)
        lazy_asset = Asset("LAZY")
        lazy_store = {}
        lazy_src = SimpleNamespace(_data_store=lazy_store)
        class _PopulatingStrat(_DummyStrategy):
            def get_historical_prices(self, a, **kwargs):
                lazy_store[a] = SimpleNamespace(df=df.iloc[:15], timestep="day")
                return None

        pop_inds = Indicators(_PopulatingStrat(df.index[10], broker=SimpleNamespace(data_source=lazy_src)))
        # First call with required_length > store len triggers prefetch and reads newly populated store
        assert pop_inds.sma(lazy_asset, length=5) == pytest.approx(float(df["close"].iloc[6:11].mean()))
        # Second call with required_length > visible bars (11 < 12) triggers prefetch again
        assert pop_inds.sma(lazy_asset, length=12) is None

        # Prefetch exception handled gracefully
        class _FailStrat(_DummyStrategy):
            def get_historical_prices(self, asset, **kwargs):
                raise RuntimeError("network down")

        assert Indicators(_FailStrat(df.index[5])).sma(Asset("FAIL"), length=3) is None

    def test_position_at_type_error_fallback_and_latest_helpers(self):
        idx = pd.Index(["2024-01-01", "2024-01-02", "2024-01-03"])
        assert Indicators._position_at(idx, "2024-01-02") == 1

        class _FallbackIndex:
            def searchsorted(self, value, side="right"):
                raise TypeError("unsupported")

            def get_indexer(self, values, method="pad"):
                return np.array([2])

        assert Indicators._position_at(_FallbackIndex(), "x") == 2

        s = pd.Series([10.0, 20.0], index=pd.date_range("2024-01-02", periods=2, freq="1D", tz="UTC"))
        before = pd.Timestamp("2024-01-01", tz="UTC")
        assert np.isnan(Indicators._latest_scalar(s, before))
        assert Indicators._latest_row(s.to_frame("v"), before) is None
