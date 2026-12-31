import contextlib
import html
import json
import math
import os
import re
import webbrowser
from datetime import datetime
from decimal import Decimal, InvalidOperation

import pandas as pd
import numpy as np
import pytz
from lumibot._lazy_imports import LazyModule, lazy_class

from ..constants import LUMIBOT_DEFAULT_TIMEZONE
from lumibot.tools import to_datetime_aware

go = LazyModule("plotly.graph_objects")
qs = LazyModule("quantstats_lumi")
yh = lazy_class("lumibot.tools.yahoo_helper", "YahooHelper")


def _plotly_x_values(index):
    """Time labels for a plotly trace, encoded once.

    plotly stores a timezone-aware time index as an object array of Timestamps and deep-copies
    it for every trace, which dominated trades.html on long minute backtests. This returns the
    exact strings plotly would write, made by plotly's own encoder, as a numpy string array, so
    the HTML is the same and the copies are cheap. Falls back to the index if plotly changes.
    """
    try:
        import plotly.io as pio
        from _plotly_utils.basevalidators import copy_to_readonly_numpy_array

        encoded = json.loads(pio.json.to_json_plotly(copy_to_readonly_numpy_array(index)))
        if not isinstance(encoded, list) or len(encoded) != len(index):
            return index
        if not all(isinstance(value, str) for value in encoded):
            return index
        return np.array(encoded)
    except Exception:
        return index


def make_subplots(*args, **kwargs):
    from plotly.subplots import make_subplots as implementation

    return implementation(*args, **kwargs)

from lumibot.tools.lumibot_logger import get_logger
from lumibot.tools.parquet_utils import (
    coerce_object_columns_to_json_strings,
    is_parquet_required,
    write_parquet_with_logging,
)

logger = get_logger(__name__)

_TRUE_ENV_VALUES = {"1", "true", "yes", "on"}
_FALSE_ENV_VALUES = {"0", "false", "no", "off"}


def _coerce_datetime_index_to_utc_naive(obj):
    """Return a copy with a comparable UTC-naive DatetimeIndex."""
    if obj is None:
        return None

    result = obj.copy()
    idx = pd.to_datetime(result.index, utc=True, errors="coerce")
    result.index = idx.tz_localize(None)
    return result


def _coerce_datetime_column_to_utc_naive(df: pd.DataFrame, column: str = "datetime") -> pd.DataFrame:
    """Return a copy with mixed timezone datetimes normalized for sorting/export."""
    result = df.copy()
    if column in result.columns:
        result[column] = pd.to_datetime(result[column], utc=True, errors="coerce").dt.tz_localize(None)
    return result

TERMINAL_TRADE_STATUSES_FOR_MARKERS = {
    "fill",
    "filled",
    "partial_fill",
    "cash_settled",
    "assigned",
    "assignment",
    "exercise",
    "exercised",
    "expired",
    "expire",
}

TRADE_EXPORT_COLUMNS = [
    "time",
    "side",
    "status",
    "filled_quantity",
    "symbol",
    "asset.asset_type",
    "asset.right",
    "asset.strike",
    "asset.expiration",
    "price",
    "type",
    "asset.multiplier",
    "trade_cost",
    "trade_slippage",
    "event_kind",
    "event_id",
    "cash_event_type",
    "cash_event_amount",
    "cash_event_currency",
    "cash_event_description",
    "cash_event_direction",
    "cash_event_reason",
    "is_external_cash_flow",
    "cash_event_raw_type",
    "cash_event_raw_subtype",
    "cash_event_broker_name",
    "cash_event_broker_event_id",
]

CASH_EVENT_MARKER_STYLES = {
    "deposit": {"label": "Deposit", "color": "#2ca02c", "symbol": "circle"},
    "withdrawal": {"label": "Withdrawal", "color": "#d62728", "symbol": "circle-open"},
    "financing_credit": {"label": "Financing Credit", "color": "#1f77b4", "symbol": "diamond"},
    "financing_debit": {"label": "Financing Debit", "color": "#ff7f0e", "symbol": "diamond-open"},
    "dividend": {"label": "Dividend", "color": "#17becf", "symbol": "star"},
    "interest": {"label": "Interest", "color": "#2ca02c", "symbol": "diamond"},
    "fee": {"label": "Fee", "color": "#d62728", "symbol": "x"},
    "tax": {"label": "Tax", "color": "#8c564b", "symbol": "x-open"},
    "journal": {"label": "Journal", "color": "#7f7f7f", "symbol": "square"},
    "adjustment": {"label": "Adjustment", "color": "#9467bd", "symbol": "square-open"},
    "other_cash": {"label": "Cash Event", "color": "#bcbd22", "symbol": "hexagon"},
}


def _format_indicator_plotly_text(value: object, detail_text: object) -> str:
    """Format plotly hover text for indicator markers/lines.

    Strategies frequently omit `detail_text` for some points. When those points are collected
    into a pandas DataFrame, missing values are represented as `NaN` (a float), not `None`.
    This helper treats None/NaN/NA/empty strings as "no detail text" and always returns a
    string, never raising.
    """

    base = "Value: " + str(value)

    if detail_text is None:
        return base

    try:
        if bool(pd.isna(detail_text)):
            return base
    except Exception:
        # `pd.isna(list)` returns an array; `bool(array)` raises. Treat those as not-missing.
        pass

    detail_str = str(detail_text)
    if detail_str.strip() == "":
        return base

    return base + "<br>" + detail_str


def _build_trade_marker_tooltip(row: pd.Series):
    """Return tooltip text for a trade marker; None when the row lacks required data."""
    status_value = row.get("status")
    if pd.isna(status_value) or str(status_value).strip() == "":
        return None

    status_text = str(status_value)
    if status_text.lower() not in TERMINAL_TRADE_STATUSES_FOR_MARKERS:
        return None

    for key in ("filled_quantity", "price"):
        value = row.get(key)
        if pd.isna(value):
            return None

    try:
        filled_quantity_dec = Decimal(str(row["filled_quantity"]))
        price_dec = Decimal(str(row["price"]))
    except (InvalidOperation, TypeError, ValueError):
        return None

    multiplier_value = row.get("asset.multiplier")
    if pd.isna(multiplier_value) or multiplier_value == "":
        return None
    try:
        multiplier_dec = Decimal(str(multiplier_value))
    except (InvalidOperation, TypeError, ValueError):
        return None

    try:
        amount_transacted_dec = price_dec * filled_quantity_dec * multiplier_dec
    except (InvalidOperation, TypeError, ValueError):
        return None

    trade_cost_value = row.get("trade_cost")
    trade_cost_dec = None
    if not (pd.isna(trade_cost_value) or trade_cost_value == ""):
        try:
            trade_cost_dec = Decimal(str(trade_cost_value))
        except (InvalidOperation, TypeError, ValueError):
            trade_cost_dec = None

    if trade_cost_dec is None:
        trade_cost_dec = amount_transacted_dec

    slippage_value = row.get("trade_slippage")
    slippage_dec = None
    if not (pd.isna(slippage_value) or slippage_value == ""):
        try:
            slippage_dec = Decimal(str(slippage_value))
        except (InvalidOperation, TypeError, ValueError):
            slippage_dec = None

    if row.get("asset.asset_type") == "option":
        try:
            return (
                status_text
                + "<br>"
                + str(filled_quantity_dec.quantize(Decimal("0.01")).__format__(",f"))
                + " "
                + str(row.get("symbol"))
                + " "
                + str(row.get("asset.right"))
                + " Option"
                + "<br>"
                + "Strike: "
                + str(row.get("asset.strike"))
                + "<br>"
                + "Expiration: "
                + str(row.get("asset.expiration"))
                + "<br>"
                + "Price: "
                + str(price_dec.quantize(Decimal("0.0001")).__format__(",f"))
                + "<br>"
                + "Order Type: "
                + str(row.get("type"))
                + "<br>"
                + "Amount Transacted: "
                + str(
                    (
                        price_dec
                        * filled_quantity_dec
                        * (multiplier_dec if multiplier_dec != Decimal("0") else Decimal("1"))
                    )
                    .quantize(Decimal("0.01"))
                    .__format__(",f")
                )
                + "<br>"
                + "Trade Cost: "
                + str(trade_cost_dec.quantize(Decimal("0.01")).__format__(",f"))
                + "<br>"
                + "Slippage: "
                + (
                    str(slippage_dec.quantize(Decimal("0.01")).__format__(",f"))
                    if slippage_dec is not None
                    else "0.00"
                )
                + "<br>"
            )
        except (InvalidOperation, TypeError, ValueError):
            return None

    if multiplier_dec == Decimal("0"):
        return None

    try:
        amount_transacted = amount_transacted_dec.quantize(Decimal("0.01")).__format__(",f")
        price_text = str(price_dec.quantize(Decimal("0.0001")).__format__(",f"))
        filled_qty_text = str(filled_quantity_dec.quantize(Decimal("0.01")).__format__(",f"))
        trade_cost_text = str(trade_cost_dec.quantize(Decimal("0.01")).__format__(",f"))
        slippage_text = (
            str(slippage_dec.quantize(Decimal("0.01")).__format__(",f"))
            if slippage_dec is not None
            else "0.00"
        )
    except (InvalidOperation, TypeError, ValueError):
        return None

    return (
        status_text
        + "<br>"
        + filled_qty_text
        + " "
        + str(row.get("symbol"))
        + "<br>"
        + "Price: "
        + price_text
        + "<br>"
        + "Order Type: "
        + str(row.get("type"))
        + "<br>"
        + "Amount Transacted: "
        + amount_transacted
        + "<br>"
        + "Trade Cost: "
        + trade_cost_text
        + "<br>"
        + "Slippage: "
        + slippage_text
        + "<br>"
    )


def _classify_cash_event_marker(row: pd.Series) -> str:
    raw_type = str(row.get("cash_event_raw_type") or "").strip().lower()
    event_type = str(row.get("cash_event_type") or "other_cash").strip().lower()
    direction = str(row.get("cash_event_direction") or "").strip().lower()

    if event_type == "interest":
        if raw_type == "cash_financing_credit" or direction == "in":
            return "financing_credit"
        if raw_type == "cash_financing_debit" or direction == "out":
            return "financing_debit"
    return event_type if event_type in CASH_EVENT_MARKER_STYLES else "other_cash"


def _build_cash_event_marker_tooltip(row: pd.Series) -> str | None:
    event_type = str(row.get("cash_event_type") or "").strip()
    if not event_type:
        return None

    amount_value = row.get("cash_event_amount")
    amount_text = "0.00"
    if not pd.isna(amount_value):
        try:
            amount_text = f"{float(amount_value):,.2f}"
        except (TypeError, ValueError):
            amount_text = str(amount_value)

    currency = row.get("cash_event_currency")
    currency_text = str(currency).strip() if not pd.isna(currency) and currency is not None else "USD"
    description = row.get("cash_event_description")
    description_text = (
        str(description).strip()
        if not pd.isna(description) and description is not None and str(description).strip()
        else "No description"
    )
    reason = row.get("cash_event_reason")
    reason_text = (
        str(reason).strip()
        if not pd.isna(reason) and reason is not None and str(reason).strip()
        else "n/a"
    )
    direction = row.get("cash_event_direction")
    direction_text = (
        str(direction).strip()
        if not pd.isna(direction) and direction is not None and str(direction).strip()
        else "neutral"
    )
    raw_type = row.get("cash_event_raw_type")
    raw_type_text = (
        str(raw_type).strip()
        if not pd.isna(raw_type) and raw_type is not None and str(raw_type).strip()
        else "n/a"
    )
    external_flag = bool(row.get("is_external_cash_flow")) if not pd.isna(row.get("is_external_cash_flow")) else False

    return (
        f"{event_type.replace('_', ' ').title()}<br>"
        f"Amount: {amount_text} {currency_text}<br>"
        f"Direction: {direction_text}<br>"
        f"Reason: {reason_text}<br>"
        f"Raw Type: {raw_type_text}<br>"
        f"External Cash Flow: {external_flag}<br>"
        f"Description: {description_text}<br>"
    )


def total_return(_df):
    """Calculate the cumulative return in a dataframe
    The dataframe _df must include a column "return" that
    has the return for that time period (eg. daily)
    """
    df = _df.copy()
    df = df.sort_index(ascending=True)
    df["cum_return"] = (1 + df["return"]).cumprod()

    total_ret = df["cum_return"].iloc[-1] - 1

    return total_ret


def cumulative_to_period_flows(series: pd.Series | None) -> pd.Series:
    """Convert a cumulative external-cash-flow series into per-period flows.

    The input series is expected to increase for deposits and decrease for withdrawals.
    Missing values are forward-filled so sparse stats rows remain stable for downstream
    resampling and reporting.
    """

    if series is None:
        return pd.Series(dtype=float)

    numeric = pd.to_numeric(series, errors="coerce")
    if numeric.empty:
        return pd.Series(dtype=float, index=series.index)

    numeric = numeric.ffill().fillna(0.0)
    period = numeric.diff()
    if len(period) > 0:
        period.iloc[0] = numeric.iloc[0]
    return period.astype(float)


def cash_flow_adjusted_returns(
    values: pd.Series | None,
    cumulative_external_flows: pd.Series | None = None,
) -> pd.Series:
    """Compute returns net of external cash flows.

    Formula:
        (ending_value - starting_value - net_external_flow) / starting_value

    Deposits are positive external flows and withdrawals are negative external flows.
    Account economics such as financing, dividends, and fees should remain embedded in
    `values`; only truly external cash movements should be passed via
    `cumulative_external_flows`.
    """

    if values is None:
        return pd.Series(dtype=float)

    numeric_values = pd.to_numeric(values, errors="coerce")
    if numeric_values.empty:
        return pd.Series(dtype=float, index=getattr(values, "index", None))

    if cumulative_external_flows is None:
        external_period = pd.Series(0.0, index=numeric_values.index, dtype=float)
    else:
        cumulative = pd.to_numeric(cumulative_external_flows, errors="coerce")
        cumulative = cumulative.reindex(numeric_values.index)
        external_period = cumulative_to_period_flows(cumulative)
        external_period = external_period.reindex(numeric_values.index).fillna(0.0)

    previous_values = numeric_values.shift(1)
    returns = (numeric_values - previous_values - external_period) / previous_values
    returns = returns.where(previous_values.notna())
    returns.name = "return"
    return returns.astype(float)


def cagr(_df):
    """Calculate the Compound Annual Growth Rate
    The dataframe _df must include a column "return" that
    has the return for that time period (eg. daily)

    Example:
    >>> df = pd.DataFrame({"return": [0.1, 0.2, 0.3, 0.4, 0.5]})
    >>> cagr(df)
    0.3125


    """
    df = _df.copy()
    df = df.sort_index(ascending=True)
    df["cum_return"] = (1 + df["return"]).cumprod()
    total_ret = df["cum_return"].iloc[-1]
    try:
        start = pd.Timestamp(df.index[0])
        end = pd.Timestamp(df.index[-1])
        if start.tzinfo is None:
            start = start.tz_localize(pytz.UTC)
        else:
            start = start.tz_convert(pytz.UTC)
        if end.tzinfo is None:
            end = end.tz_localize(pytz.UTC)
        else:
            end = end.tz_convert(pytz.UTC)
        period_years = (end - start).days / 365.25
    except Exception:
        # Avoid tearing down backtests during end-of-run stats generation; return neutral CAGR.
        return 0
    if period_years == 0:
        return 0
    CAGR = (total_ret) ** (1 / period_years) - 1
    return CAGR


def volatility(_df):
    """Calculate the volatility (standard deviation)
    The dataframe _df must include a column "return" that
    has the return for that time period (eg. daily)
    """
    df = _df.copy()
    try:
        start = pd.Timestamp(df.index[0])
        end = pd.Timestamp(df.index[-1])
        if start.tzinfo is None:
            start = start.tz_localize(pytz.UTC)
        else:
            start = start.tz_convert(pytz.UTC)
        if end.tzinfo is None:
            end = end.tz_localize(pytz.UTC)
        else:
            end = end.tz_convert(pytz.UTC)
        period_years = (end - start).days / 365.25
    except Exception:
        # Avoid tearing down backtests during end-of-run stats generation; return neutral volatility.
        return 0
    if period_years == 0:
        return 0
    ratio_to_annual = df["return"].count() / period_years
    vol = df["return"].std() * math.sqrt(ratio_to_annual)
    return vol


def sharpe(_df, risk_free_rate):
    """Calculate the Sharpe Rate, or (CAGR - risk_free_rate) / volatility
    The dataframe _df must include a column "return" that
    has the return for that time period (eg. daily).
    risk_free_rate should be either LIBOR, or the shortest possible US Treasury Rate
    """
    ret = cagr(_df)
    vol = volatility(_df)
    if vol == 0:
        return 0
    sharpe = (ret - risk_free_rate) / vol
    return sharpe


def max_drawdown(_df):
    """Calculate the Max Drawdown, or the biggest percentage drop
    from peak to trough.
    The dataframe _df must include a column "return" that
    has the return for that time period (eg. daily)
    """
    df = _df.copy()
    df = df.sort_index(ascending=True)
    df["cum_return"] = (1 + df["return"]).cumprod()
    # Initial capital is the first high-water mark even when the first
    # recorded period is a loss (for example, initial trading costs).
    df["cum_return_max"] = df["cum_return"].cummax().clip(lower=1.0)
    df["drawdown"] = df["cum_return_max"] - df["cum_return"]
    df["drawdown_pct"] = df["drawdown"] / df["cum_return_max"]
    if not df["drawdown_pct"].notna().any():
        return {"drawdown": 0, "date": df.index[0]}

    drawdown = df["drawdown_pct"].max()
    if math.isnan(drawdown):
        drawdown = 0

    date = df["drawdown_pct"].idxmax()
    if type(date) == float and math.isnan(date):
        date = df.index[0]

    return {"drawdown": drawdown, "date": date}


def romad(_df):
    """Calculate the Return Over Maximum Drawdown (RoMaD)
    The dataframe _df must include a column "return" that
    has the return for that time period (eg. daily)
    """
    ret = cagr(_df)
    mdd = max_drawdown(_df)
    if mdd["drawdown"] == 0:
        return 0
    romad = ret / mdd["drawdown"]
    return romad


def stats_summary(_df, risk_free_rate):
    return {
        "cagr": cagr(_df),
        "volatility": volatility(_df),
        "sharpe": sharpe(_df, risk_free_rate),
        "max_drawdown": max_drawdown(_df),
        "romad": romad(_df),
        "total_return": total_return(_df),
    }


def performance(_df, risk_free, prefix=""):
    """Calculate and print out all of our performance indicators
    The dataframe _df must include a column "return" that
    has the return for that time period (eg. daily)
    """
    cagr_adj = cagr(_df)
    vol_adj = volatility(_df)
    sharpe_adj = sharpe(_df, risk_free)
    maxdown_adj = max_drawdown(_df)
    romad_adj = romad(_df)

    print(f"{prefix} CAGR {cagr_adj*100:,.2f}%")
    print(f"{prefix} Volatility {vol_adj*100:,.2f}%")
    print(f"{prefix} Sharpe {sharpe_adj:0.2f}")
    print(f"{prefix} Max Drawdown {maxdown_adj['drawdown']*100:,.2f}% on {maxdown_adj['date']:%Y-%m-%d}")
    print(f"{prefix} RoMaD {romad_adj*100:,.2f}%")


def benchmark_returns_from_bars(frame, *, market=None, start_date=None, end_date=None):
    """Passive daily returns from the first observed open, with an explicit anchor.

    The anchor represents initial capital, not an invented historical quote.
    Dividends on the entry session are excluded: a purchase at its open did not
    own the asset before that session's ex-dividend date.
    Optional bounds select daily calendar labels in a half-open window. An
    intraday start includes that session; these remain daily session returns,
    not quotes measured at an arbitrary intraday start or end instant.
    """
    result = frame.copy().sort_index()
    dates = pd.DatetimeIndex(result.index).date
    window_start = pd.Timestamp(start_date).normalize().tz_localize(None) if start_date is not None else None
    window_end = None
    if end_date is not None:
        end = pd.Timestamp(end_date)
        window_end = end.normalize().tz_localize(None)
        if end != end.normalize():
            window_end += pd.Timedelta(days=1)
    if window_start is not None:
        result = result.loc[dates >= window_start.date()]
    if window_end is not None:
        result = result.loc[pd.DatetimeIndex(result.index).date < window_end.date()]
    close = pd.to_numeric(result["close"], errors="coerce")
    if close.empty or not np.isfinite(close).all() or (close <= 0).any():
        raise ValueError("Benchmark observed closing price is unavailable")
    if market is not None:
        from lumibot.tools.helpers import get_trading_days

        # Calendar closures may carry the previous valuation. Missing open
        # sessions may not: calendar resampling would otherwise invent 0% days.
        dates = pd.DatetimeIndex(result.index).date
        sessions = get_trading_days(market=market,
            start_date=window_start if window_start is not None else pd.Timestamp(dates[0]),
            end_date=window_end if window_end is not None else pd.Timestamp(dates[-1]) + pd.Timedelta(days=1))
        expected_dates = set(sessions.index.date) if not sessions.empty else set()
        missing = expected_dates - set(dates)
        if missing:
            raise ValueError("Benchmark is missing observed trading sessions")
    dividend = pd.to_numeric(result.get("dividend", pd.Series(0., index=result.index)), errors="coerce").fillna(0.)
    first_open = result["open"].iloc[0] if "open" in result else close.iloc[0]
    first_open = float(first_open)
    if not math.isfinite(first_open) or first_open <= 0:
        raise ValueError("Benchmark initial observed price is unavailable")
    result["return"] = (close + dividend) / close.shift() - 1
    result.iloc[0, result.columns.get_loc("return")] = close.iloc[0] / first_open - 1
    result["symbol_cumprod"] = (1 + result["return"]).cumprod()
    first_time = pd.Timestamp(result.index[0])
    # Tearsheet daily alignment uses UTC. Place initial capital in its previous
    # UTC day so an exchange-local midnight bar does not erase the entry return.
    anchor_time = (first_time.tz_convert("UTC") if first_time.tzinfo else first_time).normalize() - pd.Timedelta(nanoseconds=1)
    if first_time.tzinfo:
        anchor_time = anchor_time.tz_convert(first_time.tzinfo)
    anchor = pd.DataFrame({"return": [0.], "symbol_cumprod": [1.]}, index=[anchor_time])
    result = pd.concat([anchor, result])
    result.attrs["entry_basis"] = "first_available_open" if "open" in frame else "first_available_close"
    if market is not None:
        result.attrs["benchmark_calendar"] = market
    return result


def get_symbol_returns(symbol, start=datetime(1900, 1, 1), end=datetime.now()):
    """Get the returns for a symbol between two dates

    Parameters
    ----------
    symbol : str
        The symbol to get the returns for
    start : datetime, optional
        The start date, by default datetime(1900, 1, 1)
    end : datetime, optional
        The end date, by default datetime.now()

    Returns
    -------
    pd.DataFrame
        A dataframe with the returns for the symbol. Includes the columns:
        - pct_change: The percent change in the Close price
        - div_yield: The dividend yield
        - return: The pct_change + div_yield
        - symbol_cumprod: The cumulative product of (1 + return)

    """
    # Fetch the symbol data
    returns_df = yh.get_symbol_data(symbol)

    if returns_df is None:
        return None

    # Make sure we are working with a copy to avoid SettingWithCopyWarning
    returns_df = returns_df.copy()

    # Filter the DataFrame based on date range
    returns_df = returns_df.loc[(returns_df.index.date >= start.date()) & (returns_df.index.date <= end.date())]
    if returns_df.empty:
        return returns_df

    # Calculate percentage change and dividend yield
    returns_df.loc[:, "pct_change"] = returns_df["Close"].pct_change()
    returns_df.loc[:, "div_yield"] = returns_df["Dividends"] / returns_df["Close"]

    # Calculate total return and cumulative product
    returns_df.loc[:, "return"] = returns_df["pct_change"] + returns_df["div_yield"]
    returns_df.loc[:, "symbol_cumprod"] = (1 + returns_df["return"]).cumprod()

    # Set the initial cumulative product value to 1
    returns_df.loc[returns_df.index[0], "symbol_cumprod"] = 1

    return returns_df


SAFE_COLOR_CYCLE = [
    "#FF6B6B",  # coral
    "#F4A261",  # sand
    "#2EC4B6",  # teal
    "#7E57C2",  # purple
    "#F9C74F",  # gold
    "#34A0A4",  # aquamarine
    "#E63946",  # crimson
]
_BLACK_VALUES = {"black", "#000", "#000000", "rgb(0,0,0)", "rgba(0,0,0,1)"}


def _safe_color(raw_color, key_hint=""):
    """Return a color guaranteed to be visible against dark backgrounds."""
    if isinstance(raw_color, str):
        color_text = raw_color.strip().lower()
        if color_text and color_text not in _BLACK_VALUES:
            return raw_color
    if raw_color is not None and not isinstance(raw_color, str):
        return raw_color

    idx = abs(hash(key_hint)) % len(SAFE_COLOR_CYCLE)
    return SAFE_COLOR_CYCLE[idx]


def _env_flag_enabled(name: str, default: bool = False) -> bool:
    raw_value = os.environ.get(name)
    if raw_value is None:
        return default

    normalized = str(raw_value).strip().lower()
    if normalized in _TRUE_ENV_VALUES:
        return True
    if normalized in _FALSE_ENV_VALUES:
        return False
    return default


def _safe_subplot_vertical_spacing(rows: int, default_spacing: float = 0.15, epsilon: float = 1e-6) -> float:
    # Plotly requires vertical_spacing <= 1 / (rows - 1) for multi-row layouts.
    if rows <= 1:
        return 0.0

    max_allowed = (1.0 / float(rows - 1)) - epsilon
    if max_allowed <= 0:
        return 0.0

    return min(default_spacing, max_allowed)


def calculate_returns(symbol, start=datetime(1900, 1, 1), end=datetime.now()):
    start = to_datetime_aware(start)
    end = to_datetime_aware(end)
    benchmark_df = get_symbol_returns(symbol, start, end)

    risk_free_rate = get_risk_free_rate()

    performance(benchmark_df, risk_free_rate, symbol)


def plot_indicators(
    plot_file_html="indicators.html",
    chart_markers_df=None,
    chart_lines_df=None,
    chart_ohlc_df=None,
    strategy_name=None,
    show_indicators=True,
):
    from lumibot.tools import report_speedups

    report_speedups.wait_for_report_imports()
    # When show_indicators is False, skip HTML rendering but still emit CSV/parquet
    # so that required-mode parquet uploads don't fail due to missing artifacts.
    if not show_indicators:
        logger.debug("show_indicators is False; skipping HTML, emitting indicators CSV/parquet.")
        csv_file = plot_file_html.replace(".html", ".csv")
        standard_columns = [
            "datetime", "name", "plot_name", "type", "value",
            "symbol", "size", "color", "detail_text",
            "open", "high", "low", "close",
        ]
        # Build combined_df from whatever data was passed in, or empty.
        export_dfs = []
        if chart_markers_df is not None and not chart_markers_df.empty:
            m = _coerce_datetime_column_to_utc_naive(chart_markers_df)
            m["type"] = "marker"
            export_dfs.append(m)
        if chart_lines_df is not None and not chart_lines_df.empty:
            l = _coerce_datetime_column_to_utc_naive(chart_lines_df)
            l["type"] = "line"
            export_dfs.append(l)
        if chart_ohlc_df is not None and not chart_ohlc_df.empty:
            o = _coerce_datetime_column_to_utc_naive(chart_ohlc_df)
            o["type"] = "ohlc"
            export_dfs.append(o)
        combined_df = (
            pd.concat(export_dfs, ignore_index=True).sort_values(by="datetime")
            if export_dfs
            else pd.DataFrame(columns=standard_columns)
        )
        combined_df.to_csv(csv_file, index=False)
        parquet_file = csv_file.replace(".csv", ".parquet")
        write_parquet_with_logging(
            df=combined_df,
            path=parquet_file,
            artifact="indicators",
            logger=logger,
            index=False,
            required=is_parquet_required(),
            compression="zstd",
            sanitizer=coerce_object_columns_to_json_strings,
        )
        return

    if all(df is None or df.empty for df in (chart_markers_df, chart_lines_df, chart_ohlc_df)):
        # Nothing to draw: do not import the charting library and build an empty figure
        # (seconds of work and a multi-megabyte file). Keep the same artifacts: a small
        # page saying there is no indicator data, plus the empty CSV and parquet.
        logger.debug("No indicator data; writing empty indicators artifacts without building a plot.")
        if _env_flag_enabled("LUMIBOT_WRITE_INDICATORS_HTML", default=True):
            title = f"Indicators for {strategy_name}" if strategy_name else "Indicators"
            title = html.escape(title + " (no indicator data)")
            with open(plot_file_html, "w", encoding="utf-8") as handle:
                handle.write(
                    "<!doctype html>\n<html>\n<head>\n<meta charset=\"utf-8\" />\n"
                    f"<title>{title}</title>\n"
                    "<style>html, body {height: 100%; margin: 0; background: #111111; color: #f2f5fa; "
                    "font-family: \"Open Sans\", verdana, arial, sans-serif;} "
                    "h1 {font-size: 30px; font-weight: normal; padding: 60px 80px;}</style>\n"
                    f"</head>\n<body>\n<h1>{title}</h1>\n</body>\n</html>\n"
                )
            disable_ui = _env_flag_enabled("LUMIBOT_DISABLE_UI", default=False) or bool(
                os.environ.get("PYTEST_CURRENT_TEST"))
            if show_indicators and not disable_ui:
                with contextlib.suppress(Exception):
                    webbrowser.open("file://" + os.path.abspath(plot_file_html))
        else:
            logger.info(
                "Skipping indicators HTML generation because LUMIBOT_WRITE_INDICATORS_HTML is disabled."
            )
        plot_indicators(plot_file_html, chart_markers_df, chart_lines_df, chart_ohlc_df,
                        strategy_name, show_indicators=False)
        return

    logger.info("\nCreating indicators plot...")

    # Assign "default_plot" as plot_name for markers and lines that don't have one
    if chart_markers_df is not None and not chart_markers_df.empty:
        chart_markers_df = _coerce_datetime_column_to_utc_naive(chart_markers_df)
        if "plot_name" not in chart_markers_df.columns:
            chart_markers_df["plot_name"] = "default_plot"
        else:
            chart_markers_df["plot_name"] = chart_markers_df["plot_name"].fillna("default_plot")

    if chart_lines_df is not None and not chart_lines_df.empty:
        chart_lines_df = _coerce_datetime_column_to_utc_naive(chart_lines_df)
        if "plot_name" not in chart_lines_df.columns:
            chart_lines_df["plot_name"] = "default_plot"
        else:
            chart_lines_df["plot_name"] = chart_lines_df["plot_name"].fillna("default_plot")

    if chart_ohlc_df is not None and not chart_ohlc_df.empty:
        chart_ohlc_df = _coerce_datetime_column_to_utc_naive(chart_ohlc_df)
        if "plot_name" not in chart_ohlc_df.columns:
            chart_ohlc_df["plot_name"] = "default_plot"
        else:
            chart_ohlc_df["plot_name"] = chart_ohlc_df["plot_name"].fillna("default_plot")

    # Get unique plot_names from markers and lines
    plot_names = set()

    if chart_markers_df is not None and not chart_markers_df.empty:
        plot_names.update(chart_markers_df["plot_name"].unique())

    if chart_lines_df is not None and not chart_lines_df.empty:
        plot_names.update(chart_lines_df["plot_name"].unique())

    if chart_ohlc_df is not None and not chart_ohlc_df.empty:
        plot_names.update(chart_ohlc_df["plot_name"].unique())

    # Convert to sorted list to ensure consistent order. Ensure at least one subplot exists
    # even when the strategy emitted no chart data (empty indicators should still produce artifacts).
    plot_names = sorted(list(plot_names)) or ["default_plot"]
    num_subplots = len(plot_names)
    subplot_titles = plot_names

    vertical_spacing = _safe_subplot_vertical_spacing(num_subplots)
    if vertical_spacing < 0.15:
        logger.info(
            f"Adjusted indicators subplot vertical spacing from 0.15 to {vertical_spacing:.6f} for {num_subplots} rows."
        )

    try:
        # Create subplots without shared x-axes
        fig = make_subplots(
            rows=num_subplots,
            cols=1,
            subplot_titles=subplot_titles,
            shared_xaxes=False,  # Do not use shared x-axes
            vertical_spacing=vertical_spacing,
        )

        has_chart_data = False

        ###############################
        # Chart Markers
        ###############################

        # Plot the chart markers
        if chart_markers_df is not None and not chart_markers_df.empty:
            marker_values = chart_markers_df["value"].tolist() if "value" in chart_markers_df.columns else [None] * len(chart_markers_df)
            marker_details = chart_markers_df["detail_text"].tolist() if "detail_text" in chart_markers_df.columns else [None] * len(chart_markers_df)
            chart_markers_df["detail_text"] = [
                _format_indicator_plotly_text(val, det) for val, det in zip(marker_values, marker_details)
            ]

            # Group by plot_name first, then by name
            for plot_name, plot_df in chart_markers_df.groupby("plot_name"):
                # Loop over the marker names for this plot_name
                for marker_name, group_df in plot_df.groupby("name"):
                    group_df = group_df.copy()
                    # Get the marker symbol
                    marker_symbol = group_df["symbol"].iloc[0]

                    # Determine marker size(s), falling back to sensible defaults when unspecified
                    default_marker_size = 25
                    raw_sizes = group_df.get("size")
                    marker_size = default_marker_size

                    if raw_sizes is not None:
                        marker_sizes = pd.to_numeric(raw_sizes, errors="coerce")

                        if isinstance(marker_sizes, pd.Series):
                            marker_sizes = marker_sizes.fillna(default_marker_size).clip(lower=1)
                            unique_sizes = marker_sizes.unique()
                            if len(unique_sizes) == 1:
                                marker_size = float(unique_sizes[0])
                            else:
                                marker_size = marker_sizes.tolist()
                        else:
                            if pd.isna(marker_sizes) or marker_sizes <= 0:
                                marker_size = default_marker_size
                            else:
                                marker_size = float(marker_sizes)

                    if "color" not in group_df.columns:
                        group_df["color"] = None
                    group_df.loc[:, "color"] = group_df["color"].apply(
                        lambda val: _safe_color(val, f"{plot_name}:{marker_name}")
                    )

                    # Determine which subplot to use
                    row = plot_names.index(plot_name) + 1

                    # Create a new trace for this marker name
                    fig.add_trace(
                        go.Scatter(
                            x=group_df["datetime"],
                            y=group_df["value"],
                            mode="markers",
                            name=marker_name,
                            marker_color=group_df["color"],
                            marker_size=marker_size,
                            marker_symbol=marker_symbol,
                            hovertemplate=f"{marker_name}<br>%{{text}}<br>%{{x|%b %d %Y %I:%M:%S %p}}<extra></extra>",
                            text=group_df["detail_text"],
                        ),
                        row=row,
                        col=1
                    )

            has_chart_data = True

        ###############################
        # Chart Lines
        ###############################

        # Plot the chart lines
        if chart_lines_df is not None and not chart_lines_df.empty:
            line_values = chart_lines_df["value"].tolist() if "value" in chart_lines_df.columns else [None] * len(chart_lines_df)
            line_details = chart_lines_df["detail_text"].tolist() if "detail_text" in chart_lines_df.columns else [None] * len(chart_lines_df)
            chart_lines_df["detail_text"] = [
                _format_indicator_plotly_text(val, det) for val, det in zip(line_values, line_details)
            ]

            # Group by plot_name first, then by name
            for plot_name, plot_df in chart_lines_df.groupby("plot_name"):
                # Loop over the line names for this plot_name
                for line_name, group_df in plot_df.groupby("name"):
                    if "color" not in group_df.columns:
                        group_df = group_df.assign(color=None)
                    color = _safe_color(group_df["color"].iloc[0], f"{plot_name}:{line_name}")

                    # Determine which subplot to use
                    row = plot_names.index(plot_name) + 1

                    # Create a new trace for this line name
                    fig.add_trace(
                        go.Scatter(
                            x=group_df["datetime"],
                            y=group_df["value"],
                            mode="lines",
                            name=line_name,
                            line_color=color,
                            hovertemplate=f"{line_name}<br>%{{text}}<br>%{{x|%b %d %Y %I:%M:%S %p}}<extra></extra>",
                            text=group_df["detail_text"],
                        ),
                        row=row,
                        col=1
                    )

            has_chart_data = True

        ###############################
        # Chart OHLC
        ###############################

        def _generate_ohlc_hover_text(row):
            base = f"O: {row['open']}<br>H: {row['high']}<br>L: {row['low']}<br>C: {row['close']}"
            if row.get("detail_text") is None:
                return base
            return base + "<br>" + str(row.get("detail_text"))

        if chart_ohlc_df is not None and not chart_ohlc_df.empty:
            chart_ohlc_df = chart_ohlc_df.copy()

            for col in ("open", "high", "low", "close"):
                if col not in chart_ohlc_df.columns:
                    logger.warning(f"OHLC data missing required column '{col}', skipping OHLC plotting.")
                    chart_ohlc_df = None
                    break

            if chart_ohlc_df is not None and not chart_ohlc_df.empty:
                if "color" not in chart_ohlc_df.columns:
                    chart_ohlc_df["color"] = None

                # Default per-bar colors: green for bullish, red for bearish (matches Strategy.add_ohlc defaults).
                chart_ohlc_df["color"] = chart_ohlc_df["color"].where(
                    chart_ohlc_df["color"].notna(),
                    np.where(chart_ohlc_df["close"] >= chart_ohlc_df["open"], "green", "red"),
                )

                ohlc_opens = chart_ohlc_df["open"].tolist()
                ohlc_highs = chart_ohlc_df["high"].tolist()
                ohlc_lows = chart_ohlc_df["low"].tolist()
                ohlc_closes = chart_ohlc_df["close"].tolist()
                ohlc_details = (
                    chart_ohlc_df["detail_text"].tolist()
                    if "detail_text" in chart_ohlc_df.columns
                    else [None] * len(chart_ohlc_df)
                )
                chart_ohlc_df["detail_text"] = [
                    (
                        f"O: {o}<br>H: {h}<br>L: {l}<br>C: {c}"
                        if d is None
                        else f"O: {o}<br>H: {h}<br>L: {l}<br>C: {c}<br>{d}"
                    )
                    for o, h, l, c, d in zip(ohlc_opens, ohlc_highs, ohlc_lows, ohlc_closes, ohlc_details)
                ]

                # Group by plot_name first, then by series name.
                for plot_name, plot_df in chart_ohlc_df.groupby("plot_name"):
                    for ohlc_name, group_df in plot_df.groupby("name"):
                        row = plot_names.index(plot_name) + 1

                        # Preserve per-bar colors by splitting into separate traces per color.
                        color_groups = list(group_df.groupby("color"))
                        for idx, (bar_color, colored_df) in enumerate(color_groups):
                            trace_color = _safe_color(bar_color, f"{plot_name}:{ohlc_name}:{bar_color}")

                            fig.add_trace(
                                go.Candlestick(
                                    x=colored_df["datetime"],
                                    open=colored_df["open"],
                                    high=colored_df["high"],
                                    low=colored_df["low"],
                                    close=colored_df["close"],
                                    name=ohlc_name,
                                    showlegend=idx == 0,
                                    legendgroup=ohlc_name,
                                    increasing_line_color=trace_color,
                                    decreasing_line_color=trace_color,
                                    increasing_fillcolor=trace_color,
                                    decreasing_fillcolor=trace_color,
                                    hovertext=colored_df["detail_text"],
                                    hoverinfo="x+text",
                                ),
                                row=row,
                                col=1,
                            )

                has_chart_data = True

        ###############################
        # Chart Titles and Layouts
        ###############################

        # Set title and layout
        # Calculate height based on number of subplots
        # 400px per subplot
        height = max(800, num_subplots * 400)

        title_text = f"Indicators for {strategy_name}" if strategy_name else "Indicators"
        if not has_chart_data:
            title_text = title_text + " (no indicator data)"

        fig.update_layout(
            title_text=title_text,
            title_font_size=30,
            template="plotly_dark",
            height=height,  # Dynamic height based on number of subplots
            margin=dict(t=150),  # Add more space between title and first subplot
        )

        if has_chart_data:
            # Range selector buttons
            rangeselector_buttons = list([
                dict(count=1, label="1m", step="month", stepmode="backward"),
                dict(count=6, label="6m", step="month", stepmode="backward"),
                dict(count=1, label="YTD", step="year", stepmode="todate"),
                dict(count=1, label="1y", step="year", stepmode="backward"),
                dict(step="all"),
            ])

            # Update axes for all subplots
            for i in range(1, num_subplots + 1):
                # Get the plot name for this subplot
                plot_title = plot_names[i - 1]

                # Set y-axes titles for each subplot
                fig.update_yaxes(
                    title_text=plot_title,
                    secondary_y=False,
                    row=i,
                    col=1
                )

                # Add range selector and range slider to each subplot
                fig.update_xaxes(
                    rangeselector=dict(
                        buttons=rangeselector_buttons,
                        font=dict(color="black"),
                        activecolor="grey",
                        bgcolor="white",
                    ),
                    rangeslider=dict(
                        visible=True,
                        thickness=0.02  # Make the range slider height shorter to make line graph appear taller
                    ),
                    row=i,
                    col=1
                )

        disable_ui = _env_flag_enabled("LUMIBOT_DISABLE_UI", default=False) or bool(os.environ.get("PYTEST_CURRENT_TEST"))
        write_indicators_html = _env_flag_enabled("LUMIBOT_WRITE_INDICATORS_HTML", default=True)

        if write_indicators_html:
            # Create graph (auto_open disabled for CI/tests).
            fig.write_html(plot_file_html, auto_open=show_indicators and not disable_ui)
        else:
            logger.info(
                "Skipping indicators HTML generation because LUMIBOT_WRITE_INDICATORS_HTML is disabled."
            )
    except Exception:
        logger.exception(
            "Indicators subplot rendering failed; continuing with indicators CSV/parquet export."
        )

    # Get the file name for the CSV file by removing the .html extension and adding .csv
    csv_file = plot_file_html.replace(".html", ".csv")

    # Export chart markers and lines to CSV - combine them and sort by datetime
    standard_columns = [
        "datetime",
        "name",
        "plot_name",
        "type",
        "value",
        "symbol",
        "size",
        "color",
        "detail_text",
        "open",
        "high",
        "low",
        "close",
    ]
    export_dfs = []
    if chart_markers_df is not None and not chart_markers_df.empty:
        markers_out = _coerce_datetime_column_to_utc_naive(chart_markers_df)
        markers_out["type"] = "marker"
        export_dfs.append(markers_out)
    if chart_lines_df is not None and not chart_lines_df.empty:
        lines_out = _coerce_datetime_column_to_utc_naive(chart_lines_df)
        lines_out["type"] = "line"
        export_dfs.append(lines_out)
    if chart_ohlc_df is not None and not chart_ohlc_df.empty:
        ohlc_out = _coerce_datetime_column_to_utc_naive(chart_ohlc_df)
        ohlc_out["type"] = "ohlc"
        export_dfs.append(ohlc_out)

    if export_dfs:
        combined_df = pd.concat(export_dfs, ignore_index=True).sort_values(by="datetime")
    else:
        # Always emit indicators.csv so downstream systems can reliably query it.
        # Some strategies produce no markers/lines/OHLC; treat this as "empty indicators", not a missing artifact.
        combined_df = pd.DataFrame(columns=standard_columns)

    combined_df.to_csv(csv_file, index=False)
    parquet_file = csv_file.replace(".csv", ".parquet")
    required = is_parquet_required()
    write_parquet_with_logging(
        df=combined_df,
        path=parquet_file,
        artifact="indicators",
        logger=logger,
        index=False,
        required=required,
        compression="zstd",
        sanitizer=coerce_object_columns_to_json_strings,
    )


def plot_returns(
    strategy_df,
    strategy_name,
    benchmark_df,
    benchmark_name,
    plot_file_html="backtest_result.html",
    trades_file=None,
    trades_df=None,
    show_plot=True,
    initial_budget=1,
    # chart_markers_df=None,
    # chart_lines_df=None,
):
    from lumibot.tools import report_speedups

    report_speedups.wait_for_report_imports()
    disable_ui = _env_flag_enabled("LUMIBOT_DISABLE_UI", default=False) or bool(os.environ.get("PYTEST_CURRENT_TEST"))

    logger.info("\nCreating trades CSV/parquet%s...", " and plot" if show_plot else " (show_plot=False, skipping HTML)")

    # --- Start: CSV Generation for trades_df ---
    trades_csv_file = trades_file or plot_file_html.replace(".html", ".csv")
    # Define standard columns for trades data
    if trades_df is None or trades_df.empty:
        logger.info(f"No trades provided. Empty trades CSV file will be created: {trades_csv_file}")
        # Create an empty DataFrame with standard headers for the CSV
        empty_trades_for_csv = pd.DataFrame(columns=TRADE_EXPORT_COLUMNS)
        empty_trades_for_csv.to_csv(trades_csv_file, index=False)
        trades_parquet_file = trades_csv_file.replace(".csv", ".parquet")
        write_parquet_with_logging(
            df=empty_trades_for_csv,
            path=trades_parquet_file,
            artifact="trades",
            logger=logger,
            index=False,
            required=is_parquet_required(),
            compression="zstd",
            sanitizer=coerce_object_columns_to_json_strings,
        )
    else:
        # Prepare a copy of trades_df for CSV export, ensuring standard columns
        trades_df_for_csv = trades_df.copy()
        # Add any missing standard columns (filled with NA)
        for col in TRADE_EXPORT_COLUMNS:
            if col not in trades_df_for_csv.columns:
                trades_df_for_csv[col] = pd.NA
        # Select and reorder to standard columns, dropping any non-standard ones
        trades_df_for_csv = trades_df_for_csv[TRADE_EXPORT_COLUMNS]
        trades_df_for_csv.to_csv(trades_csv_file, index=False)
        logger.info(f"Trades data saved to CSV: {trades_csv_file}")
        trades_parquet_file = trades_csv_file.replace(".csv", ".parquet")
        write_parquet_with_logging(
            df=trades_df_for_csv,
            path=trades_parquet_file,
            artifact="trades",
            logger=logger,
            index=False,
            required=is_parquet_required(),
            compression="zstd",
            sanitizer=coerce_object_columns_to_json_strings,
        )
    # --- End: CSV Generation for trades_df ---

    # If show_plot is False, skip the HTML chart rendering but CSV/parquet artifacts
    # have already been written above so that required-mode parquet uploads succeed.
    if not show_plot:
        logger.info("show_plot is False; trades CSV/parquet written, skipping HTML plot.")
        return

    dfs_concat = []

    _df1 = _coerce_datetime_index_to_utc_naive(strategy_df)
    _df1 = _df1.sort_index(ascending=True)
    _df1.index.name = "datetime"
    adjusted_value_col = "cash_adjusted_portfolio_value"
    raw_value_col = "portfolio_value"
    adjusted_line_label = "Cash-Adjusted Portfolio Value"
    raw_line_label = "Portfolio Value"
    if adjusted_value_col not in _df1.columns:
        _df1[adjusted_value_col] = (1 + _df1["return"].fillna(0.0)).cumprod() * initial_budget
        _df1.loc[_df1.index[0], adjusted_value_col] = initial_budget
    dfs_concat.append(_df1)

    _df2 = _coerce_datetime_index_to_utc_naive(benchmark_df)
    _df2 = _df2.sort_index(ascending=True)
    _df2.index.name = "datetime"
    _df2[benchmark_name] = (1 + _df2["return"]).cumprod()

    _df2.loc[_df2.index[0], benchmark_name] = 1
    _df2[benchmark_name] = _df2[benchmark_name] * initial_budget

    dfs_concat.append(_df2[benchmark_name])
    df_final = pd.concat(dfs_concat, join="outer", axis=1)

    # Make all the benchmark_df columns lowercase
    benchmark_df.columns = benchmark_df.columns.str.lower()

    # Optional: scale OHLC series into the same units as the strategy budget.
    # Some benchmark sources (e.g. IBKR fallback-to-equity-curve) intentionally provide only
    # returns/cumprod and do not include OHLC. These series are not required for the plot itself.
    if {"close", "open", "high", "low"}.issubset(set(benchmark_df.columns)):
        close_ratio = initial_budget / benchmark_df["close"].iloc[0]
        open_ratio = initial_budget / benchmark_df["open"].iloc[0]
        high_ratio = initial_budget / benchmark_df["high"].iloc[0]
        low_ratio = initial_budget / benchmark_df["low"].iloc[0]

        df_final["Close"] = benchmark_df["close"] * close_ratio
        df_final["Open"] = benchmark_df["open"] * open_ratio
        df_final["High"] = benchmark_df["high"] * high_ratio
        df_final["Low"] = benchmark_df["low"] * low_ratio

    # Prepare trades data for merging into df_final for the plot
    # `processed_trades_for_merge` will be indexed by 'time' and contain standard trade columns (excluding 'time')
    if trades_df is None or trades_df.empty:
        logger.info("There were no trades in this backtest. Plot will not show trade markers.")
        # Create a DataFrame with standard trade columns (all NaN) and df_final's index (if any)
        # This ensures df_final gets all standard trade columns for consistent plotting.
        _columns_for_merge = [col for col in TRADE_EXPORT_COLUMNS if col != "time"]
        if not df_final.index.empty:
            processed_trades_for_merge = pd.DataFrame(index=df_final.index, columns=_columns_for_merge)
        else: # df_final is empty, create an empty df with columns and time index
            processed_trades_for_merge = pd.DataFrame(columns=_columns_for_merge)
            processed_trades_for_merge.index = pd.to_datetime(processed_trades_for_merge.index) # ensure datetimeindex
        processed_trades_for_merge.index.name = "time"
    else:
        # We have trades, prepare a copy
        processed_trades_for_merge = trades_df.copy()
        if 'time' in processed_trades_for_merge.columns:
            processed_trades_for_merge['time'] = pd.to_datetime(
                processed_trades_for_merge['time'], utc=True, errors="coerce"
            ).dt.tz_localize(None)
            processed_trades_for_merge = processed_trades_for_merge.set_index('time')
            
            # Ensure all standard columns (excluding 'time') are present, filling missing ones with NA
            _columns_to_ensure_in_merge = [col for col in TRADE_EXPORT_COLUMNS if col != "time"]
            for col in _columns_to_ensure_in_merge:
                if col not in processed_trades_for_merge.columns:
                    processed_trades_for_merge[col] = pd.NA
            # Select only the standard columns for merging
            processed_trades_for_merge = processed_trades_for_merge[[col for col in _columns_to_ensure_in_merge if col in processed_trades_for_merge.columns]]
        else:
            logger.warning("Trades data provided but 'time' column is missing. Cannot merge trades for plotting. Plot will not show trade markers.")
            # Fallback to empty trades for merge to avoid errors and ensure consistent columns in df_final
            _columns_for_merge = [col for col in TRADE_EXPORT_COLUMNS if col != "time"]
            if not df_final.index.empty:
                processed_trades_for_merge = pd.DataFrame(index=df_final.index, columns=_columns_for_merge)
            else:
                processed_trades_for_merge = pd.DataFrame(columns=_columns_for_merge)
                processed_trades_for_merge.index = pd.to_datetime(processed_trades_for_merge.index)
            processed_trades_for_merge.index.name = "time"

    df_final = df_final.merge(processed_trades_for_merge, how="outer", left_index=True, right_index=True)

    # Fix for minute timeframe backtests plotting
    # Converted to DatetimeIndex because index becomes Index type and UTC timezone in pd.concat
    # The x-axis is not displayed correctly in plotly when not converted to DatetimeIndex type
    df_final.index = pd.to_datetime(df_final.index, utc=True).tz_convert(LUMIBOT_DEFAULT_TIMEZONE)
    # Encoded once and shared by every line trace below (same HTML, far fewer copies).
    x_values = _plotly_x_values(df_final.index)

    # fig = go.Figure()
    fig = make_subplots(specs=[[{"secondary_y": True}]])

    # Updated format_positions function to handle lists and dicts
    def format_positions(positions):
        if isinstance(positions, list):
            formatted_positions = [
                f"{pos.get('asset', 'Unknown asset')}: {pos.get('quantity', 0):,.2f}" for pos in positions
            ]
            return "<br>".join(formatted_positions)
        elif isinstance(positions, dict):
            return f"{positions.get('asset', 'Unknown asset')}: {positions.get('quantity', 0):,.2f}"
        return "No positions"

    # Manually create a list of formatted positions
    formatted_positions_list = [format_positions(pos) for pos in df_final["positions"]]

    for line_col in (adjusted_value_col, raw_value_col, "cash"):
        if line_col in df_final.columns:
            df_final[line_col] = pd.to_numeric(df_final[line_col], errors="coerce").ffill().bfill()

    # Cash-adjusted portfolio line (primary)
    fig.add_trace(
        go.Scatter(
            x=x_values,
            y=df_final[adjusted_value_col],
            mode="lines",
            name=adjusted_line_label,
            connectgaps=True,
            hovertemplate=(
                f"{adjusted_line_label}<br>"
                "Value: %{y:$,.2f}<br>"
                "%{x|%b %d %Y %I:%M:%S %p}<br>"
                "Positions:<br>"
                "%{text}<extra></extra>"
            ),
            text=formatted_positions_list,
            line=dict(width=3),
        )
    )

    # Raw portfolio value line (secondary)
    if raw_value_col in df_final.columns:
        fig.add_trace(
            go.Scatter(
                x=x_values,
                y=df_final[raw_value_col],
                mode="lines",
                name=raw_line_label,
                connectgaps=True,
                hovertemplate=(
                    f"{raw_line_label}<br>"
                    "Value: %{y:$,.2f}<br>"
                    "%{x|%b %d %Y %I:%M:%S %p}<extra></extra>"
                ),
                line=dict(width=2, dash="dash"),
                opacity=0.8,
            )
        )

    # Benchmark line
    fig.add_trace(
        go.Scatter(
            x=x_values,
            y=df_final[benchmark_name],
            mode="lines",
            name=benchmark_name,
            connectgaps=True,
            hovertemplate=f"{benchmark_name}<br>Portfolio Value: %{{y:$,.2f}}<br>%{{x|%b %d %Y %I:%M:%S %p}}<extra></extra>",
        )
    )

    # Cash line
    fig.add_trace(
        go.Scatter(
            x=x_values,
            y=df_final["cash"],
            mode="lines",
            name="cash",
            connectgaps=True,
            hovertemplate="Cash<br>Value: %{y:$,.2f}<br>%{x|%b %d %Y %I:%M:%S %p}<extra></extra>",
        ),
        secondary_y=True,
    )

    # Use a % of the range of df_final[strategy_name] to shift the buy and sell ticks
    _max = df_final[adjusted_value_col].max()
    _min = df_final[adjusted_value_col].min()
    value_range = _max - _min
    vshift = value_range * 0.10 if value_range else max(abs(_max), 1.0) * 0.01

    # Buy ticks (filter before copying so large intraday runs do not allocate a full-frame copy)
    adjusted_bfilled = df_final[adjusted_value_col].bfill()
    buy_mask = df_final["side"].isin(["buy", "buy_to_open", "buy_to_cover", "buy_to_close"])
    buys = df_final.loc[buy_mask].copy()
    buys[adjusted_value_col] = adjusted_bfilled.loc[buy_mask]

    def generate_buysell_plotly_text(row):
        return _build_trade_marker_tooltip(row)

    buy_ticks_df = buys.apply(generate_buysell_plotly_text, axis=1)

    # Plot the buy ticks
    if not buy_ticks_df.empty:
        buys["plotly_text_buys"] = buy_ticks_df

        # Remove any rows that have a None value for plotly_text_buys
        buys = buys.loc[buys["plotly_text_buys"].notnull()]

        buys.index.name = "datetime"
        buys = (
            buys.groupby(["datetime", adjusted_value_col])["plotly_text_buys"].apply(lambda x: "<br>".join(x)).reset_index()
        )
        buys = buys.set_index("datetime")
        buys["buy_shift"] = buys[adjusted_value_col] - vshift
        fig.add_trace(
            go.Scatter(
                x=buys.index,
                y=buys["buy_shift"],
                mode="markers",
                name="buy",
                marker_symbol="triangle-up",
                marker_color="green",
                marker_size=15,
                hovertemplate="Bought<br>%{text}<br>%{x|%b %d %Y %I:%M:%S %p}<extra></extra>",
                text=buys["plotly_text_buys"],
            )
        )

    ###############################
    # Plot the sell ticks
    ###############################

    # Sell ticks (filter before copying so large intraday runs do not allocate a full-frame copy)
    sell_mask = df_final["side"].isin(["sell", "sell_to_close", "sell_short", "sell_to_open"])
    sells = df_final.loc[sell_mask].copy()
    sells[adjusted_value_col] = adjusted_bfilled.loc[sell_mask]

    sells_ticks_df = sells.apply(generate_buysell_plotly_text, axis=1)

    # Plot the sell ticks
    if not sells_ticks_df.empty:
        sells["plotly_text_sells"] = sells_ticks_df

        # Remove any rows that have a None value for plotly_text_sells
        sells = sells.loc[sells["plotly_text_sells"].notnull()]

        sells.index.name = "datetime"
        sells = (
            sells.groupby(["datetime", adjusted_value_col], group_keys=True)["plotly_text_sells"]
            .apply(lambda x: "<br>".join(x))
            .reset_index()
        )
        sells = sells.set_index("datetime")
        sells["sell_shift"] = sells[adjusted_value_col] + vshift
        fig.add_trace(
            go.Scatter(
                x=sells.index,
                y=sells["sell_shift"],
                mode="markers",
                name="sell",
                marker_color="red",
                marker_size=15,
                marker_symbol="triangle-down",
                hovertemplate="Sold<br>%{text}<br>%{x|%b %d %Y %I:%M:%S %p}<extra></extra>",
                text=sells["plotly_text_sells"],
            )
        )

    ###############################
    # Plot cash-event markers
    ###############################

    cash_mask = (df_final.get("event_kind") == "cash_event") & df_final["cash_event_type"].notnull()
    cash_events = df_final.loc[cash_mask].copy()
    if not cash_events.empty and raw_value_col in cash_events.columns:
        cash_events["marker_group"] = cash_events.apply(_classify_cash_event_marker, axis=1)
        cash_events["plotly_text_cash_events"] = cash_events.apply(_build_cash_event_marker_tooltip, axis=1)
        cash_events = cash_events.loc[cash_events["plotly_text_cash_events"].notnull()]

        marker_offsets = {
            "deposit": -0.40,
            "withdrawal": 0.40,
            "financing_credit": -0.25,
            "financing_debit": 0.25,
            "dividend": -0.15,
            "interest": -0.10,
            "fee": 0.15,
            "tax": 0.20,
            "journal": -0.30,
            "adjustment": 0.30,
            "other_cash": 0.0,
        }

        for marker_group, marker_df in cash_events.groupby("marker_group"):
            style = CASH_EVENT_MARKER_STYLES.get(marker_group, CASH_EVENT_MARKER_STYLES["other_cash"])
            grouped = (
                marker_df.groupby([marker_df.index, raw_value_col])["plotly_text_cash_events"]
                .apply(lambda values: "<br><br>".join(values))
                .reset_index()
            )
            if "level_0" in grouped.columns and "datetime" not in grouped.columns:
                grouped = grouped.rename(columns={"level_0": "datetime"})
            grouped = grouped.set_index("datetime")
            grouped["marker_y"] = grouped[raw_value_col] + (vshift * marker_offsets.get(marker_group, 0.0))
            fig.add_trace(
                go.Scatter(
                    x=grouped.index,
                    y=grouped["marker_y"],
                    mode="markers",
                    name=style["label"],
                    marker_symbol=style["symbol"],
                    marker_color=style["color"],
                    marker_size=13,
                    hovertemplate="%{text}<br>%{x|%b %d %Y %I:%M:%S %p}<extra></extra>",
                    text=grouped["plotly_text_cash_events"],
                )
            )

    ###############################
    # Chart Titles and Layouts
    ###############################

    # Set title and layout
    bm_text = f"Compared With {benchmark_name}" if benchmark_name else ""
    fig.update_layout(
        title_text=f"{strategy_name} {bm_text}",
        title_font_size=30,
        template="plotly_dark",
        xaxis_rangeselector_font_color="black",
        xaxis_rangeselector_activecolor="grey",
        xaxis_rangeselector_bgcolor="white",
    )

    # Set y-axes titles
    fig.update_yaxes(title_text="Strategy/Benchmark", secondary_y=False)
    fig.update_yaxes(title_text="Cash", secondary_y=True)
    fig.update_xaxes(
        rangeslider_visible=True,
        rangeselector=dict(
            buttons=list(
                [
                    dict(count=1, label="1m", step="month", stepmode="backward"),
                    dict(count=6, label="6m", step="month", stepmode="backward"),
                    dict(count=1, label="YTD", step="year", stepmode="todate"),
                    dict(count=1, label="1y", step="year", stepmode="backward"),
                    dict(step="all"),
                ]
            )
        ),
    )

    # Create graph (auto_open disabled for CI/tests).
    fig.write_html(plot_file_html, auto_open=show_plot and not disable_ui)


def _prepare_tearsheet_returns(strategy_df: pd.DataFrame, benchmark_df: pd.DataFrame, *,
                               benchmark_optional: bool = False):
    """Daily strategy and benchmark returns for the tearsheet.

    By default a missing or incomplete benchmark makes the whole result None (a comparison
    was asked for and cannot be made). With ``benchmark_optional`` the strategy's own
    returns are still returned, without a ``benchmark`` column, and
    ``result.attrs["benchmark_unavailable_reason"]`` says why the comparison is missing:
    ``no_benchmark`` or ``benchmark_does_not_cover_window``. Benchmark returns are never
    invented for days the benchmark does not have.
    """
    if strategy_df is None or strategy_df.empty:
        return None
    benchmark_reason = None
    if benchmark_df is None or benchmark_df.empty:
        if not benchmark_optional:
            return None
        benchmark_reason = "no_benchmark"
        benchmark_df = pd.DataFrame({"symbol_cumprod": pd.Series(dtype="float64")})

    # PERF/MEMORY: Backtests can carry very wide `strategy_df` frames (positions, orders, debug
    # columns, etc.). QuantStats only needs the cash-flow-adjusted return series (preferred) or
    # enough information to derive it from portfolio value + external cash flows.
    strategy_columns = []
    for column in ("cash_adjusted_portfolio_value", "portfolio_value", "cash_adjustments_net_total", "return"):
        if column in strategy_df.columns:
            strategy_columns.append(column)

    if not strategy_columns:
        return None

    try:
        _strategy_df = strategy_df.loc[:, strategy_columns].copy()
    except Exception:
        return None

    if "symbol_cumprod" in benchmark_df.columns:
        _benchmark_df = benchmark_df.loc[:, ["symbol_cumprod"]].copy()
    else:
        # Maintain backward-compat for benchmark frames that don't include `symbol_cumprod`.
        _benchmark_df = pd.DataFrame(index=benchmark_df.index)
        _benchmark_df["symbol_cumprod"] = 1

    _strategy_df = _coerce_datetime_index_to_utc_naive(_strategy_df)
    _benchmark_df = _coerce_datetime_index_to_utc_naive(_benchmark_df)

    strategy_value_column = None
    if "cash_adjusted_portfolio_value" in _strategy_df.columns:
        strategy_value_column = "cash_adjusted_portfolio_value"
    elif "portfolio_value" in _strategy_df.columns:
        strategy_value_column = "portfolio_value"

    strategy_returns = None
    strategy_anchor_day = None
    if strategy_value_column is None and "return" in _strategy_df.columns:
        strategy_returns = pd.to_numeric(_strategy_df["return"], errors="coerce")
        strategy_returns = _coerce_datetime_index_to_utc_naive(strategy_returns)
        strategy_returns = strategy_returns.sort_index()
        strategy_returns = strategy_returns.groupby(level=0).last()
        strategy_returns = ((1.0 + strategy_returns).resample("D").prod(min_count=1) - 1.0).fillna(0.0)
        strategy_returns.name = "strategy"

    if strategy_returns is None:
        strategy_values = pd.to_numeric(_strategy_df[strategy_value_column], errors="coerce")
        strategy_values = strategy_values.sort_index().groupby(level=0).last().dropna()
        if strategy_values.empty:
            return None

        strategy_frame = pd.DataFrame({strategy_value_column: strategy_values})

        # Seed the resample with the true initial equity so that pct_change sees day 0 -> day 1 moves.
        # Preserve the initial cumulative external cash total as well so the first daily return does
        # not accidentally absorb initialize()-time deposits/withdrawals.
        first_strategy_idx = pd.to_datetime(strategy_values.index.min())
        initial_equity = strategy_values.loc[first_strategy_idx]

        if "cash_adjustments_net_total" in _strategy_df.columns:
            cash_adjustments = pd.to_numeric(_strategy_df["cash_adjustments_net_total"], errors="coerce")
            cash_adjustments = cash_adjustments.sort_index().groupby(level=0).last()
            strategy_frame["cash_adjustments_net_total"] = cash_adjustments
            initial_cash_adjustments_total = cash_adjustments.loc[first_strategy_idx]
        else:
            initial_cash_adjustments_total = 0.0

        anchor_idx = first_strategy_idx.normalize() - pd.Timedelta(microseconds=1)
        strategy_anchor_day = anchor_idx.normalize()
        anchor_row = pd.DataFrame(
            {
                strategy_value_column: [initial_equity],
                "cash_adjustments_net_total": [initial_cash_adjustments_total],
            },
            index=[anchor_idx],
        )
        strategy_frame = pd.concat([anchor_row, strategy_frame], axis=0, sort=True)
        strategy_frame = strategy_frame[~strategy_frame.index.duplicated(keep="last")]

        # Resample strategy and benchmark independently. Merging first can make a later
        # benchmark-only row win `.last()` for a date and erase that day's strategy move.
        strategy_daily = strategy_frame.resample("D").last()
        strategy_daily[strategy_value_column] = strategy_daily[strategy_value_column].ffill()

        cumulative_external_flows = None
        if "cash_adjustments_net_total" in strategy_daily.columns:
            strategy_daily["cash_adjustments_net_total"] = pd.to_numeric(
                strategy_daily["cash_adjustments_net_total"], errors="coerce"
            ).ffill().fillna(0.0)
            cumulative_external_flows = strategy_daily["cash_adjustments_net_total"]

        strategy_returns = cash_flow_adjusted_returns(
            strategy_daily[strategy_value_column],
            cumulative_external_flows,
        ).fillna(0.0)
        strategy_returns.name = "strategy"

    if "symbol_cumprod" in _benchmark_df.columns:
        benchmark_cumprod = pd.to_numeric(_benchmark_df["symbol_cumprod"], errors="coerce")
        benchmark_cumprod = benchmark_cumprod.sort_index().groupby(level=0).last().dropna()
        if benchmark_cumprod.empty:
            if not benchmark_optional:
                return None
            benchmark_reason = benchmark_reason or "no_benchmark"
            benchmark_returns = None
        else:
            benchmark_daily = benchmark_cumprod.resample("D").last().ffill()
            benchmark_returns = benchmark_daily.pct_change(fill_method=None).fillna(0.0)
            benchmark_returns = benchmark_returns.reindex(strategy_returns.index)
            if strategy_anchor_day is not None and strategy_anchor_day in benchmark_returns.index:
                benchmark_returns.loc[strategy_anchor_day] = 0.0
            if benchmark_returns.isna().any():
                logger.warning("Benchmark does not cover the strategy valuation window; comparison unavailable.")
                if not benchmark_optional:
                    return None
                benchmark_reason = "benchmark_does_not_cover_window"
                benchmark_returns = None
            else:
                benchmark_returns.name = "benchmark"
    else:
        benchmark_returns = pd.Series(0.0, index=strategy_returns.index, name="benchmark")

    if benchmark_returns is None:
        df_final = strategy_returns.to_frame()
    else:
        df_final = pd.concat([strategy_returns, benchmark_returns], axis=1)
    df_final.index = pd.to_datetime(df_final.index)
    df_final.index = df_final.index.tz_localize(None)

    # Tearsheet anchor (v4.5.1): the QuantStats cumulative-returns plot uses
    # `(1 + returns).cumprod() - 1`, so if the first day has a non-zero return
    # the Strategy line starts at that return (e.g. -4%) instead of at 0%. The
    # benchmark starts at 0 because its first-day pct_change is NaN→0, creating
    # a visual artifact where the blue Strategy line starts below the yellow
    # Benchmark line even though both should start at "portfolio allocated,
    # no move yet". Fix: prepend an explicit day-0 anchor at
    # `first_index - 1 calendar day` with both returns = 0, so the cumulative
    # curves share a common 0% starting point. Rob asked for this in the
    # 2026-04-20 tearsheet review.
    if not df_final.empty:
        first_strat = df_final["strategy"].iloc[0] if "strategy" in df_final.columns else 0
        first_bench = df_final["benchmark"].iloc[0] if "benchmark" in df_final.columns else 0
        # Only prepend if the first row has a non-zero return — otherwise the
        # anchor would be redundant.
        try:
            needs_anchor = (
                (pd.notna(first_strat) and float(first_strat) != 0.0)
                or (pd.notna(first_bench) and float(first_bench) != 0.0)
            )
        except Exception:
            needs_anchor = False
        if needs_anchor:
            anchor_index = df_final.index[0] - pd.Timedelta(days=1)
            anchor_row = pd.DataFrame(
                {column: [0.0] for column in df_final.columns},
                index=[anchor_index],
            )
            df_final = pd.concat([anchor_row, df_final], axis=0)
            df_final = df_final[~df_final.index.duplicated(keep="last")]

    if df_final.empty or df_final["strategy"].isnull().all():
        return None
    if "benchmark" in df_final.columns and df_final["benchmark"].isnull().all():
        if not benchmark_optional:
            return None
        df_final = df_final.drop(columns=["benchmark"])
        benchmark_reason = benchmark_reason or "no_benchmark"
    if benchmark_reason is not None:
        df_final.attrs["benchmark_unavailable_reason"] = benchmark_reason

    return df_final


def _total_return_with_two_decimals(shown, returns) -> object:
    """``shown`` with two decimals when it is the series' total return rounded to a whole percent.

    The report library prints Total Return without decimals ("2%") while every other row
    keeps two ("6.81%"), so a 1.67% result reads as 2%. The figure is refined only when the
    compounded return of ``returns`` rounds to the same whole percent; anything else
    (already has decimals, not a percent, or a different number) is returned unchanged.
    """
    if not isinstance(shown, str) or returns is None:
        return shown
    text = shown.strip()
    if not text.endswith("%") or "." in text:
        return shown
    try:
        whole = float(text[:-1].replace(",", ""))
        series = pd.to_numeric(pd.Series(returns), errors="coerce").dropna()
        if series.empty:
            return shown
        total = float((1.0 + series).prod() - 1.0) * 100.0
    except Exception:
        return shown
    if not math.isfinite(total) or f"{total:,.0f}%" != f"{whole:,.0f}%":
        return shown
    return f"{total:,.2f}%"


def _append_botspot_footer_to_tearsheet_html(tearsheet_file) -> None:
    """Add one footer line to a local tearsheet. Never on BotSpot, never raises."""
    try:
        if not tearsheet_file:
            return
        from lumibot.components.agents import botspot_hint

        footer = botspot_hint.tearsheet_footer_html()
        path = str(tearsheet_file)
        if not footer or not os.path.exists(path):
            return
        with open(path, "r", encoding="utf-8") as handle:
            contents = handle.read()
        if 'class="botspot-tip"' in contents:
            return
        if "</body>" in contents:
            contents = contents.replace("</body>", footer + "\n</body>", 1)
        else:
            contents += footer
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(contents)
    except Exception:
        return


def create_tearsheet(*args, **kwargs):
    """Build the QuantStats tearsheet, metrics JSON and summary frame for one backtest.

    Same arguments and outputs as before; two speed-ups that never change a number:
    the report stack import started in the background when the backtest began is joined
    here, and QuantStats drawdown tables are computed once per distinct series for the
    duration of this report (see ``lumibot.tools.report_speedups``).
    """
    from lumibot.tools import report_speedups

    report_speedups.wait_for_report_imports()
    save_tearsheet = kwargs.get("save_tearsheet", args[6] if len(args) > 6 else True)
    if not save_tearsheet:
        return _create_tearsheet_impl(*args, **kwargs)
    # Tearsheet plots always render off-screen to SVG/HTML files; temporarily use headless Agg
    # instead of interactive macOS/Tk GUI backends (saves ~200ms of Cocoa window/icon creation)
    # and always restore the caller's backend on exit so interactive sessions are unaffected.
    prev_backend = None
    switched_backend = False
    try:
        import matplotlib
        import matplotlib.pyplot as _plt

        cur_backend = matplotlib.get_backend()
        if str(cur_backend).lower() not in {"agg", "svg", "pdf", "ps", "cairo"} and not _plt.get_fignums():
            prev_backend = cur_backend
            _plt.switch_backend("Agg")
            switched_backend = True
    except Exception:
        prev_backend = None
        switched_backend = False
    try:
        with report_speedups.report_computation_cache():
            return _create_tearsheet_impl(*args, **kwargs)
    finally:
        if switched_backend and prev_backend:
            try:
                import matplotlib.pyplot as _plt

                _plt.close("all")
                _plt.switch_backend(prev_backend)
            except Exception:
                pass


def _create_tearsheet_impl(
    strategy_df: pd.DataFrame,
    strat_name: str,
    tearsheet_file: str,
    benchmark_df: pd.DataFrame,
    benchmark_asset,  # This is causing a circular import: Asset,
    show_tearsheet: bool,
    save_tearsheet: bool,
    risk_free_rate: float,
    strategy_parameters: dict = None,
    lumibot_version: str | None = None,
    backtesting_data_source: str | None = None,
    backtesting_data_sources: str | None = None,
    backtest_time_seconds: float | None = None,
    tearsheet_metrics_file: str | None = None,
    custom_metrics: dict | None = None,
):
    # If show tearsheet is False, then we don't want to open the tearsheet in the browser
    # IMS create the tearsheet even if we are not showinbg it
    if not save_tearsheet:
        logger.info("save_tearsheet is False, not creating the tearsheet file.")
        return

    logger.info("\nCreating tearsheet...")

    def _write_placeholder_tearsheet(reason: str) -> None:
        """Write a small HTML file explaining why QuantStats was skipped/failed."""
        try:
            placeholder = f"""<!doctype html>
<html>
  <head>
    <meta charset="utf-8" />
    <title>{strat_name} tearsheet unavailable</title>
  </head>
  <body>
    <h1>{strat_name}</h1>
    <p><strong>Tearsheet not generated.</strong></p>
    <p>{reason}</p>
  </body>
</html>
"""
            with open(str(tearsheet_file), "w", encoding="utf-8") as f:
                f.write(placeholder)
        except Exception as exc:  # pragma: no cover
            logger.warning("Failed to write placeholder tearsheet to %s: %s", tearsheet_file, exc)

    def _write_tearsheet_metrics_json(reason: str, scalar_metrics: dict | None = None) -> None:
        """Write a minimal machine-readable tearsheet metrics artifact."""
        if not tearsheet_metrics_file:
            return
        payload = {
            "metadata": {
                "summary_only": True,
                "status": "unavailable",
                "reason": reason,
            },
            "scalar_metrics": scalar_metrics or {},
        }
        try:
            with open(str(tearsheet_metrics_file), "w", encoding="utf-8") as handle:
                json.dump(payload, handle, indent=2)
        except Exception as exc:  # pragma: no cover
            logger.warning(
                "Failed to write placeholder tearsheet metrics JSON to %s: %s",
                tearsheet_metrics_file,
                exc,
            )

    # The strategy's own numbers never depend on a benchmark: a missing or non-overlapping
    # benchmark only removes the comparison, and the metrics file says so.
    df_final = _prepare_tearsheet_returns(strategy_df, benchmark_df, benchmark_optional=True)

    if df_final is None:
        logger.warning("No data to create tearsheet; writing placeholder and skipping QuantStats.")
        _write_placeholder_tearsheet("Insufficient data to compute strategy/benchmark return series for this window.")
        _write_tearsheet_metrics_json("insufficient_data")
        return

    # Uncomment for debugging
    # _df1.to_csv(f"df1.csv")
    # _df2.to_csv(f"df2.csv")
    # df.to_csv(f"df.csv")
    # df_final.to_csv(f"df_final.csv")

    benchmark_unavailable_reason = df_final.attrs.get("benchmark_unavailable_reason")
    if "benchmark" in df_final.columns and benchmark_unavailable_reason is None:
        if df_final["benchmark"].dropna().nunique() <= 1 and df_final["strategy"].dropna().nunique() > 1:
            # A benchmark that never moves cannot be compared with; keep the strategy's numbers.
            benchmark_unavailable_reason = "benchmark_is_flat"
            df_final = df_final.drop(columns=["benchmark"])
    has_benchmark = "benchmark" in df_final.columns
    # Set the name of the benchmark column so that quantstats can use it in the report.
    # df_final["benchmark"] returns a new Series each time, so rename it once on the captured Series.
    benchmark_series = (
        df_final["benchmark"].rename(str(benchmark_asset))
        if has_benchmark and benchmark_asset is not None
        else (df_final["benchmark"] if has_benchmark else None)
    )

    bm_text = f"Compared to {benchmark_asset}" if benchmark_asset and has_benchmark else ""
    title = f"{strat_name} {bm_text}".strip()

    # QuantStats (via seaborn/scipy) can raise (e.g., LinAlgError) when the return series is
    # degenerate, such as no trades and a flat portfolio value. In these cases we must not
    # crash the backtest; write a placeholder tearsheet instead.
    strategy_returns = df_final["strategy"].dropna()
    benchmark_returns = df_final["benchmark"].dropna() if has_benchmark else strategy_returns
    if strategy_returns.empty or benchmark_returns.empty or strategy_returns.nunique() <= 1 or benchmark_returns.nunique() <= 1:
        logger.warning(
            "Not enough return variation to generate QuantStats tearsheet (strategy unique=%d, benchmark unique=%d); writing placeholder.",
            int(strategy_returns.nunique()) if not strategy_returns.empty else 0,
            int(benchmark_returns.nunique()) if not benchmark_returns.empty else 0,
        )
        _write_placeholder_tearsheet("Return series is flat/degenerate (often caused by zero trades).")
        _write_tearsheet_metrics_json("degenerate_returns")
        return

    '''
    # Check if all the values are equal to 0
    if df_final["benchmark"].sum() == 0:
        logger.error("Not enough data to create a tearsheet, at least 2 days of data are required. Skipping")
        return

    # Check if all the values are equal to 0
    if df_final["strategy"].sum() == 0:
        logger.error("Not enough data to create a tearsheet, at least 2 days of data are required. Skipping")
        return
    '''
    # Run quantstats reports surpressing any logs because it can be noisy for no reason
    try:
        with open(os.devnull, "w") as f, contextlib.redirect_stdout(f), contextlib.redirect_stderr(f):
            result = qs.reports.html(
                df_final["strategy"],
                benchmark_series,
                title=title,
                output=tearsheet_file,
                download_filename=tearsheet_file,  # Consider if you need a different name for clarity
                rf=risk_free_rate,
                parameters=strategy_parameters,
                lumibot_version=lumibot_version,
                backtesting_data_source=backtesting_data_source,
                backtesting_data_sources=backtesting_data_sources,
                backtest_time_seconds=backtest_time_seconds,
                custom_metrics=custom_metrics,
                # match_dates=False preserves the day-0 anchor row that
                # _prepare_tearsheet_returns prepends (both strategy and
                # benchmark at return=0). QuantStats' default _match_dates
                # truncates to the first non-zero return in either series,
                # which drops our anchor and makes the Strategy line start at
                # day-1's drawdown instead of 0%. The returns and benchmark
                # series are already date-aligned by _prepare_tearsheet_returns
                # so we don't need _match_dates to do anything.
                match_dates=False,
            )
    except Exception as exc:
        # QuantStats can fail on short windows when seaborn tries to fit a KDE on
        # near-singular data. Retry once with the histogram KDE disabled so we still
        # produce a useful tearsheet for short/deterministic windows.
        message = str(exc)
        logger.warning("QuantStats tearsheet generation failed: %s", message)

        retried = False
        if any(token in message for token in ("gaussian_kde", "singular", "covariance matrix")):
            try:
                import quantstats_lumi._plotting.core as _qs_core
                import quantstats_lumi.plots as _qs_plots
                import quantstats_lumi.utils as _qs_utils

                def _histogram_no_kde(
                    returns,
                    benchmark=None,
                    resample="ME",
                    fontname="Arial",
                    grayscale=False,
                    figsize=(10, 5),
                    ylabel=True,
                    subtitle=True,
                    compounded=True,
                    savefig=None,
                    show=True,
                    prepare_returns=True,
                ):
                    if prepare_returns:
                        returns = _qs_utils._prepare_returns(returns)
                        if benchmark is not None:
                            benchmark = _qs_utils._prepare_returns(benchmark)

                    if resample == "W":
                        title_prefix = "Weekly "
                    elif resample == "ME":
                        title_prefix = "Monthly "
                    elif resample == "Q":
                        title_prefix = "Quarterly "
                    elif resample == "YE":
                        title_prefix = "Annual "
                    else:
                        title_prefix = ""

                    return _qs_core.plot_histogram(
                        returns,
                        benchmark,
                        resample=resample,
                        grayscale=grayscale,
                        fontname=fontname,
                        title="Distribution of %sReturns" % title_prefix,
                        kde=False,
                        figsize=figsize,
                        ylabel=ylabel,
                        subtitle=subtitle,
                        compounded=compounded,
                        savefig=savefig,
                        show=show,
                    )

                _qs_plots.histogram = _histogram_no_kde

                with open(os.devnull, "w") as f, contextlib.redirect_stdout(f), contextlib.redirect_stderr(f):
                    result = qs.reports.html(
                        df_final["strategy"],
                        benchmark_series,
                        title=title,
                        output=tearsheet_file,
                        download_filename=tearsheet_file,
                        rf=risk_free_rate,
                        parameters=strategy_parameters,
                        lumibot_version=lumibot_version,
                        backtesting_data_source=backtesting_data_source,
                        backtesting_data_sources=backtesting_data_sources,
                        backtest_time_seconds=backtest_time_seconds,
                        custom_metrics=custom_metrics,
                        match_dates=False,  # preserve day-0 anchor (see primary path for rationale)
                    )
                retried = True
            except Exception as retry_exc:
                logger.warning("QuantStats retry (disable KDE) failed: %s", retry_exc)

        if not retried:
            _write_placeholder_tearsheet(f"QuantStats error: {exc}")
            _write_tearsheet_metrics_json(f"quantstats_error: {exc}")
            return

    def _coerce_tearsheet_metric_value(value):
        if value is None:
            return None
        if isinstance(value, Decimal):
            return float(value)
        if isinstance(value, np.generic):
            return value.item()
        if pd.isna(value):
            return None
        return value

    def _append_custom_metrics_to_tearsheet_html_if_missing() -> None:
        """Keep custom metrics visible when QuantStats omits them."""
        if not custom_metrics or not isinstance(custom_metrics, dict) or not tearsheet_file:
            return
        try:
            tearsheet_path = str(tearsheet_file)
            if not os.path.exists(tearsheet_path):
                return
            with open(tearsheet_path, "r", encoding="utf-8") as handle:
                contents = handle.read()

            metric_items = [
                (str(key), _coerce_tearsheet_metric_value(value))
                for key, value in custom_metrics.items()
                if str(key).strip()
            ]
            if not metric_items:
                return
            if all(label in contents for label, _ in metric_items):
                return

            rows = "\n".join(
                "<tr>"
                f"<td>{html.escape(label)}</td>"
                f"<td>{html.escape(str(value))}</td>"
                "</tr>"
                for label, value in metric_items
            )
            custom_section = f"""
<section class="custom-metrics">
  <h2>Custom Metrics</h2>
  <table>
    <tbody>
{rows}
    </tbody>
  </table>
</section>
"""
            if "</body>" in contents:
                contents = contents.replace("</body>", custom_section + "\n</body>", 1)
            else:
                contents += custom_section
            with open(tearsheet_path, "w", encoding="utf-8") as handle:
                handle.write(contents)
        except Exception as exc:
            logger.warning("Failed to append custom metrics to tearsheet HTML: %s", exc)

    def _write_tearsheet_metrics_json_fallback() -> None:
        with open(os.devnull, "w") as f, contextlib.redirect_stdout(f), contextlib.redirect_stderr(f):
            metrics_df = qs.reports.metrics(
                df_final["strategy"],
                benchmark_series,
                rf=risk_free_rate,
                display=False,
                custom_metrics=custom_metrics,
                match_dates=False,
            )

        if not isinstance(metrics_df, pd.DataFrame) or metrics_df.empty:
            raise ValueError("quantstats_lumi.reports.metrics did not return a metrics DataFrame")

        metric_col = "Metric" if "Metric" in metrics_df.columns else None
        value_columns = [col for col in metrics_df.columns if col != metric_col]
        if not value_columns:
            raise ValueError("metrics DataFrame did not contain any value columns")

        strategy_col = "Strategy" if "Strategy" in value_columns else value_columns[-1]
        benchmark_col = next((col for col in value_columns if col != strategy_col), None)

        scalar_metrics: dict[str, object] = {}
        benchmark_scalar_metrics: dict[str, object] = {}
        iterable = metrics_df.iterrows()
        for idx, row in iterable:
            metric_name = row.get(metric_col) if metric_col else idx
            if metric_name is None or str(metric_name).strip() == "":
                continue
            metric_name = str(metric_name)
            scalar_metrics[metric_name] = _coerce_tearsheet_metric_value(row.get(strategy_col))
            if benchmark_col is not None:
                benchmark_scalar_metrics[metric_name] = _coerce_tearsheet_metric_value(row.get(benchmark_col))

        if isinstance(custom_metrics, dict):
            for key, value in custom_metrics.items():
                metric_name = str(key).strip()
                if metric_name:
                    scalar_metrics[metric_name] = _coerce_tearsheet_metric_value(value)

        payload = {
            "metadata": {
                "summary_only": True,
                "status": "ok",
                "source": "metrics_fallback",
            },
            "scalar_metrics": scalar_metrics,
        }
        if benchmark_scalar_metrics and has_benchmark:
            payload["benchmark_scalar_metrics"] = benchmark_scalar_metrics

        with open(str(tearsheet_metrics_file), "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2)

    _append_custom_metrics_to_tearsheet_html_if_missing()
    _append_botspot_footer_to_tearsheet_html(tearsheet_file)

    # Generate machine-readable tearsheet metrics JSON alongside the HTML tearsheet.
    if tearsheet_metrics_file:
        try:
            metrics_json_fn = getattr(qs.reports, "metrics_json", None)
            if callable(metrics_json_fn):
                with open(os.devnull, "w") as f, contextlib.redirect_stdout(f), contextlib.redirect_stderr(f):
                    metrics_json_fn(
                        df_final["strategy"],
                        benchmark_series,
                        rf=risk_free_rate,
                        output=tearsheet_metrics_file,
                        summary_only=True,
                        custom_metrics=custom_metrics,
                        match_dates=False,
                    )
            else:
                _write_tearsheet_metrics_json_fallback()
            if benchmark_unavailable_reason is not None:
                # Say that the comparison is missing and why; the strategy numbers stand.
                with open(str(tearsheet_metrics_file), "r", encoding="utf-8") as handle:
                    written = json.load(handle)
                if isinstance(written, dict):
                    metadata = written.get("metadata")
                    if not isinstance(metadata, dict):
                        metadata = {}
                        written["metadata"] = metadata
                    metadata.setdefault("status", "ok")
                    metadata["benchmark"] = {"status": "unavailable", "reason": benchmark_unavailable_reason}
                    written.pop("benchmark_scalar_metrics", None)
                    with open(str(tearsheet_metrics_file), "w", encoding="utf-8") as handle:
                        json.dump(written, handle, indent=2)
            logger.info("Tearsheet metrics JSON saved to %s", tearsheet_metrics_file)
        except Exception as exc:
            logger.warning("Failed to generate tearsheet metrics JSON: %s", exc)
            _write_tearsheet_metrics_json(f"metrics_json_error: {exc}")

    # Total Return keeps two decimals like the other rows (returned frame, which becomes
    # the tearsheet CSV, metrics JSON, and the HTML tearsheet).
    try:
        strategy_total_return_before = None
        strategy_total_return_after = None
        benchmark_total_return_before = None
        benchmark_total_return_after = None
        if isinstance(result, pd.DataFrame) and "Total Return" in result.index:
            strategy_column = "Strategy" if "Strategy" in result.columns else result.columns[-1]
            for column in result.columns:
                series = df_final["strategy"] if column == strategy_column else benchmark_series
                before = result.loc["Total Return", column]
                refined = _total_return_with_two_decimals(before, series)
                result.loc["Total Return", column] = refined
                if column == strategy_column:
                    strategy_total_return_before = before
                    strategy_total_return_after = refined
                else:
                    benchmark_total_return_before = before
                    benchmark_total_return_after = refined
        if tearsheet_metrics_file and os.path.exists(str(tearsheet_metrics_file)):
            with open(str(tearsheet_metrics_file), "r", encoding="utf-8") as handle:
                written = json.load(handle)
            changed = False
            for key, series in (("scalar_metrics", df_final["strategy"]), ("benchmark_scalar_metrics", benchmark_series)):
                block = written.get(key) if isinstance(written, dict) else None
                if isinstance(block, dict) and "Total Return" in block:
                    before = block["Total Return"]
                    refined = _total_return_with_two_decimals(before, series)
                    if refined != before:
                        block["Total Return"] = refined
                        changed = True
                    if key == "scalar_metrics" and strategy_total_return_after is None:
                        strategy_total_return_before = before
                        strategy_total_return_after = refined
                    elif key == "benchmark_scalar_metrics" and benchmark_total_return_after is None:
                        benchmark_total_return_before = before
                        benchmark_total_return_after = refined
            if changed:
                with open(str(tearsheet_metrics_file), "w", encoding="utf-8") as handle:
                    json.dump(written, handle, indent=2)
        if (
            tearsheet_file
            and os.path.exists(str(tearsheet_file))
            and (
                (strategy_total_return_before and strategy_total_return_after != strategy_total_return_before)
                or (benchmark_total_return_before and benchmark_total_return_after != benchmark_total_return_before)
            )
        ):
            with open(str(tearsheet_file), "r", encoding="utf-8") as handle:
                html_contents = handle.read()
            updated_html = html_contents
            if (
                isinstance(strategy_total_return_before, str)
                and isinstance(strategy_total_return_after, str)
                and strategy_total_return_after != strategy_total_return_before
            ):
                # Refine hero KPI box (`Total Return` -> `<h2>40%</h2>` -> `<h2>39.93%</h2>`).
                updated_html = re.sub(
                    r'(<div\s+class="metric-title">\s*Total Return\b.*?</div>\s*<h2>)\s*'
                    + re.escape(strategy_total_return_before)
                    + r'(\s*</h2>)',
                    lambda m: f"{m.group(1)}{strategy_total_return_after}{m.group(2)}",
                    updated_html,
                    count=1,
                    flags=re.DOTALL,
                )

            def _table_column_order(html_text: str) -> tuple[int | None, int | None]:
                """Return (benchmark_cell_idx, strategy_cell_idx) inside the metrics table row."""
                header_match = re.search(
                    r'<table[^>]*>\s*<thead[^>]*>.*?<tr[^>]*>(.*?)</tr>',
                    html_text,
                    flags=re.DOTALL | re.IGNORECASE,
                )
                if header_match:
                    headers = [
                        re.sub(r'<[^>]+>', '', cell).strip().lower()
                        for cell in re.findall(r'<th[^>]*>(.*?)</th>', header_match.group(1), flags=re.DOTALL | re.IGNORECASE)
                    ]
                    if len(headers) >= 3 and headers[0] == "metric":
                        # QuantStats renders Metric | Benchmark | Strategy when a benchmark is present.
                        if headers[1] == "strategy":
                            return (2, 1)
                        return (1, 2)
                return (1, 2)

            bench_col_idx, strat_col_idx = _table_column_order(updated_html)

            def _refine_total_return_row(match: re.Match) -> str:
                row_html = match.group(0)
                cell_matches = list(re.finditer(r'(<td[^>]*>\s*)(.*?)(\s*</td>)', row_html, flags=re.DOTALL))
                if len(cell_matches) < 2:
                    return row_html

                replacements: dict[int, tuple[str, str]] = {}
                if len(cell_matches) == 2:
                    if (
                        isinstance(strategy_total_return_before, str)
                        and isinstance(strategy_total_return_after, str)
                        and strategy_total_return_after != strategy_total_return_before
                    ):
                        replacements[1] = (strategy_total_return_before, strategy_total_return_after)
                else:
                    if (
                        bench_col_idx is not None
                        and bench_col_idx < len(cell_matches)
                        and isinstance(benchmark_total_return_before, str)
                        and isinstance(benchmark_total_return_after, str)
                        and benchmark_total_return_after != benchmark_total_return_before
                    ):
                        replacements[bench_col_idx] = (benchmark_total_return_before, benchmark_total_return_after)
                    if (
                        strat_col_idx is not None
                        and strat_col_idx < len(cell_matches)
                        and isinstance(strategy_total_return_before, str)
                        and isinstance(strategy_total_return_after, str)
                        and strategy_total_return_after != strategy_total_return_before
                    ):
                        replacements[strat_col_idx] = (strategy_total_return_before, strategy_total_return_after)

                if not replacements:
                    return row_html

                out_parts = []
                cursor = 0
                for idx_cell, cell_match in enumerate(cell_matches):
                    out_parts.append(row_html[cursor : cell_match.start()])
                    target = replacements.get(idx_cell)
                    if target is not None and cell_match.group(2).strip() == target[0]:
                        out_parts.append(f"{cell_match.group(1)}{target[1]}{cell_match.group(3)}")
                    else:
                        out_parts.append(cell_match.group(0))
                    cursor = cell_match.end()
                out_parts.append(row_html[cursor:])
                return "".join(out_parts)

            updated_html = re.sub(
                r'<tr[^>]*>\s*<td[^>]*>\s*Total Return\s*</td>.*?</tr>',
                _refine_total_return_row,
                updated_html,
                count=1,
                flags=re.DOTALL,
            )
            if updated_html != html_contents:
                with open(str(tearsheet_file), "w", encoding="utf-8") as handle:
                    handle.write(updated_html)
    except Exception as exc:
        logger.warning("Could not refine the Total Return display: %s", exc)

    disable_ui = _env_flag_enabled("LUMIBOT_DISABLE_UI", default=False) or bool(os.environ.get("PYTEST_CURRENT_TEST"))

    if show_tearsheet and not disable_ui:
        url = "file://" + os.path.abspath(str(tearsheet_file))
        webbrowser.open(url)

    return result


_WAIT_FOR_RISK_FREE_PREFETCH = None


def get_risk_free_rate(dt: datetime = None):
    # A backtest starts downloading this series in the background; join it so the lookup
    # reads the freshly cached series instead of downloading it a second time.
    global _WAIT_FOR_RISK_FREE_PREFETCH
    if _WAIT_FOR_RISK_FREE_PREFETCH is None:
        from lumibot.tools.report_speedups import wait_for_risk_free_prefetch

        _WAIT_FOR_RISK_FREE_PREFETCH = wait_for_risk_free_prefetch

    _WAIT_FOR_RISK_FREE_PREFETCH()
    try:
        result = yh.get_risk_free_rate(dt=dt)
    except Exception as e:
        logger.error(f"Error getting the risk free rate: {e}")
        result = 0

    return 0 if result is None else result
