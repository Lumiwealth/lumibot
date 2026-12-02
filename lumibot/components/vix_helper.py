from __future__ import annotations

import datetime
import traceback
from datetime import timedelta
from importlib import import_module

""" 
    Description
    -----------

    This is a general component for working with the VIX. It can be used to check the 
    VIX, VIX 1D, VIX RSI, VIX percentile values and more.
"""


class _LazyModule:
    __slots__ = ("_module_name", "_module")

    def __init__(self, module_name: str):
        object.__setattr__(self, "_module_name", module_name)
        object.__setattr__(self, "_module", None)

    def _load(self):
        module = object.__getattribute__(self, "_module")
        if module is None:
            module = import_module(object.__getattribute__(self, "_module_name"))
            object.__setattr__(self, "_module", module)
        return module

    def __getattr__(self, name):
        return getattr(self._load(), name)

    def __setattr__(self, name, value):
        setattr(self._load(), name, value)

    def __delattr__(self, name):
        if name in {"_module_name", "_module"}:
            object.__delattr__(self, name)
        else:
            delattr(self._load(), name)


pd = _LazyModule("pandas")
np = _LazyModule("numpy")
yf = _LazyModule("yfinance")
stats = _LazyModule("scipy.stats")
_TA_MODULE = None


def _get_ta_module():
    # Lazy-load pandas_ta_classic on the first RSI call so importing VixHelper
    # does not pull NumPy/pandas-ta into startup paths that never compute RSI.
    global _TA_MODULE
    if _TA_MODULE is None:
        np = import_module("numpy")
        if not hasattr(np, "NaN"):
            np.NaN = np.nan
        _TA_MODULE = import_module("pandas_ta_classic")
    return _TA_MODULE

class VixHelper:
    def __init__(self, strategy) -> None:
        """ 
            Initialize the VIX helper with the given strategy.

            Parameters
            ----------
            strategy : Strategy
                The strategy to use for the VIX helper.

            Returns
            -------
            None
        """
        self.strategy = strategy

        # Set the initial values for the variables
        self.last_historical_vix_update = None
        self.last_historical_vix_1d_update = None
        self.last_historical_gvz_update = None
        self._series_index_cache = {}
        self._today_date_cache = None

    def _ensure_series_arrays(self, attr_name: str, df):
        """Cache (id(df), len(df), index_ns, open_arr, close_arr, idx_tz) for O(log N) searchsorted lookups."""
        cached = self._series_index_cache.get(attr_name)
        n = len(df)
        if cached is not None and cached[0] is df and cached[1] == n:
            return cached[2], cached[3], cached[4], cached[5]
        idx = df.index
        if not isinstance(idx, pd.DatetimeIndex):
            df.index = pd.to_datetime(idx)
            idx = df.index
        if not idx.is_monotonic_increasing:
            df.sort_index(inplace=True)
            idx = df.index
        try:
            ns_idx = idx.as_unit("ns")
        except (AttributeError, TypeError):
            ns_idx = idx
        index_ns = ns_idx.asi8
        open_arr = df["Open"].to_numpy() if "Open" in df.columns else None
        close_arr = df["Close"].to_numpy() if "Close" in df.columns else None
        idx_tz = idx.tz
        self._series_index_cache[attr_name] = (df, n, index_ns, open_arr, close_arr, idx_tz)
        return index_ns, open_arr, close_arr, idx_tz

    _EPOCH_UTC = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)

    @staticmethod
    def _datetime_to_index_ns(dt_val, idx_tz) -> int:
        """Convert a datetime/Timestamp to int64 nanoseconds matching ``idx_tz`` safely across DST."""
        if idx_tz is not None and isinstance(dt_val, datetime.datetime) and not isinstance(dt_val, pd.Timestamp):
            if dt_val.tzinfo is not None:
                # Exact integer ns epoch without float rounding or boxing pd.Timestamp
                delta = dt_val - VixHelper._EPOCH_UTC
                return ((delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds) * 1_000
        ts = pd.Timestamp(dt_val)
        if idx_tz is not None:
            if ts.tzinfo is None:
                from lumibot.tools.helpers import safe_tz_localize

                ts = safe_tz_localize(ts, idx_tz)
            else:
                ts = ts.tz_convert(idx_tz)
        elif ts.tzinfo is not None:
            ts = ts.tz_localize(None)
        return int(ts.value)

    def _lookup_series_scalar(self, attr_name: str, df, current_dt, use_open: bool):
        """Exact O(log N) equivalent of ``df.loc[df.index.asof(target)]['Open'|'Close']``."""
        index_ns, open_arr, close_arr, idx_tz = self._ensure_series_arrays(attr_name, df)
        if len(index_ns) == 0:
            return None, False
        target_dt = current_dt if use_open else (current_dt - timedelta(days=1))
        target_ns = self._datetime_to_index_ns(target_dt, idx_tz)
        pos = int(np.searchsorted(index_ns, target_ns, side="right")) - 1
        if pos < 0:
            return None, False
        arr = open_arr if use_open else close_arr
        if arr is None:
            return None, False
        return arr[pos], True

    def _lookup_series_window(self, attr_name: str, df, dt_val, window: int, use_open: bool):
        """Exact O(log N) equivalent of ``df.loc[nearest - timedelta(days=window):nearest]['Open'|'Close'].tolist()``."""
        index_ns, open_arr, close_arr, idx_tz = self._ensure_series_arrays(attr_name, df)
        if len(index_ns) == 0:
            return None, False
        target_dt = dt_val if use_open else (dt_val - timedelta(days=1))
        target_ns = self._datetime_to_index_ns(target_dt, idx_tz)
        end_pos = int(np.searchsorted(index_ns, target_ns, side="right")) - 1
        if end_pos < 0:
            return None, False
        nearest_ns = int(index_ns[end_pos])
        start_ns = nearest_ns - int(window) * 86_400_000_000_000
        start_pos = int(np.searchsorted(index_ns, start_ns, side="left"))
        arr = open_arr if use_open else close_arr
        if arr is None:
            return None, False
        return arr[start_pos : end_pos + 1].tolist(), True

    def check_max_vix_1d(self, dt, max_vix_1d, use_open=False):
        """
        Check if the VIX 1D is too high. If it is, log a message, add a marker to the chart, and return True.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to check the VIX 1D value.
        max_vix_1d : float
            The maximum VIX 1D value to create a condor.
        use_open : bool
            Whether to use the open price of the underlying asset to get the VIX

        Returns
        -------
        bool
            True if the VIX 1D is too high, False otherwise.
        """
        # Get the VIX 1D value
        vix_1d = self.get_vix_1d_value(dt, use_open=use_open)

        # Plot the VIX 1D value
        self.strategy.add_line("vix_1d", vix_1d)

        # Check if the VIX 1D is greater than the maximum VIX 1D
        if max_vix_1d is not None and vix_1d > max_vix_1d:
            # Log message that the VIX 1D is too high
            self.strategy.log_message(
                f"VIX 1D is too high: {vix_1d} which is greater than the max of {max_vix_1d}",
                color="yellow", broadcast=True
            )

            # Add a marker to the chart
            self.strategy.add_marker(
                "vix_1d_too_high", symbol="circle", color="blue", detail_text=f"VIX 1D too high: {vix_1d}"
            )

            return True

        # Log message that the VIX 1D is within the limits
        self.strategy.log_message(
            f"VIX 1D is within the limits: {vix_1d} which is less than the max of {max_vix_1d}",
            color="green", broadcast=True
        )

        return False

    def check_min_vix_1d(self, dt, min_vix_1d, use_open=False):
        """
        Check if the VIX 1D is too low. If it is, log a message, add a marker to the chart, and return True.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to check the VIX 1D value.
        min_vix_1d : float
            The minimum VIX 1D value to create a condor.

        Returns
        -------
        bool
            True if the VIX 1D is too low, False otherwise.
        """
        # Get the VIX 1D value
        vix_1d = self.get_vix_1d_value(dt, use_open=use_open)

        # Check if the VIX 1D is greater than the minimum VIX 1D
        if min_vix_1d is not None and vix_1d < min_vix_1d:
            # Log message that the VIX 1D is too low
            self.strategy.log_message(
                f"VIX 1D is too low: {vix_1d} which is less than the min of {min_vix_1d}",
                color="yellow", broadcast=True
            )

            # Add a marker to the chart
            self.strategy.add_marker(
                "vix_1d_too_low", symbol="circle", color="blue", detail_text=f"VIX 1D too low: {vix_1d}"
            )

            return True

        return False

    def check_max_vix_percentile(self, dt, max_vix_percentile, vix_percentile_window, use_open=False):
        """
        Check if the VIX is too high based on the percentile. If it is, log a message, add a marker to the chart, and return True.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to check the VIX value.
        max_vix_percentile : float
            The maximum VIX percentile value to create a condor.
        vix_percentile_window : int
            The window (in days) to calculate the VIX percentile.
        use_open : bool
            Whether to use the open price of the underlying asset to get the VIX value.

        Returns
        -------
        bool
            True if the VIX is too high based on the percentile, False otherwise.
        """
        # Check if the max VIX percentile is not None
        if max_vix_percentile is None:
            return False

        # Check if the VIX percentile window is not None
        if vix_percentile_window is None:
            return False

        # Get the VIX percentile value
        vix_percentile = self.get_vix_percentile(dt, vix_percentile_window, use_open=use_open)

        # Check if the VIX percentile is not None
        if vix_percentile is None:
            return False

        # Check if the VIX is greater than the maximum VIX percentile
        if max_vix_percentile is not None and vix_percentile > max_vix_percentile:
            # Log message that the VIX is too high based on the percentile
            self.strategy.log_message(
                f"VIX is too high based on the percentile: {vix_percentile} which is greater than the max of {max_vix_percentile}",
                color="yellow", broadcast=True
            )

            # Add a marker to the chart
            self.strategy.add_marker(
                "vix_percentile_too_high", symbol="circle", color="blue", detail_text=f"VIX too high based on the percentile: {vix_percentile}"
            )

            return True

        # Log message that the VIX is within the limits based on the percentile
        self.strategy.log_message(
            f"VIX is within the limits based on the percentile: {vix_percentile} which is less than the max of {max_vix_percentile}",
            color="green", broadcast=True
        )

        return False

    def get_vix_percentile(self, dt, window, use_open=False):
        """
        Get the VIX percentile value for the given window.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to get the VIX percentile value.
        window : int
            The window (in days) to calculate the VIX percentile.
        use_open : bool
            Whether to use the open price of the underlying asset to get the VIX

        Returns
        -------
        float
            The VIX percentile value.
        """
        # Check if dt is not None
        if dt is None:
            return None

        # Check if window is not None
        if window is None:
            return None

        # Get the VIX values for the window
        vix_values = self.get_vix_values(dt, window, use_open=use_open)

        # Check if vix_values is not None
        if vix_values is None or len(vix_values) == 0:
            return None

        # Get the current VIX value
        vix = self.get_vix_value(dt, use_open=use_open)
        if vix is None:
            return None

        # Get the VIX percentile value
        vix_percentile = stats.percentileofscore(vix_values, vix)

        # Add a marker to the chart
        self.strategy.add_marker(
            "vix_percentile", symbol="square", color="blue", value=vix_percentile, detail_text=f"VIX percentile: {vix_percentile}"
        )

        return vix_percentile

    def check_max_vix(self, dt, max_vix, use_open=False):
        """
        Check if the VIX is too high. If it is, log a message, add a marker to the chart, and return True.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to check the VIX value.
        max_vix : float
            The maximum VIX value to create a condor.
        use_open : bool
            Whether to use the open price of the underlying asset to get the VIX value.

        Returns
        -------
        bool
            True if the VIX is too high, False otherwise.
        """
        # Get the VIX value
        vix = self.get_vix_value(dt, use_open=use_open)

        # Plot the VIX value
        if vix is not None:
            self.strategy.add_line("vix", vix)
            self.strategy.add_marker("vix", symbol="square", color="blue", detail_text=f"VIX: {vix}", value=vix)

        # Check if the VIX is greater than the maximum VIX
        if vix is None or max_vix is None:
            return False
        if vix > max_vix:
            # Log message that the VIX is too high
            self.strategy.log_message(
                f"VIX is too high: {vix} which is greater than the max of {max_vix}",
                color="yellow", broadcast=True
            )

            # Add a marker to the chart
            self.strategy.add_marker(
                "vix_too_high", symbol="circle", color="blue", detail_text=f"VIX too high: {vix}"
            )

            return True

        # Log message that the VIX is within the limits
        self.strategy.log_message(
            f"VIX is within the limits: {vix} which is less than the max of {max_vix}",
            color="green", broadcast=True
        )

        return False

    def check_min_vix(self, dt, min_vix, use_open=False):
        """
        Check if the VIX is too low. If it is, log a message, add a marker to the chart, and return True.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to check the VIX value.
        min_vix : float
            The minimum VIX value to create a condor.
        use_open : bool
            Whether to use the open price of the underlying asset to get the VIX value.

        Returns
        -------
        bool
            True if the VIX is too low, False otherwise.
        """
        # Get the VIX value
        vix = self.get_vix_value(dt, use_open=use_open)

        if vix is None or min_vix is None:
            return False

        if vix < min_vix:
            # Log message that the VIX is too low
            self.strategy.log_message(
                f"VIX is too low: {vix} which is less than the min of {min_vix}",
                color="yellow", broadcast=True
            )

            # Add a marker to the chart
            self.strategy.add_marker(
                "vix_too_low", symbol="circle", color="blue", detail_text=f"VIX too low: {vix}"
            )

            return True

        return False

    def check_max_vix_rsi(self, dt, max_vix_rsi, rsi_window=14, use_open=False):
        """
        Check if the VIX RSI is too high. If it is, log a message, add a marker to the chart, and return True.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to check the VIX RSI value.
        max_vix_rsi : float
            The maximum VIX RSI value to create a condor.
        rsi_window : int
            The window (in days) to calculate the VIX RSI.
        use_open : bool
            Whether to use the open price of the underlying asset to get the VIX RSI value.

        Returns
        -------
        bool
            True if the VIX RSI is too high, False otherwise.
        """
        # If max VIX RSI is None, then return False
        if max_vix_rsi is None:
            return False

        # Get the VIX RSI value
        vix_rsi = self.get_vix_rsi_value(dt, rsi_window, use_open=use_open)

        if vix_rsi is None:
            return False

        # Plot the VIX RSI value
        self.strategy.add_line("vix_rsi", vix_rsi)

        # Check if the VIX RSI is greater than the maximum VIX RSI
        if max_vix_rsi is not None and vix_rsi > max_vix_rsi:
            # Log message that the VIX RSI is too high
            self.strategy.log_message(
                f"VIX RSI is too high: {vix_rsi} which is greater than the max of {max_vix_rsi}",
                color="yellow", broadcast=True
            )

            # Add a marker to the chart
            self.strategy.add_marker(
                "vix_rsi_too_high", symbol="circle", color="blue", detail_text=f"VIX RSI too high: {vix_rsi}"
            )

            return True

        # Log message that the VIX RSI is within the limits
        self.strategy.log_message(
            f"VIX RSI is within the limits: {vix_rsi} which is less than the max of {max_vix_rsi}",
            color="green", broadcast=True
        )

        return False

    def get_vix_rsi_value(self, dt, window=14, use_open=False):
        """
        Get the VIX RSI value for the given datetime.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to get the VIX RSI value.
        window : int
            The window (in days) to calculate the VIX RSI.
        use_open : bool
            Whether to use the open price of the underlying asset to get the VIX RSI value.

        Returns
        -------
        float
            The VIX RSI value.
        """
        # Check if dt is not None
        if dt is None:
            return None

        # Data window. Get a 60% larger window for the VIX RSI calculation because of weekends and holidays
        download_window = int(window * 1.6)

        # Get the VIX values for the window
        vix_values = self.get_vix_values(dt, download_window, use_open=use_open)

        # Check if vix_values is not None
        if vix_values is None or len(vix_values) == 0:
            return None

        # Convert the list to a pandas DataFrame
        vix_df = pd.DataFrame(vix_values, columns=['VIX'])

        # Calculate the RSI
        vix_df['RSI'] = _get_ta_module().rsi(vix_df['VIX'], length=window)

        # Get the last VIX RSI value
        vix_rsi = vix_df['RSI'].iloc[-1]

        return vix_rsi

    def get_vix_values(self, dt, window, use_open=False):
        """
        Get the VIX values for the given window.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to get the VIX values.
        window : int
            The window (in days) to calculate the VIX values.
        use_open : bool
            Whether to use the open price of the VIX.

        Returns
        -------
        list
            The VIX values for the window.
        """
        # Check if the window is None
        if window is None:
            return None

        # Check if the current date is None
        if dt is None:
            return None

        # If the current date is None, then return a super high value so it doesn't trigger trades
        if dt is None:
            return None

        try:
            # Get the actual dt for the current date to speed this up for backtesting
            actual_date = datetime.date.today()

            # Check if the historical VIX data is up to date
            if (
                self.last_historical_vix_update is not None
                and self.last_historical_vix_update.date() == actual_date
                and hasattr(self, "historical_vix")
            ):
                values, ok = self._lookup_series_window("historical_vix", self.historical_vix, dt, window, use_open)
                if ok:
                    return values
                raise KeyError("No historical VIX row at or before requested datetime")

            vix = yf.Ticker("^VIX")
            self.historical_vix = vix.history(period="max")

            # Set the Date column as the index
            self.historical_vix.index = pd.to_datetime(self.historical_vix.index)

            # Set the last historical VIX date as the current date
            self.last_historical_vix_update = datetime.datetime.now()

            values, ok = self._lookup_series_window("historical_vix", self.historical_vix, dt, window, use_open)
            if ok:
                return values
            raise KeyError("No historical VIX row at or before requested datetime")

        except Exception as e:
            self.strategy.log_message(f"ERROR: Failed to fetch live VIX values: {e}", color="red", broadcast=True)
            return None

    def get_vix_value(self, current_dt=None, use_open=False):
        """
        Get the VIX value for the current date.

        Parameters
        ----------
        current_dt : datetime.datetime
            The current datetime to get the VIX value.
        use_open : bool
            Whether to use the open price of the VIX.

        Returns
        -------
        float
            The VIX value for the current date.
        """

        # If the current date is None, then return a super high value so it doesn't trigger trades
        if current_dt is None:
            return None

        try:
            # Check if the historical VIX data is up to date
            actual_date = datetime.date.today()
            if (
                self.last_historical_vix_update is not None
                and self.last_historical_vix_update.date() == actual_date
                and hasattr(self, "historical_vix")
            ):
                vix_val, ok = self._lookup_series_scalar("historical_vix", self.historical_vix, current_dt, use_open)
                if ok:
                    return vix_val
                return None

            vix = yf.Ticker("^VIX")
            self.historical_vix = vix.history(period="max")

            # Set the Date column as the index
            self.historical_vix.index = pd.to_datetime(self.historical_vix.index)

            # Set the last historical VIX date as the current date
            self.last_historical_vix_update = datetime.datetime.now()

            vix_val, ok = self._lookup_series_scalar("historical_vix", self.historical_vix, current_dt, use_open)
            if not ok:
                return None

            # Add a marker to the chart to show the VIX value
            self.strategy.add_marker(
                "vix_value",
                value=vix_val,
                symbol="square",
                color="blue",
            )

            return vix_val

        except Exception as e:
            self.strategy.log_message(f"ERROR: Failed to fetch live VIX value: {e}", color="red", broadcast=True)
            return None  # Return None if unable to fetch

    def get_vix_1d_value(self, current_dt=None, use_open=False):
        """
        Get the VIX 1D value for the current date.

        Parameters
        ----------
        current_dt : datetime.datetime
            The current datetime to get the VIX 1D value.
        use_open : bool
            Whether to use the open price of the VIX 1D.

        Returns
        -------
        float
            The VIX 1D value for the current date.
        """

        # If the current date is None, then return a super high value so it doesn't trigger trades
        if current_dt is None:
            return 1000

        try:
            actual_date = datetime.date.today()
            if (
                self.last_historical_vix_1d_update is not None
                and self.last_historical_vix_1d_update.date() == actual_date
                and hasattr(self, "historical_vix_1d")
            ):
                vix_val, ok = self._lookup_series_scalar("historical_vix_1d", self.historical_vix_1d, current_dt, use_open)
                if ok:
                    return vix_val
                return 1000

            vix_1d = yf.Ticker("^VIX1D")
            self.historical_vix_1d = vix_1d.history(period="max")

            # Set the Date column as the index
            self.historical_vix_1d.index = pd.to_datetime(self.historical_vix_1d.index)

            # Set the last historical VIX 1D date as the current date
            self.last_historical_vix_1d_update = datetime.datetime.now()

            vix_val, ok = self._lookup_series_scalar("historical_vix_1d", self.historical_vix_1d, current_dt, use_open)
            if not ok:
                return 1000

            # Add a marker to the chart to show the VIX 1D value
            self.strategy.add_marker(
                "vix_1d_value",
                value=vix_val,
                symbol="square",
                color="blue",
            )

            return vix_val

        except Exception as e:
            # Get the traceback
            self.strategy.log_message(f"ERROR: Failed to fetch live VIX 1D value: {e}", color="red", broadcast=True)
            return 1000

    def get_gvz_value(self, current_dt=None, use_open=False):
        """
        Get the GVZ value for the current date.

        Parameters
        ----------
        current_dt : datetime.datetime
            The current datetime to get the GVZ value.
        use_open : bool
            Whether to use the open price of the GVZ.

        Returns
        -------
        float
            The GVZ value for the current date.
        """

        # If the current date is None, then return a super high value so it doesn't trigger trades
        if current_dt is None:
            return 1000

        try:
            actual_date = datetime.date.today()

            # Check if the historical GVZ data is up to date
            if (
                self.last_historical_gvz_update is not None
                and self.last_historical_gvz_update.date() == actual_date
                and hasattr(self, "historical_gvz")
            ):
                gvz_val, ok = self._lookup_series_scalar("historical_gvz", self.historical_gvz, current_dt, use_open)
                if ok:
                    return gvz_val
                return 1000

            gvz = yf.Ticker("^GVZ")
            self.historical_gvz = gvz.history(period="max")

            # Set the Date column as the index
            self.historical_gvz.index = pd.to_datetime(self.historical_gvz.index)

            # Set the last historical GVZ date as the current date
            self.last_historical_gvz_update = datetime.datetime.now()

            gvz_val, ok = self._lookup_series_scalar("historical_gvz", self.historical_gvz, current_dt, use_open)
            if not ok:
                return 1000

            # Add a marker to the chart to show the GVZ value
            self.strategy.add_marker(
                "gvz_value",
                value=gvz_val,
                symbol="square",
                color="blue",
            )

            return gvz_val

        except Exception as e:
            # Get the traceback
            self.strategy.log_message(f"ERROR: Failed to fetch live GVZ value: {e}", color="red", broadcast=True)
            traceback.print_exc()
            return 1000

    def check_max_gvz(self, dt, max_gvz, use_open=False):
        """
        Check if the GVZ is too high. If it is, log a message, add a marker to the chart, and return True.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to check the GVZ value.
        max_gvz : float
            The maximum GVZ value to create a condor.
        use_open : bool
            Whether to use the open price of the GVZ.

        Returns
        -------
        bool
            True if the GVZ is too high, False otherwise.
        """
        # Get the GVZ value
        gvz = self.get_gvz_value(dt, use_open=use_open)

        # Plot the GVZ value
        if gvz is not None:
            self.strategy.add_line("gvz", gvz)
            self.strategy.add_marker("gvz", symbol="square", color="blue", detail_text=f"GVZ: {gvz}", value=gvz)

        # Check if the GVZ is greater than the maximum GVZ
        if gvz is None or max_gvz is None:
            return False
        if gvz > max_gvz:
            # Log message that the GVZ is too high
            self.strategy.log_message(
                f"GVZ is too high: {gvz} which is greater than the max of {max_gvz}",
                color="yellow", broadcast=True
            )

            # Add a marker to the chart
            self.strategy.add_marker(
                "gvz_too_high", symbol="circle", color="blue", detail_text=f"GVZ too high: {gvz}"
            )

            return True

        # Log message that the GVZ is within the limits
        self.strategy.log_message(
            f"GVZ is within the limits: {gvz} which is less than the max of {max_gvz}",
            color="green", broadcast=True
        )

        return False

    def check_min_gvz(self, dt, min_gvz, use_open=False):
        """
        Check if the GVZ is too low. If it is, log a message, add a marker to the chart, and return True.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to check the GVZ value.
        min_gvz : float
            The minimum GVZ value to create a condor.
        use_open : bool
            Whether to use the open price of the GVZ.

        Returns
        -------
        bool
            True if the GVZ is too low, False otherwise.
        """
        # Get the GVZ value
        gvz = self.get_gvz_value(dt, use_open=use_open)

        if gvz is None or min_gvz is None:
            return False
        if gvz < min_gvz:
            # Log message that the GVZ is too low
            self.strategy.log_message(
                f"GVZ is too low: {gvz} which is less than the min of {min_gvz}",
                color="yellow", broadcast=True
            )

            # Add a marker to the chart
            self.strategy.add_marker(
                "gvz_too_low", symbol="circle", color="blue", detail_text=f"GVZ too low: {gvz}"
            )

            return True

        return False

    def check_max_gvz_percentile(self, dt, max_gvz_percentile, gvz_percentile_window, use_open=False):
        """
        Check if the GVZ is too high based on the percentile. If it is, log a message, add a marker to the chart, and return True.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to check the GVZ value.
        max_gvz_percentile : float
            The maximum GVZ percentile value to create a condor.
        gvz_percentile_window : int
            The window (in days) to calculate the GVZ percentile.
        use_open : bool
            Whether to use the open price of the GVZ.

        Returns
        -------
        bool
            True if the GVZ is too high based on the percentile, False otherwise.
        """
        # Check if the max GVZ percentile is not None
        if max_gvz_percentile is None:
            return False

        # Check if the GVZ percentile window is not None
        if gvz_percentile_window is None:
            return False

        # Get the GVZ percentile value
        gvz_percentile = self.get_gvz_percentile(dt, gvz_percentile_window, use_open=use_open)

        # Check if the GVZ percentile is not None
        if gvz_percentile is None:
            return False

        # Check if the GVZ is greater than the maximum GVZ percentile
        if max_gvz_percentile is not None and gvz_percentile > max_gvz_percentile:
            # Log message that the GVZ is too high based on the percentile
            self.strategy.log_message(
                f"GVZ is too high based on the percentile: {gvz_percentile} which is greater than the max of {max_gvz_percentile}",
                color="yellow", broadcast=True
            )

            # Add a marker to the chart
            self.strategy.add_marker(
                "gvz_percentile_too_high", symbol="circle", color="blue", detail_text=f"GVZ too high based on the percentile: {gvz_percentile}"
            )

            return True

        return False

    def get_gvz_percentile(self, dt, window, use_open=False):
        """
        Get the GVZ percentile value for the given window.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to get the GVZ percentile value.
        window : int
            The window (in days) to calculate the GVZ percentile.
        use_open : bool
            Whether to use the open price of the GVZ

        Returns
        -------
        float
            The GVZ percentile value.
        """
        # Check if dt is not None
        if dt is None:
            return None

        # Check if window is not None
        if window is None:
            return None

        # Get the GVZ values for the window
        gvz_values = self.get_gvz_values(dt, window, use_open=use_open)

        if gvz_values is None or len(gvz_values) == 0:
            return None

        gvz = self.get_gvz_value(dt, use_open=use_open)
        if gvz is None:
            return None

        # Get the GVZ percentile value
        gvz_percentile = stats.percentileofscore(gvz_values, gvz)

        # Add a marker to the chart
        self.strategy.add_marker(
            "gvz_percentile", symbol="square", color="blue", value=gvz_percentile, detail_text=f"GVZ percentile: {gvz_percentile}"
        )

        return gvz_percentile

    def get_gvz_values(self, dt, window, use_open=False):
        """
        Get the GVZ values for the given window.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to get the GVZ values.
        window : int
            The window (in days) to calculate the GVZ values.
        use_open : bool
            Whether to use the open price of the GVZ.

        Returns
        -------
        list
            The GVZ values for the window.
        """
        # Check if the window is None
        if window is None:
            return None

        # Check if the current date is None
        if dt is None:
            return None

        if dt is None:
            return None

        try:
            actual_date = datetime.date.today()

            # Check if the historical GVZ data is up to date
            if (
                self.last_historical_gvz_update is not None
                and self.last_historical_gvz_update.date() == actual_date
                and hasattr(self, "historical_gvz")
            ):
                values, ok = self._lookup_series_window("historical_gvz", self.historical_gvz, dt, window, use_open)
                if ok:
                    return values
                raise KeyError("No historical GVZ row at or before requested datetime")

            gvz = yf.Ticker("^GVZ")
            self.historical_gvz = gvz.history(period="max")

            # Set the Date column as the index
            self.historical_gvz.index = pd.to_datetime(self.historical_gvz.index)

            # Set the last historical GVZ date as the current date
            self.last_historical_gvz_update = datetime.datetime.now()

            values, ok = self._lookup_series_window("historical_gvz", self.historical_gvz, dt, window, use_open)
            if ok:
                return values
            raise KeyError("No historical GVZ row at or before requested datetime")

        except Exception as e:
            self.strategy.log_message(f"ERROR: Failed to fetch live GVZ values: {e}", color="red", broadcast=True)
            return None

    def get_gvz_rsi_value(self, dt, window=14, use_open=False):
        """
        Get the GVZ RSI value for the given datetime.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to get the GVZ RSI value.
        window : int
            The window (in days) to calculate the GVZ RSI.
        use_open : bool
            Whether to use the open price of the GVZ RSI value.

        Returns
        -------
        float
            The GVZ RSI value.
        """
        # Check if dt is not None
        if dt is None:
            return None

        # Data window. Get a 60% larger window for the GVZ RSI calculation because of weekends and holidays
        download_window = int(window * 1.6)

        # Get the GVZ values for the window
        gvz_values = self.get_gvz_values(dt, download_window, use_open=use_open)

        if gvz_values is None or len(gvz_values) == 0:
            return None

        # Convert the list to a pandas DataFrame
        gvz_df = pd.DataFrame(gvz_values, columns=['GVZ'])

        # Calculate the RSI
        gvz_df['RSI'] = _get_ta_module().rsi(gvz_df['GVZ'], length=window)

        # Get the last GVZ RSI value
        gvz_rsi = gvz_df['RSI'].iloc[-1]

        return gvz_rsi

    def check_max_vix_1d(self, dt, max_vix_1d, use_open=False):
        """
        Check if the VIX 1D is too high. If it is, log a message, add a marker to the chart, and return True.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to check the VIX 1D value.
        max_vix_1d : float
            The maximum VIX 1D value to create a condor.
        use_open : bool
            Whether to use the open price of the underlying asset to get the VIX

        Returns
        -------
        bool
            True if the VIX 1D is too high, False otherwise.
        """
        # Get the VIX 1D value
        vix_1d = self.get_vix_1d_value(dt, use_open=use_open)

        # Plot the VIX 1D value
        self.strategy.add_line("vix_1d", vix_1d)

        # Check if the VIX 1D is greater than the maximum VIX 1D
        if max_vix_1d is not None and vix_1d > max_vix_1d:
            # Log message that the VIX 1D is too high
            self.strategy.log_message(
                f"VIX 1D is too high: {vix_1d} which is greater than the max of {max_vix_1d}",
                color="yellow", broadcast=True
            )

            # Add a marker to the chart
            self.strategy.add_marker(
                "vix_1d_too_high", symbol="circle", color="blue", detail_text=f"VIX 1D too high: {vix_1d}"
            )

            return True

        # Log message that the VIX 1D is within the limits
        self.strategy.log_message(
            f"VIX 1D is within the limits: {vix_1d} which is less than the max of {max_vix_1d}",
            color="green", broadcast=True
        )

        return False

    def check_min_vix_1d(self, dt, min_vix_1d, use_open=False):
        """
        Check if the VIX 1D is too low. If it is, log a message, add a marker to the chart, and return True.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to check the VIX 1D value.
        min_vix_1d : float
            The minimum VIX 1D value to create a condor.

        Returns
        -------
        bool
            True if the VIX 1D is too low, False otherwise.
        """
        # Get the VIX 1D value
        vix_1d = self.get_vix_1d_value(dt, use_open=use_open)

        # Check if the VIX 1D is greater than the minimum VIX 1D
        if min_vix_1d is not None and vix_1d < min_vix_1d:
            # Log message that the VIX 1D is too low
            self.strategy.log_message(
                f"VIX 1D is too low: {vix_1d} which is less than the min of {min_vix_1d}",
                color="yellow", broadcast=True
            )

            # Add a marker to the chart
            self.strategy.add_marker(
                "vix_1d_too_low", symbol="circle", color="blue", detail_text=f"VIX 1D too low: {vix_1d}"
            )

            return True

        return False

    def check_max_vix_percentile(self, dt, max_vix_percentile, vix_percentile_window, use_open=False):
        """
        Check if the VIX is too high based on the percentile. If it is, log a message, add a marker to the chart, and return True.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to check the VIX value.
        max_vix_percentile : float
            The maximum VIX percentile value to create a condor.
        vix_percentile_window : int
            The window (in days) to calculate the VIX percentile.
        use_open : bool
            Whether to use the open price of the underlying asset to get the VIX value.

        Returns
        -------
        bool
            True if the VIX is too high based on the percentile, False otherwise.
        """
        # Check if the max VIX percentile is not None
        if max_vix_percentile is None:
            return False

        # Check if the VIX percentile window is not None
        if vix_percentile_window is None:
            return False

        # Get the VIX percentile value
        vix_percentile = self.get_vix_percentile(dt, vix_percentile_window, use_open=use_open)

        # Check if the VIX percentile is not None
        if vix_percentile is None:
            return False

        # Check if the VIX is greater than the maximum VIX percentile
        if max_vix_percentile is not None and vix_percentile > max_vix_percentile:
            # Log message that the VIX is too high based on the percentile
            self.strategy.log_message(
                f"VIX is too high based on the percentile: {vix_percentile} which is greater than the max of {max_vix_percentile}",
                color="yellow", broadcast=True
            )

            # Add a marker to the chart
            self.strategy.add_marker(
                "vix_percentile_too_high", symbol="circle", color="blue", detail_text=f"VIX too high based on the percentile: {vix_percentile}"
            )

            return True

        # Log message that the VIX is within the limits based on the percentile
        self.strategy.log_message(
            f"VIX is within the limits based on the percentile: {vix_percentile} which is less than the max of {max_vix_percentile}",
            color="green", broadcast=True
        )

        return False

    def get_vix_percentile(self, dt, window, use_open=False):
        """
        Get the VIX percentile value for the given window.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to get the VIX percentile value.
        window : int
            The window (in days) to calculate the VIX percentile.
        use_open : bool
            Whether to use the open price of the underlying asset to get the VIX

        Returns
        -------
        float
            The VIX percentile value.
        """
        # Check if dt is not None
        if dt is None:
            return None

        # Check if window is not None
        if window is None:
            return None

        # Get the VIX values for the window
        vix_values = self.get_vix_values(dt, window, use_open=use_open)

        # Check if vix_values is not None
        if vix_values is None or len(vix_values) == 0:
            return None

        # Get the current VIX value
        vix = self.get_vix_value(dt, use_open=use_open)
        if vix is None:
            return None

        # Get the VIX percentile value
        vix_percentile = stats.percentileofscore(vix_values, vix)

        # Add a marker to the chart
        self.strategy.add_marker(
            "vix_percentile", symbol="square", color="blue", value=vix_percentile, detail_text=f"VIX percentile: {vix_percentile}"
        )

        return vix_percentile

    def check_max_vix(self, dt, max_vix, use_open=False):
        """
        Check if the VIX is too high. If it is, log a message, add a marker to the chart, and return True.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to check the VIX value.
        max_vix : float
            The maximum VIX value to create a condor.
        use_open : bool
            Whether to use the open price of the underlying asset to get the VIX value.

        Returns
        -------
        bool
            True if the VIX is too high, False otherwise.
        """
        # Get the VIX value
        vix = self.get_vix_value(dt, use_open=use_open)

        # Plot the VIX value
        if vix is not None:
            self.strategy.add_line("vix", vix)
            self.strategy.add_marker("vix", symbol="square", color="blue", detail_text=f"VIX: {vix}", value=vix)

        # Check if the VIX is greater than the maximum VIX
        if vix is None or max_vix is None:
            return False
        if vix > max_vix:
            # Log message that the VIX is too high
            self.strategy.log_message(
                f"VIX is too high: {vix} which is greater than the max of {max_vix}",
                color="yellow", broadcast=True
            )

            # Add a marker to the chart
            self.strategy.add_marker(
                "vix_too_high", symbol="circle", color="blue", detail_text=f"VIX too high: {vix}"
            )

            return True

        # Log message that the VIX is within the limits
        self.strategy.log_message(
            f"VIX is within the limits: {vix} which is less than the max of {max_vix}",
            color="green", broadcast=True
        )

        return False

    def check_min_vix(self, dt, min_vix, use_open=False):
        """
        Check if the VIX is too low. If it is, log a message, add a marker to the chart, and return True.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to check the VIX value.
        min_vix : float
            The minimum VIX value to create a condor.
        use_open : bool
            Whether to use the open price of the underlying asset to get the VIX value.

        Returns
        -------
        bool
            True if the VIX is too low, False otherwise.
        """
        # Get the VIX value
        vix = self.get_vix_value(dt, use_open=use_open)

        if vix is None or min_vix is None:
            return False

        if vix < min_vix:
            # Log message that the VIX is too low
            self.strategy.log_message(
                f"VIX is too low: {vix} which is less than the min of {min_vix}",
                color="yellow", broadcast=True
            )

            # Add a marker to the chart
            self.strategy.add_marker(
                "vix_too_low", symbol="circle", color="blue", detail_text=f"VIX too low: {vix}"
            )

            return True

        return False

    def check_max_vix_rsi(self, dt, max_vix_rsi, rsi_window=14, use_open=False):
        """
        Check if the VIX RSI is too high. If it is, log a message, add a marker to the chart, and return True.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to check the VIX RSI value.
        max_vix_rsi : float
            The maximum VIX RSI value to create a condor.
        rsi_window : int
            The window (in days) to calculate the VIX RSI.
        use_open : bool
            Whether to use the open price of the underlying asset to get the VIX RSI value.

        Returns
        -------
        bool
            True if the VIX RSI is too high, False otherwise.
        """
        # If max VIX RSI is None, then return False
        if max_vix_rsi is None:
            return False

        # Get the VIX RSI value
        vix_rsi = self.get_vix_rsi_value(dt, rsi_window, use_open=use_open)

        if vix_rsi is None:
            return False

        # Plot the VIX RSI value
        self.strategy.add_line("vix_rsi", vix_rsi)

        # Check if the VIX RSI is greater than the maximum VIX RSI
        if max_vix_rsi is not None and vix_rsi > max_vix_rsi:
            # Log message that the VIX RSI is too high
            self.strategy.log_message(
                f"VIX RSI is too high: {vix_rsi} which is greater than the max of {max_vix_rsi}",
                color="yellow", broadcast=True
            )

            # Add a marker to the chart
            self.strategy.add_marker(
                "vix_rsi_too_high", symbol="circle", color="blue", detail_text=f"VIX RSI too high: {vix_rsi}"
            )

            return True

        # Log message that the VIX RSI is within the limits
        self.strategy.log_message(
            f"VIX RSI is within the limits: {vix_rsi} which is less than the max of {max_vix_rsi}",
            color="green", broadcast=True
        )

        return False

    def get_vix_rsi_value(self, dt, window=14, use_open=False):
        """
        Get the VIX RSI value for the given datetime.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to get the VIX RSI value.
        window : int
            The window (in days) to calculate the VIX RSI.
        use_open : bool
            Whether to use the open price of the underlying asset to get the VIX RSI value.

        Returns
        -------
        float
            The VIX RSI value.
        """
        # Check if dt is not None
        if dt is None:
            return None

        # Data window. Get a 60% larger window for the VIX RSI calculation because of weekends and holidays
        download_window = int(window * 1.6)

        # Get the VIX values for the window
        vix_values = self.get_vix_values(dt, download_window, use_open=use_open)

        # Check if vix_values is not None
        if vix_values is None or len(vix_values) == 0:
            return None

        # Convert the list to a pandas DataFrame
        vix_df = pd.DataFrame(vix_values, columns=['VIX'])

        # Calculate the RSI
        vix_df['RSI'] = _get_ta_module().rsi(vix_df['VIX'], length=window)

        # Get the last VIX RSI value
        vix_rsi = vix_df['RSI'].iloc[-1]

        return vix_rsi

    def get_gvz_value(self, current_dt=None, use_open=False):
        """
        Get the GVZ value for the current date.

        Parameters
        ----------
        current_dt : datetime.datetime
            The current datetime to get the GVZ value.
        use_open : bool
            Whether to use the open price of the GVZ.

        Returns
        -------
        float
            The GVZ value for the current date.
        """

        # If the current date is None, then return a super high value so it doesn't trigger trades
        if current_dt is None:
            return 1000

        try:
            actual_date = datetime.date.today()

            # Check if the historical GVZ data is up to date
            if (
                self.last_historical_gvz_update is not None
                and self.last_historical_gvz_update.date() == actual_date
                and hasattr(self, "historical_gvz")
            ):
                gvz_val, ok = self._lookup_series_scalar("historical_gvz", self.historical_gvz, current_dt, use_open)
                if ok:
                    return gvz_val
                return 1000

            gvz = yf.Ticker("^GVZ")
            self.historical_gvz = gvz.history(period="max")

            # Set the Date column as the index
            self.historical_gvz.index = pd.to_datetime(self.historical_gvz.index)

            # Set the last historical GVZ date as the current date
            self.last_historical_gvz_update = datetime.datetime.now()

            gvz_val, ok = self._lookup_series_scalar("historical_gvz", self.historical_gvz, current_dt, use_open)
            if not ok:
                return 1000

            # Add a marker to the chart to show the GVZ value
            self.strategy.add_marker(
                "gvz_value",
                value=gvz_val,
                symbol="square",
                color="blue",
            )

            return gvz_val

        except Exception as e:
            # Get the traceback
            self.strategy.log_message(f"ERROR: Failed to fetch live GVZ value: {e}", color="red", broadcast=True)
            traceback.print_exc()
            return 1000

    def get_gvz_percentile(self, dt, window, use_open=False):
        """
        Get the GVZ percentile value for the given window.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to get the GVZ percentile value.
        window : int
            The window (in days) to calculate the GVZ percentile.
        use_open : bool
            Whether to use the open price of the GVZ

        Returns
        -------
        float
            The GVZ percentile value.
        """
        # Check if dt is not None
        if dt is None:
            return None

        # Check if window is not None
        if window is None:
            return None

        # Get the GVZ values for the window
        gvz_values = self.get_gvz_values(dt, window, use_open=use_open)

        if gvz_values is None or len(gvz_values) == 0:
            return None

        gvz = self.get_gvz_value(dt, use_open=use_open)
        if gvz is None:
            return None

        # Get the GVZ percentile value
        gvz_percentile = stats.percentileofscore(gvz_values, gvz)

        # Add a marker to the chart
        self.strategy.add_marker(
            "gvz_percentile", symbol="square", color="blue", value=gvz_percentile, detail_text=f"GVZ percentile: {gvz_percentile}"
        )

        return gvz_percentile

    def check_max_gvz(self, dt, max_gvz, use_open=False):
        """
        Check if the GVZ is too high. If it is, log a message, add a marker to the chart, and return True.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to check the GVZ value.
        max_gvz : float
            The maximum GVZ value to create a condor.
        use_open : bool
            Whether to use the open price of the GVZ.

        Returns
        -------
        bool
            True if the GVZ is too high, False otherwise.
        """
        # Get the GVZ value
        gvz = self.get_gvz_value(dt, use_open=use_open)

        # Plot the GVZ value
        if gvz is not None:
            self.strategy.add_line("gvz", gvz)
            self.strategy.add_marker("gvz", symbol="square", color="blue", detail_text=f"GVZ: {gvz}", value=gvz)

        # Check if the GVZ is greater than the maximum GVZ
        if gvz is None or max_gvz is None:
            return False
        if gvz > max_gvz:
            # Log message that the GVZ is too high
            self.strategy.log_message(
                f"GVZ is too high: {gvz} which is greater than the max of {max_gvz}",
                color="yellow", broadcast=True
            )

            # Add a marker to the chart
            self.strategy.add_marker(
                "gvz_too_high", symbol="circle", color="blue", detail_text=f"GVZ too high: {gvz}"
            )

            return True

        # Log message that the GVZ is within the limits
        self.strategy.log_message(
            f"GVZ is within the limits: {gvz} which is less than the max of {max_gvz}",
            color="green", broadcast=True
        )

        return False

    def check_min_gvz(self, dt, min_gvz, use_open=False):
        """
        Check if the GVZ is too low. If it is, log a message, add a marker to the chart, and return True.

        Parameters
        ----------
        dt : datetime.datetime
            The datetime to check the GVZ value.
        min_gvz : float
            The minimum GVZ value to create a condor.
        use_open : bool
            Whether to use the open price of the GVZ.

        Returns
        -------
        bool
            True if the GVZ is too low, False otherwise.
        """
        # Get the GVZ value
        gvz = self.get_gvz_value(dt, use_open=use_open)

        if gvz is None or min_gvz is None:
            return False
        if gvz < min_gvz:
            # Log message that the GVZ is too low
            self.strategy.log_message(
                f"GVZ is too low: {gvz} which is less than the min of {min_gvz}",
                color="yellow", broadcast=True
            )

            # Add a marker to the chart
            self.strategy.add_marker(
                "gvz_too_low", symbol="circle", color="blue", detail_text=f"GVZ too low: {gvz}"
            )

            return True

        return False
