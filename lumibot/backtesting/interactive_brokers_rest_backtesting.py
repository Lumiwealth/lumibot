import logging
import uuid
from datetime import datetime, timedelta
from typing import Optional

import pandas as pd

from lumibot.data_sources import PandasData
from lumibot.entities import Asset, Data
import lumibot.tools.ibkr_helper as ibkr_helper
from lumibot.constants import LUMIBOT_DEFAULT_PYTZ
from lumibot.tools.helpers import parse_timestep_qty_and_unit, safe_tz_localize
from lumibot.tools.data_downloader_queue_client import set_queue_client_id
from lumibot.tools.ibkr_equity_basis import EquityBasisError, EquityBasisSnapshot, assert_same_basis, equity_basis_from_frame
from lumibot.tools.frame_metadata import share_frame_attrs

logger = logging.getLogger(__name__)

_USD_FOREX = Asset("USD", "forex")


class InteractiveBrokersRESTBacktesting(PandasData):
    """Backtesting data source that fetches historical data from IBKR via the Data Downloader.

    IMPORTANT:
    - Uses the Client Portal Gateway (REST) style via the shared Data Downloader.
    - Implements local parquet caching under `LUMIBOT_CACHE_FOLDER/ibkr/...` with optional S3 mirroring.
    - Focuses on 1-minute+ bars (seconds are intentionally out of scope for now).
    """

    MIN_TIMESTEP = "minute"
    ALLOW_DAILY_TIMESTEP = True
    SOURCE = "InteractiveBrokersREST"
    PREFER_NATIVE_DAY_BARS_FOR_STOCK_INDEX = True

    def record_history_requirement(self, *, asset, timestep, requested_bars, bars, timeshift=None):
        from lumibot.tools.ibkr_history_health import record_required_history

        if not timeshift:
            from lumibot.tools.ibkr_history_health import record_backtest_availability_requirement

            record_backtest_availability_requirement(asset=asset, timestep=timestep, when=self.get_datetime(),
                                                     history_as_of=getattr(self, "_history_as_of", None))
        frame = bars.pandas_df.tail(requested_bars) if bars is not None else None
        record_required_history(asset=asset, timestep=timestep, requested_bars=requested_bars,
                                frame=frame, when=self.get_datetime())

    def mark_continuous_future_root(self, symbol: object) -> None:
        root = str(symbol or "").strip().upper()
        if root:
            roots = getattr(self, "_cont_future_roots", None)
            if roots is None:
                roots = set()
                self._cont_future_roots = roots
            roots.add(root)

    def resolve_order_asset(self, order, positions):
        from lumibot.tools.ibkr_order_contract import resolve_order_contract

        order_asset = getattr(order, "asset", None)
        order_quote = getattr(order, "quote", None)
        order_exchange = getattr(order, "exchange", None) or getattr(self, "exchange", None)
        self._sync_futures_contract_metadata(order_asset, quote=order_quote, exchange=order_exchange)
        order_type = self._normalize_asset_type(getattr(order_asset, "asset_type", ""))
        if order_type == "cont_future" or (
            order_type == "future"
            and getattr(order_asset, "expiration", None) is None
            and getattr(order_asset, "auto_expiry", None)
        ):
            self.mark_continuous_future_root(getattr(order_asset, "symbol", ""))
        order_q_key = self._normalize_futures_quote_key(order_quote)
        order_e_key = self._normalize_futures_exchange_key(order_exchange, getattr(self, "exchange", None))
        scoped_positions = [
            pos
            for pos in (positions or [])
            if self._normalize_futures_quote_key(getattr(pos, "quote", None)) == order_q_key
            and self._normalize_futures_exchange_key(getattr(pos, "exchange", None), getattr(self, "exchange", None))
            == order_e_key
        ]
        resolved = resolve_order_contract(
            asset=order.asset, side=order.side, quantity=order.quantity, positions=scoped_positions, when=self.get_datetime()
        )
        self._sync_futures_contract_metadata(resolved, quote=order_quote, exchange=order_exchange)
        return resolved

    def symbol_not_found(self, asset) -> bool:
        """True when IBKR has no contract for this symbol (used to word a no-data failure)."""
        from lumibot.tools.ibkr_helper import symbol_not_found

        return symbol_not_found(asset)

    def record_missing_valuation(self, asset):
        from lumibot.tools.ibkr_history_health import record_required_history

        record_required_history(asset=asset, timestep="valuation", requested_bars=1, frame=None,
                                when=self.get_datetime(), requirement="valuation")

    def __init__(
        self,
        datetime_start: datetime,
        datetime_end: datetime,
        pandas_data=None,
        *,
        exchange: Optional[str] = None,
        history_source: Optional[str] = None,
        **kwargs,
    ):
        super().__init__(datetime_start=datetime_start, datetime_end=datetime_end, pandas_data=pandas_data, **kwargs)
        self._timestep = self.MIN_TIMESTEP
        self.exchange = exchange
        self.history_source = history_source
        self._history_as_of = ibkr_helper._ibkr_history_now_utc()
        # Set when a delayed intraday IBKR fetch moved datetime_end to the feed cutoff.
        self.feed_cutoff_end = None
        self._feed_safe_end = None
        self._delayed_tail_clamp_logged = False
        self._equity_basis_snapshots: dict[str, EquityBasisSnapshot] = {}

        unique_id = uuid.uuid4().hex[:8]
        strategy_name = kwargs.get("name", "Backtest")
        client_id = f"{strategy_name}_{unique_id}"
        set_queue_client_id(client_id)
        logger.info("[IBKR][QUEUE] Set client_id for queue fairness: %s", client_id)

        # Set data_source to self since this class acts as its own DataSource.
        self.data_source = self
        # Track which (asset, quote, timestep) series have been fully loaded for the backtest window.
        # Without this, PandasData's default behavior can end up seeding only a couple of bars
        # (e.g., `length=2` in strategy code) and then portfolio mark-to-market gets "stuck"
        # forward-filling the last available price for the rest of the run.
        self._fully_loaded_series: set[tuple] = set()
        self._prefetch_start_by_series: dict[tuple, datetime] = {}
        self._prefetch_end_by_series: dict[tuple, datetime] = {}
        self._empty_prefetch_series: set[tuple] = set()
        self._cont_future_roots: set[str] = set()

    @staticmethod
    def _normalize_exchange_key(exchange: Optional[str]) -> str:
        exch = (exchange or "").strip().upper()
        return exch or "AUTO"

    @staticmethod
    def _normalize_asset_type(value: object) -> str:
        raw = str(value or "").strip().lower()
        if "." in raw:
            raw = raw.split(".")[-1]
        return raw

    @staticmethod
    def _normalize_lookup_asset(asset):
        """Treat raw ticker strings as stock assets for IBKR backtest price lookups."""
        if isinstance(asset, str):
            return Asset(symbol=asset, asset_type=Asset.AssetType.STOCK)
        return asset

    def _is_daily_cadence(self) -> bool:
        """True when the backtest steps once per day (for example sleeptime="1D")."""
        return str(getattr(self, "_timestep", "") or "").strip().lower() == "day"

    @staticmethod
    def _ibkr_include_after_hours(asset_type: str, timestep_unit: str) -> bool:
        """Return IBKR outsideRth policy for backtests.

        Stock/index day bars should be regular-session only so they line up with
        ThetaData/Yahoo daily semantics.
        """
        return not (asset_type in {"stock", "index"} and timestep_unit == "day")

    def _build_dataset_keys(
        self,
        asset: Asset,
        quote: Optional[Asset],
        dataset_key: str,
        exchange: Optional[str],
    ) -> tuple[tuple, tuple]:
        quote_asset = quote if quote is not None else _USD_FOREX
        exch = self._normalize_exchange_key(exchange)
        canonical_key = (asset, quote_asset, dataset_key, exch)
        legacy_key = (asset, quote_asset, exch)
        return canonical_key, legacy_key

    @staticmethod
    def _normalize_timestep_key(timestep: str) -> str:
        """Normalize a user-facing timestep into a stable series key.

        - Preserves multi-minute multipliers (e.g., "15min" -> "15minute") so cached datasets do
          not collide with "minute".
        - Keeps the `Data.timestep` base unit as "minute"/"day" for compatibility.
        """
        qty, unit = parse_timestep_qty_and_unit(timestep)
        qty = int(qty)
        unit = str(unit)
        if qty == 1:
            return unit
        return f"{qty}{unit}"

    @staticmethod
    def _series_covers_requested_window(
        data: Optional[Data],
        *,
        asset: Asset,
        timestep: str,
        start_dt: datetime,
        end_dt: datetime,
    ) -> bool:
        df = getattr(data, "df", None) if data is not None else None
        try:
            return ibkr_helper.frame_covers_requested_window(
                df,
                asset=asset,
                timestep=timestep,
                start_dt=start_dt,
                end_dt=end_dt,
            )
        except Exception:
            return False

    @staticmethod
    def _align_timestamp_to_ref(ts_value: datetime, ref_ts: pd.Timestamp) -> pd.Timestamp:
        ts = pd.Timestamp(ts_value)
        ref = pd.Timestamp(ref_ts)
        if ref.tzinfo is not None:
            ts = safe_tz_localize(ts, ref.tzinfo)
        elif ts.tzinfo is not None:
            ts = ts.tz_localize(None)
        return ts

    def _end_at_feed_cutoff(self, asset=None, timestep=None) -> None:
        """Stop the run at a completed minute boundary before IBKR's delayed intraday cutoff."""
        if not ibkr_helper.history_feed_is_delayed(getattr(asset, "asset_type", ""), timestep):
            return
        if getattr(self, "feed_cutoff_end", None) is not None:
            return
        end = getattr(self, "datetime_end", None)
        if end is None:
            return
        history_as_of = getattr(self, "_history_as_of", None)
        if history_as_of is None:
            return
        cutoff = ibkr_helper._to_utc(history_as_of) - ibkr_helper.IBKR_INTRADAY_HISTORY_DELAY
        if ibkr_helper._to_utc(end) <= cutoff:
            return
        safe_end = cutoff.replace(second=0, microsecond=0) - timedelta(minutes=1)
        self.feed_cutoff_end = cutoff
        self._feed_safe_end = safe_end
        start = getattr(self, "datetime_start", None)
        if start is not None and safe_end <= ibkr_helper._to_utc(start):
            self.datetime_end = start
            if asset is not None:
                from lumibot.tools.ibkr_history_health import record_required_data_issue

                record_required_data_issue(
                    asset=asset,
                    timestep=str(timestep or "minute"),
                    when=start,
                    reason="delayed_history_window_unavailable",
                    recovery_cause="data_not_yet_available",
                    retryable=True,
                )
            logger.warning(
                "Backtest window %s to %s falls inside IBKR's %s delayed feed cutoff (%s); "
                "stopping at start instead of inverting bounds.",
                start,
                end,
                ibkr_helper.IBKR_INTRADAY_HISTORY_DELAY,
                safe_end,
            )
            return
        self.datetime_end = safe_end.astimezone(end.tzinfo) if end.tzinfo else safe_end
        logger.warning(
            "Backtest end moved from %s to %s: the IBKR data feed is %s delayed, so later bars "
            "do not exist yet.", end, self.datetime_end, ibkr_helper.IBKR_INTRADAY_HISTORY_DELAY,
        )

    @staticmethod
    def _min_utc_datetime(first: Optional[datetime], second: Optional[datetime]) -> Optional[datetime]:
        if first is None:
            return second
        if second is None:
            return first
        try:
            return first if ibkr_helper._to_utc(first) <= ibkr_helper._to_utc(second) else second
        except Exception:
            return first

    def _delayed_prefetch_base_end(
        self,
        asset: Optional[Asset],
        dataset_key: str,
        fallback_end: Optional[datetime],
    ) -> Optional[datetime]:
        """Return the fixed delayed-feed safe endpoint for eligible intraday prefetches."""
        if fallback_end is None:
            return None
        if getattr(self, "feed_cutoff_end", None) is None:
            return fallback_end
        fixed_safe = getattr(self, "_feed_safe_end", None)
        if fixed_safe is None:
            return fallback_end
        if asset is not None and not ibkr_helper.history_feed_is_delayed(
            getattr(asset, "asset_type", ""), dataset_key
        ):
            return fallback_end
        try:
            _, seconds, component = ibkr_helper._timestep_to_ibkr_bar(str(dataset_key or "minute"))
        except Exception:
            return fallback_end
        if str(component).endswith("day") or seconds >= 86400:
            return fallback_end
        try:
            fixed_utc = ibkr_helper._to_utc(fixed_safe)
            start = getattr(self, "datetime_start", None)
            if start is not None and fixed_utc <= ibkr_helper._to_utc(start):
                return fallback_end
        except Exception:
            return fallback_end
        return fixed_utc.astimezone(fallback_end.tzinfo) if fallback_end.tzinfo else fixed_utc

    def _clamp_end_to_delayed_tail(
        self,
        df: Optional[pd.DataFrame],
        dataset_key: str,
        *,
        asset: Optional[Asset] = None,
        requested_end: Optional[datetime] = None,
        contract_bound: Optional[datetime] = None,
    ) -> bool:
        """Clamp ``datetime_end`` down to the latest published bar at the live delayed-feed edge."""
        if getattr(self, "feed_cutoff_end", None) is None:
            return False
        if df is None or df.empty:
            return False
        if asset is not None and not ibkr_helper.history_feed_is_delayed(
            getattr(asset, "asset_type", ""), dataset_key
        ):
            return False
        end = getattr(self, "datetime_end", None)
        if end is None:
            return False
        try:
            _, seconds, component = ibkr_helper._timestep_to_ibkr_bar(str(dataset_key or "minute"))
        except Exception:
            return False
        if str(component).endswith("day") or seconds >= 86400:
            return False
        bar_step = timedelta(seconds=max(int(seconds), 60))
        fixed_ref = getattr(self, "_feed_safe_end", None)
        if fixed_ref is None:
            fixed_ref = ibkr_helper._to_utc(self.feed_cutoff_end)
        else:
            fixed_ref = ibkr_helper._to_utc(fixed_ref)
        if contract_bound is not None:
            try:
                if ibkr_helper._to_utc(contract_bound) < fixed_ref:
                    return False
            except Exception:
                pass
        elif requested_end is not None:
            try:
                if ibkr_helper._to_utc(requested_end) < ibkr_helper._to_utc(end):
                    return False
            except Exception:
                pass
        try:
            raw_max = df.index.max()
            if pd.isna(raw_max):
                return False
            last_bar_utc = ibkr_helper._to_utc(pd.Timestamp(raw_max).to_pydatetime())
            end_utc = ibkr_helper._to_utc(end)
        except Exception:
            return False
        if last_bar_utc >= end_utc:
            return False
        tolerance = max(timedelta(minutes=10), bar_step * 2)
        if (fixed_ref - last_bar_utc) > tolerance:
            return False
        start = getattr(self, "datetime_start", None)
        if start is not None:
            try:
                if last_bar_utc < ibkr_helper._to_utc(start):
                    return False
            except Exception:
                pass
        new_end = last_bar_utc.astimezone(end.tzinfo) if end.tzinfo else last_bar_utc
        self.datetime_end = new_end
        if not getattr(self, "_delayed_tail_clamp_logged", False):
            self._delayed_tail_clamp_logged = True
            logger.warning(
                "Backtest end clamped from %s to %s to match the latest published delayed IBKR %s bar.",
                end,
                new_end,
                dataset_key,
            )
        else:
            logger.debug(
                "Backtest end further clamped from %s to %s to match delayed IBKR %s bar.",
                end,
                new_end,
                dataset_key,
            )
        return True

    def _minute_last_price_from_data(
        self,
        data: Data,
        *,
        now: datetime,
        asset: Asset,
        asset_type: str,
        reopen_grace: Optional[pd.Timedelta],
        allow_delayed_tail: bool,
    ):
        """Evaluate minute ``get_last_price`` with sub-minute bar-open & delayed-tail safety for futures."""
        lookup_when = now
        if asset_type in {"future", "cont_future"} and data.df is not None and not data.df.empty:
            max_ts = pd.Timestamp(data.df.index.max())
            now_ts = self._align_timestamp_to_ref(now, max_ts)
            if max_ts < now_ts < max_ts + pd.Timedelta(minutes=1):
                lookup_when = max_ts.to_pydatetime()
            elif now_ts >= max_ts + pd.Timedelta(minutes=1):
                closed_mark = ibkr_helper.closed_futures_mark(
                    data.df,
                    timestep="minute",
                    when=now,
                    symbol=getattr(asset, "symbol", None),
                    reopen_grace=reopen_grace,
                )
                if closed_mark is not None:
                    return closed_mark
                if allow_delayed_tail:
                    feed_cutoff_end = getattr(self, "feed_cutoff_end", None)
                    if feed_cutoff_end is not None:
                        cutoff_ts = self._align_timestamp_to_ref(feed_cutoff_end, max_ts)
                        if (
                            cutoff_ts - pd.Timedelta(minutes=10) <= now_ts <= cutoff_ts + pd.Timedelta(minutes=1)
                            and (now_ts - max_ts) <= pd.Timedelta(minutes=10)
                        ):
                            lookup_when = max_ts.to_pydatetime()
                        else:
                            return None
                    else:
                        return None
                else:
                    return None
        try:
            price = data.get_last_price(lookup_when)
        except Exception:
            price = None
        if price is not None:
            return price
        if asset_type in {"future", "cont_future"}:
            return ibkr_helper.closed_futures_mark(
                data.df,
                timestep="minute",
                when=now,
                symbol=getattr(asset, "symbol", None),
                reopen_grace=reopen_grace,
            )
        return None

    def _refresh_window_around_datetime(
        self,
        *,
        asset: Asset,
        quote: Optional[Asset],
        dataset_key: str,
        dt: datetime,
        exchange: Optional[str],
        include_after_hours: bool,
    ) -> None:
        """Fetch a bounded slice around the current sim time after a full-window underfill.

        IBKR history is capped to roughly 1000 bars per request and can return only the tail of a
        larger requested minute window. If a full-window prefetch is underfilled, do not keep asking
        Apr-09 lookups to use a May-only cache; fetch the local simulation-day slice and retry.
        """
        try:
            start_dt = max(self.datetime_start, dt - timedelta(days=7))
        except Exception:
            start_dt = dt - timedelta(days=7)
        base_end = self._delayed_prefetch_base_end(asset, dataset_key, self.datetime_end)
        try:
            end_dt = min(base_end, dt + timedelta(days=1))
        except Exception:
            end_dt = dt + timedelta(days=1)
        use_roll_bound = self._should_clamp_dated_future_to_roll(asset, dt)
        contract_bound = self._explicit_future_contract_bound(
            asset,
            end_dt.tzinfo or LUMIBOT_DEFAULT_PYTZ,
            current_dt=dt,
            use_roll_bound=use_roll_bound,
        )
        end_dt = self._explicit_future_history_end(asset, end_dt, current_dt=dt, use_roll_bound=use_roll_bound)
        if start_dt >= end_dt:
            end_dt = dt
        effective_bound = contract_bound
        if base_end is not None:
            try:
                if ibkr_helper._to_utc(end_dt) < ibkr_helper._to_utc(base_end):
                    if effective_bound is None or ibkr_helper._to_utc(end_dt) < ibkr_helper._to_utc(effective_bound):
                        effective_bound = end_dt
            except Exception:
                pass
        self._update_pandas_data(
            asset,
            quote,
            dataset_key,
            start_dt=start_dt,
            end_dt=end_dt,
            exchange=exchange,
            include_after_hours=include_after_hours,
        )
        canonical_key, _ = self._build_dataset_keys(asset, quote, dataset_key, exchange)
        data = self._data_store.get(canonical_key)
        df = getattr(data, "df", None) if data is not None else None
        self._clamp_end_to_delayed_tail(df, dataset_key, asset=asset, contract_bound=effective_bound)
        if ibkr_helper.frame_covers_requested_window(
            df,
            asset=asset,
            timestep=dataset_key,
            start_dt=self.datetime_start,
            end_dt=self.datetime_end,
        ):
            self._fully_loaded_series.add(canonical_key)

    @staticmethod
    def _previous_us_futures_session_open(dt_value: datetime) -> Optional[datetime]:
        """Return the most recent `us_futures` session open at or before `dt_value`.

        Futures backtests frequently start at midnight timestamps (e.g. Monday 00:00 ET), but the
        `us_futures` session opens the prior day at ~18:00 ET and is closed for long stretches
        (weekends/holidays). Prefetching from a naive `dt_value - 1 day` can land in a closed
        interval and trigger unnecessary (and sometimes flaky) downloader fetch attempts.
        """
        try:
            import pandas_market_calendars as mcal
        except Exception:
            return None

        try:
            ref = pd.Timestamp(dt_value)
            if ref.tzinfo is None:
                ref = ref.tz_localize("UTC")
            ref = ref.tz_convert("UTC")

            cal = mcal.get_calendar("us_futures")
            schedule = cal.schedule(
                start_date=ref.date() - timedelta(days=10),
                end_date=ref.date() + timedelta(days=1),
            )
            if schedule is None or schedule.empty:
                return None

            opens = pd.to_datetime(schedule["market_open"], utc=True, errors="coerce").dropna()
            opens = opens.loc[opens <= ref]
            if opens.empty:
                return None
            return opens.max().to_pydatetime()
        except Exception:
            return None

    def get_last_price(self, asset, quote=None, exchange=None):
        """Return the best available last price for mark-to-market during IBKR backtests.

        For IBKR crypto daily backtests, prefetching the full-minute series for the entire backtest
        window is prohibitively slow (and unnecessary). Prefer the daily series for crypto when
        available, which is derived from intraday history and aligned to LumiBot's day cadence.

        For point-in-time intraday lookups, fetch a bounded slice around the current simulation
        time instead of prefetching the full backtest window at minute granularity. IBKR can cap
        large minute requests to the tail of the requested range, which is both slow and can leave
        an April lookup backed only by May bars.
        """
        base_asset = asset
        quote_asset = quote
        if isinstance(base_asset, tuple):
            base_asset, quote_asset = base_asset
        base_asset = self._normalize_lookup_asset(base_asset)
        quote_asset = quote_asset if quote_asset is not None else Asset("USD", "forex")

        effective_exchange = exchange if exchange is not None else self.exchange

        asset_type = self._normalize_asset_type(getattr(base_asset, "asset_type", ""))
        if asset_type in {"future", "cont_future"}:
            self._end_at_feed_cutoff(base_asset, "minute")
        now = self.get_datetime()
        # Final reporting may run after the executor advances to the next
        # session. Value the configured backtest endpoint, never a future session.
        if self.datetime_end is not None:
            now = min(now, self.datetime_end)
        # Data.get_last_price uses a forming bar's open and a completed bar's close.
        # Keep the actual clock: shifting backwards at a futures session opening lands
        # in the maintenance gap, hiding an available open and dropping position marks.
        if asset_type == "crypto" and now.hour == 0 and now.minute == 0 and now.second == 0 and now.microsecond == 0:
            day_key = (base_asset, quote_asset, "day", self._normalize_exchange_key(effective_exchange))
            if day_key not in self._fully_loaded_series:
                try:
                    self._update_pandas_data(
                        base_asset,
                        quote_asset,
                        "day",
                        start_dt=self.datetime_start - timedelta(days=7),
                        end_dt=self.datetime_end,
                        exchange=effective_exchange,
                        include_after_hours=True,
                    )
                except Exception:
                    pass
                self._fully_loaded_series.add(day_key)
            day_data = self._data_store.get(day_key)
            if day_data is not None:
                try:
                    price = day_data.get_last_price(now)
                    return self._adjust_stale_daily_price_for_stock_split(day_data, price, now)
                except Exception:
                    pass

        # Intraday stock/index runs: when intraday bars for this asset are already loaded
        # (the strategy or its fills requested them), mark on them. The daily series only
        # knows one price per session, so during the session it disagreed with the
        # intraday bars the strategy saw and filled on (a 30-minute strategy valued two
        # holdings about $250 away from its own 10:00 bars this way).
        # No history is fetched here: with nothing intraday loaded, the day series below
        # is still used, so daily-cadence runs and day-only runs are unchanged.
        if asset_type in {"stock", "index"} and not self._is_daily_cadence():
            intraday_price = self._loaded_intraday_last_price(base_asset, quote_asset, effective_exchange, now)
            if intraday_price is None and self._refresh_stale_minute_series_for_valuation(
                base_asset, quote_asset, effective_exchange, now
            ):
                intraday_price = self._loaded_intraday_last_price(base_asset, quote_asset, effective_exchange, now)
            if intraday_price is not None:
                return intraday_price

        # If a native daily stock/index series is already loaded, prefer it over triggering a
        # separate minute fetch. This preserves daily-cadence semantics and avoids unnecessary
        # intraday index requests such as VIX/USD midpoint history during daily backtests.
        # Options follow the run cadence: daily backtests mark them on day bars, intraday
        # backtests fall through to the minute bars that option fills also use.
        if asset_type in {"stock", "index"} or (asset_type == "option" and self._is_daily_cadence()):
            day_key = (base_asset, quote_asset, "day", self._normalize_exchange_key(effective_exchange))
            day_data = self._data_store.get(day_key)
            if day_data is None:
                try:
                    self._refresh_window_around_datetime(
                        asset=base_asset,
                        quote=quote_asset,
                        dataset_key="day",
                        dt=now,
                        exchange=effective_exchange,
                        include_after_hours=False,
                    )
                    day_data = self._data_store.get(day_key)
                except Exception as exc:
                    if asset_type == "option":
                        logger.warning("IBKR option day price failed for %s: %s", getattr(base_asset, "symbol", None), exc)
                    return None
            if day_data is not None:
                try:
                    price = day_data.get_last_price(now)
                    return self._adjust_stale_daily_price_for_stock_split(day_data, price, now)
                except Exception:
                    try:
                        self._refresh_window_around_datetime(
                            asset=base_asset,
                            quote=quote_asset,
                            dataset_key="day",
                            dt=now,
                            exchange=effective_exchange,
                            include_after_hours=False,
                        )
                        day_data = self._data_store.get(day_key)
                        if day_data is not None:
                            price = day_data.get_last_price(now)
                            return self._adjust_stale_daily_price_for_stock_split(day_data, price, now)
                    except Exception:
                        return None
            return None

        minute_key = (base_asset, quote_asset, "minute", self._normalize_exchange_key(effective_exchange))
        roll_crossed = self._is_past_prefetch_end(minute_key, now)
        if roll_crossed:
            # A roll-bounded dated future crossed its roll date: do NOT return a stale pre-roll
            # close from `_data_store`; keep `_prefetch_end_by_series[minute_key]` until the
            # replacement fetch actually returns bars past the roll boundary.
            self._fully_loaded_series.discard(minute_key)
            data = None
        else:
            data = self._data_store.get(minute_key)
        if data is not None:
            self._sync_futures_contract_metadata(
                base_asset, getattr(data, "asset", None), quote=quote_asset, exchange=effective_exchange
            )
            price = self._minute_last_price_from_data(
                data,
                now=now,
                asset=base_asset,
                asset_type=asset_type,
                reopen_grace=None,
                allow_delayed_tail=minute_key in self._fully_loaded_series,
            )
            if price is not None:
                return price

        if minute_key not in self._fully_loaded_series and minute_key not in self._empty_prefetch_series:
            try:
                self._refresh_window_around_datetime(
                    asset=base_asset,
                    quote=quote_asset,
                    dataset_key="minute",
                    dt=now,
                    exchange=effective_exchange,
                    include_after_hours=True,
                )
            except Exception:
                pass

        data = self._data_store.get(minute_key)
        if roll_crossed and not self._advance_prefetch_end_if_covered(minute_key, data):
            return None
        if data is not None:
            self._sync_futures_contract_metadata(
                base_asset, getattr(data, "asset", None), quote=quote_asset, exchange=effective_exchange
            )
            if self.datetime_end is not None:
                now = min(now, self.datetime_end)
            return self._minute_last_price_from_data(
                data,
                now=now,
                asset=base_asset,
                asset_type=asset_type,
                reopen_grace=ibkr_helper.QUIET_REOPEN_GRACE,
                allow_delayed_tail=True,
            )
        return None

    def _refresh_stale_minute_series_for_valuation(self, asset, quote_asset, exchange, now) -> bool:
        """Top up a loaded minute series that ends before ``now``; True when a fetch ran.

        Portfolio value is computed at the start of an iteration, before the strategy
        loads that bar's minute history, so the loaded series still ends at the previous
        iteration (local IBKR probe, 2026-10-07: a 30-minute strategy's value stayed on the
        prior close all session). Only assets whose minute series the strategy already
        loads are refreshed, with the same small bounded request the strategy itself makes;
        day-only strategies never trigger a minute fetch.
        """
        canonical_key, _legacy = self._build_dataset_keys(asset, quote_asset, "minute", exchange)
        if canonical_key in self._fully_loaded_series:
            # A closed historical window cannot gain bars between calls.
            # Pre-market valuation may have no current bar; do not refetch it.
            return False
        if canonical_key not in self._data_store:
            return False
        attempts = getattr(self, "_valuation_refresh_attempts", None)
        if attempts is None:
            attempts = set()
            self._valuation_refresh_attempts = attempts
        attempt_key = (canonical_key, now)
        if attempt_key in attempts:
            return False
        attempts.add(attempt_key)
        if len(attempts) > 10_000:
            attempts.clear()
            attempts.add(attempt_key)
        try:
            self._update_pandas_data(
                asset,
                quote_asset,
                "minute",
                start_dt=now - timedelta(minutes=15),
                end_dt=now,
                exchange=exchange,
                include_after_hours=True,
            )
        except Exception as exc:  # valuation falls back to the day series
            logger.debug("IBKR valuation minute refresh failed for %s: %s", getattr(asset, "symbol", asset), exc)
            return False
        return True

    def _loaded_intraday_last_price(self, asset, quote_asset, exchange, now):
        """Last price from an intraday series already in the data store, or None.

        Uses the finest loaded intraday series ("minute", "5minute", "30minute", "hour", ...)
        whose bar at ``now`` belongs to the same session date. Never fetches history.
        """
        exchange_key = self._normalize_exchange_key(exchange)
        candidates: list[tuple[int, Data]] = []
        for key, data in list(self._data_store.items()):
            if not (isinstance(key, tuple) and len(key) == 4):
                continue
            key_asset, key_quote, dataset_key, key_exchange = key
            if key_asset != asset or key_quote != quote_asset or key_exchange != exchange_key:
                continue
            try:
                qty, unit = parse_timestep_qty_and_unit(str(dataset_key))
            except Exception:
                continue
            if unit == "minute":
                interval_minutes = int(qty)
            elif unit == "hour":
                interval_minutes = int(qty) * 60
            else:
                continue
            candidates.append((interval_minutes, data))
        if not candidates:
            return None
        # Prefer the most recent eligible bar; break ties with the finer interval.
        best = None
        for interval_minutes, data in candidates:
            mark = self._intraday_mark_from_series(data, now, interval_minutes)
            if mark is None:
                continue
            bar_dt, price = mark
            rank = (bar_dt, -interval_minutes)
            if best is None or rank > best[0]:
                best = (rank, price)
        return None if best is None else best[1]

    @staticmethod
    def _intraday_mark_from_series(data, now, interval_minutes):
        """(bar_start, price) for the bar at ``now`` in a loaded intraday series, or None.

        Reads the frame directly instead of ``Data.get_iter_count``: a strategy that asks
        for the last N minute bars at 10:00 gets bars ending 09:59, so a lookup at 10:00 is
        "after the data's end" (local IBKR probe, 2026-10-07). Rules, with no look-ahead:
        - a bar that is still forming at ``now`` marks at its open;
        - the bar that has just completed (it ended at most one interval before ``now``)
          marks at its close, the price the strategy saw;
        - a completed close remains valid across verified overnight/weekend closure;
        - unknown gaps, a reopened market, and non-positive prices are not used.
        """
        df = getattr(data, "df", None)
        if df is None or getattr(df, "empty", True) or "close" not in df.columns:
            return None
        try:
            index = df.index
            stamp = pd.Timestamp(now)
            if index.tz is not None:
                stamp = safe_tz_localize(stamp, index.tz)
            position = int(index.searchsorted(stamp, side="right")) - 1
        except Exception:
            return None
        if position < 0:
            return None
        bar_start = index[position]
        interval = timedelta(minutes=max(int(interval_minutes), 1))
        bar_end = bar_start + interval
        row = df.iloc[position]
        if stamp < bar_end:
            price = row.get("open") if "open" in df.columns else None
        elif stamp - bar_end <= interval and bar_start.date() == stamp.date():
            price = row.get("close")
        elif ibkr_helper._us_equity_closed_interval(
            bar_end, stamp + pd.Timedelta(microseconds=1), include_after_hours=True
        ):
            # Preserve the final completed intraday close, rather than silently
            # switching to a different regular-session daily mark after hours.
            price = row.get("close")
        else:
            return None
        try:
            price = float(price)
        except (TypeError, ValueError):
            return None
        if price != price or price <= 0:  # NaN or non-positive
            return None
        return bar_start, price

    def get_quote(self, asset, quote=None, exchange=None, **kwargs):
        """Return the best available quote snapshot for IBKR backtests.

        Performance trade-off:
        - Daily-cadence crypto strategies frequently execute at midnight timestamps.
        - Fetching 1-minute history just to support quote-based fills can be extremely slow.

        For crypto at midnight, prefer the derived daily series (fast, stable) as the quote
        source; otherwise fall back to PandasData's default minute-based quote path.
        """
        from lumibot.entities import Quote

        base_asset = asset
        quote_asset = quote
        if isinstance(base_asset, tuple):
            base_asset, quote_asset = base_asset
        base_asset = self._normalize_lookup_asset(base_asset)
        quote_asset = quote_asset if quote_asset is not None else Asset("USD", "forex")

        effective_exchange = exchange if exchange is not None else self.exchange

        asset_type = self._normalize_asset_type(getattr(base_asset, "asset_type", ""))
        if asset_type in {"future", "cont_future"}:
            self._end_at_feed_cutoff(base_asset, "minute")
        now = self.get_datetime()
        if asset_type == "crypto" and now.hour == 0 and now.minute == 0 and now.second == 0 and now.microsecond == 0:
            day_key = (base_asset, quote_asset, "day", self._normalize_exchange_key(effective_exchange))
            if day_key not in self._fully_loaded_series:
                try:
                    self._update_pandas_data(
                        base_asset,
                        quote_asset,
                        "day",
                        start_dt=self.datetime_start - timedelta(days=7),
                        end_dt=self.datetime_end,
                        exchange=effective_exchange,
                        include_after_hours=True,
                    )
                except Exception:
                    pass
                self._fully_loaded_series.add(day_key)

            day_data = self._data_store.get(day_key)
            if day_data is not None:
                try:
                    ohlcv_bid_ask_dict = day_data.get_quote(now)
                    return Quote(
                        asset=base_asset,
                        price=ohlcv_bid_ask_dict.get("close"),
                        bid=ohlcv_bid_ask_dict.get("bid"),
                        ask=ohlcv_bid_ask_dict.get("ask"),
                        volume=ohlcv_bid_ask_dict.get("volume"),
                        timestamp=now,
                        bid_size=ohlcv_bid_ask_dict.get("bid_size"),
                        ask_size=ohlcv_bid_ask_dict.get("ask_size"),
                        raw_data=ohlcv_bid_ask_dict,
                    )
                except Exception:
                    pass

        # Options follow the run cadence: daily backtests mark them on day bars, intraday
        # backtests fall through to the minute bars that option fills also use.
        if asset_type in {"stock", "index"} or (asset_type == "option" and self._is_daily_cadence()):
            day_key = (base_asset, quote_asset, "day", self._normalize_exchange_key(effective_exchange))
            day_data = self._data_store.get(day_key)
            if day_data is None:
                try:
                    self._refresh_window_around_datetime(
                        asset=base_asset,
                        quote=quote_asset,
                        dataset_key="day",
                        dt=now,
                        exchange=effective_exchange,
                        include_after_hours=False,
                    )
                    day_data = self._data_store.get(day_key)
                except Exception as exc:
                    if asset_type == "option":
                        logger.warning("IBKR option day quote failed for %s: %s", getattr(base_asset, "symbol", None), exc)
                    return Quote(asset=base_asset)
            if day_data is not None:
                try:
                    ohlcv_bid_ask_dict = day_data.get_quote(now)
                    return Quote(
                        asset=base_asset,
                        price=ohlcv_bid_ask_dict.get("close"),
                        bid=ohlcv_bid_ask_dict.get("bid"),
                        ask=ohlcv_bid_ask_dict.get("ask"),
                        volume=ohlcv_bid_ask_dict.get("volume"),
                        timestamp=now,
                        bid_size=ohlcv_bid_ask_dict.get("bid_size"),
                        ask_size=ohlcv_bid_ask_dict.get("ask_size"),
                        raw_data=ohlcv_bid_ask_dict,
                    )
                except Exception:
                    try:
                        self._refresh_window_around_datetime(
                            asset=base_asset,
                            quote=quote_asset,
                            dataset_key="day",
                            dt=now,
                            exchange=effective_exchange,
                            include_after_hours=False,
                        )
                        day_data = self._data_store.get(day_key)
                        if day_data is not None:
                            ohlcv_bid_ask_dict = day_data.get_quote(now)
                            return Quote(
                                asset=base_asset,
                                price=ohlcv_bid_ask_dict.get("close"),
                                bid=ohlcv_bid_ask_dict.get("bid"),
                                ask=ohlcv_bid_ask_dict.get("ask"),
                                volume=ohlcv_bid_ask_dict.get("volume"),
                                timestamp=now,
                                bid_size=ohlcv_bid_ask_dict.get("bid_size"),
                                ask_size=ohlcv_bid_ask_dict.get("ask_size"),
                                raw_data=ohlcv_bid_ask_dict,
                            )
                    except Exception:
                        return Quote(asset=base_asset)
            return Quote(asset=base_asset)

        minute_key = (base_asset, quote_asset, "minute", self._normalize_exchange_key(effective_exchange))
        roll_crossed = self._is_past_prefetch_end(minute_key, now)
        if roll_crossed:
            self._fully_loaded_series.discard(minute_key)
            minute_data = None
        else:
            minute_data = self._data_store.get(minute_key)
        if minute_data is None:
            if minute_key not in self._fully_loaded_series and minute_key not in self._empty_prefetch_series:
                try:
                    self._refresh_window_around_datetime(
                        asset=base_asset,
                        quote=quote_asset,
                        dataset_key="minute",
                        dt=now,
                        exchange=effective_exchange,
                        include_after_hours=True,
                    )
                    minute_data = self._data_store.get(minute_key)
                except Exception:
                    return Quote(asset=base_asset)
            minute_data = self._data_store.get(minute_key)
            if roll_crossed and not self._advance_prefetch_end_if_covered(minute_key, minute_data):
                return Quote(asset=base_asset)
            if minute_data is None:
                return Quote(asset=base_asset)

        try:
            ohlcv_bid_ask_dict = minute_data.get_quote(now)
        except Exception:
            retry_roll_crossed = self._is_past_prefetch_end(minute_key, now)
            if minute_key in self._fully_loaded_series and retry_roll_crossed:
                self._fully_loaded_series.discard(minute_key)
            if minute_key not in self._fully_loaded_series and minute_key not in self._empty_prefetch_series:
                try:
                    self._refresh_window_around_datetime(
                        asset=base_asset,
                        quote=quote_asset,
                        dataset_key="minute",
                        dt=now,
                        exchange=effective_exchange,
                        include_after_hours=True,
                    )
                    minute_data = self._data_store.get(minute_key)
                    if retry_roll_crossed and not self._advance_prefetch_end_if_covered(minute_key, minute_data):
                        return Quote(asset=base_asset)
                    if minute_data is not None:
                        ohlcv_bid_ask_dict = minute_data.get_quote(now)
                    else:
                        return Quote(asset=base_asset)
                except Exception:
                    return Quote(asset=base_asset)
            else:
                return Quote(asset=base_asset)
        self._sync_futures_contract_metadata(
            base_asset, getattr(minute_data, "asset", None), quote=quote_asset, exchange=effective_exchange
        )
        return Quote(
            asset=base_asset,
            price=ohlcv_bid_ask_dict.get("close"),
            bid=ohlcv_bid_ask_dict.get("bid"),
            ask=ohlcv_bid_ask_dict.get("ask"),
            volume=ohlcv_bid_ask_dict.get("volume"),
            timestamp=now,
            bid_size=ohlcv_bid_ask_dict.get("bid_size"),
            ask_size=ohlcv_bid_ask_dict.get("ask_size"),
            raw_data=ohlcv_bid_ask_dict,
        )

    def _update_pandas_data(
        self,
        asset: Asset,
        quote: Optional[Asset],
        dataset_key: str | None = None,
        start_dt: datetime | None = None,
        end_dt: datetime | None = None,
        *,
        # Backwards-compatible alias for older call sites/tests that use `timestep=...`.
        timestep: str | None = None,
        exchange: Optional[str],
        include_after_hours: bool,
    ) -> None:
        if timestep is not None:
            dataset_key = timestep
        if dataset_key is None:
            raise TypeError("InteractiveBrokersRESTBacktesting._update_pandas_data missing required 'timestep'/'dataset_key'")
        if start_dt is None or end_dt is None:
            raise TypeError("InteractiveBrokersRESTBacktesting._update_pandas_data requires 'start_dt' and 'end_dt'")
        canonical_key, legacy_key = self._build_dataset_keys(asset, quote, dataset_key, exchange)
        existing = self._data_store.get(canonical_key)
        existing_df = getattr(existing, "df", None) if existing is not None else None
        caller_had_explicit_mult = self._has_explicit_futures_multiplier(asset)
        caller_had_explicit_tick = self._has_explicit_futures_min_tick(asset)

        self._end_at_feed_cutoff(asset, dataset_key)
        stock_symbol = (str(asset.symbol).strip().upper()
                        if self._normalize_asset_type(asset.asset_type) == "stock" else None)
        frozen_basis = self._equity_basis_snapshots.get(stock_symbol) if stock_symbol else None
        basis_kwargs = {"equity_basis": frozen_basis} if frozen_basis is not None else {}

        df = ibkr_helper.get_price_data(
            asset=asset,
            quote=quote,
            timestep=dataset_key,
            start_dt=start_dt,
            end_dt=end_dt,
            exchange=exchange,
            include_after_hours=include_after_hours,
            source=self.history_source,
            history_as_of=self._history_as_of,
            **basis_kwargs,
        )

        if df is None or df.empty:
            self._sync_futures_contract_metadata(
                asset,
                getattr(existing, "asset", None) if existing is not None else None,
                quote=quote,
                exchange=exchange,
            )
            return

        # Keep authoritative provider metadata in _data_store without leaking caller overrides.
        storage_asset = self._resolve_authoritative_futures_storage_asset(
            asset,
            existing_asset=getattr(existing, "asset", None) if existing is not None else None,
            frame=df,
            caller_had_explicit_mult=caller_had_explicit_mult,
            caller_had_explicit_tick=caller_had_explicit_tick,
            quote=quote,
            exchange=exchange,
        )

        if stock_symbol:
            returned_basis = equity_basis_from_frame(df)
            frozen_basis = frozen_basis or returned_basis
            if frozen_basis is not None:
                expected = pd.DataFrame({"_ibkr_split_basis": [frozen_basis.split_fingerprint]})
                assert_same_basis(expected, df)
            elif "_ibkr_split_basis" in df:
                raise EquityBasisError("IBKR equity prices lack their frozen action ledger")

        if existing_df is not None and isinstance(existing_df, pd.DataFrame) and not existing_df.empty:
            assert_same_basis(existing_df, df)
            merged = pd.concat([existing_df, df], axis=0).sort_index()
            merged = merged[~merged.index.duplicated(keep="last")]
        else:
            merged = df
        if len(merged.index) > 0:
            # Merging disjoint IBKR slices can mix pandas/pytz/zoneinfo-aware timestamp objects.
            # Normalize before constructing Data so a recovery fetch for Apr bars can merge with
            # an existing May-only cache instead of failing and leaving the stale slice in place.
            try:
                merged = merged.copy()
                merged.index = pd.to_datetime(merged.index, utc=True)
                merged = merged.sort_index()
            except Exception:
                pass

        # `Data` supports only base units ("minute"/"day"). Store multi-minute datasets under a
        # separate key (e.g., "15minute") and annotate the instance so it can fast-path slices
        # without resampling on every call.
        qty, unit = parse_timestep_qty_and_unit(dataset_key)
        unit = str(unit)
        data_timestep = unit if unit in {"minute", "day"} else "minute"
        # pandas deep-copies attrs on every slice, so every price lookup would rebuild the
        # action ledger. Share the metadata before Data derives its working frames.
        share_frame_attrs(merged)
        data = Data(storage_asset, merged, timestep=data_timestep, quote=quote)
        data.strict_end_check = data_timestep != "day"
        data._native_timestep_quantity = int(qty)  # type: ignore[attr-defined]
        data._native_timestep_unit = unit  # type: ignore[attr-defined]
        # CRITICAL: Pandas backtesting expects each Data object to have `iter_index`/datalines
        # built so prices advance as the backtest clock advances. Normally this is done via
        # PandasData.load_data() -> Data.repair_times_and_fill(...), but IBKR loads data lazily.
        #
        # IMPORTANT (data gaps vs synthetic bars):
        # IBKR futures/crypto history can contain *real* timestamp gaps (maintenance windows,
        # holiday early closes, weekend gaps). We must not "repair" those gaps by expanding a
        # minute-by-minute index and forward-filling, because that would create synthetic bars
        # and enable fills at timestamps where the market was closed.
        #
        # See: docs/BACKTESTING_SESSION_GAPS_AND_DATA_GAPS.md
        try:
            if isinstance(merged.index, pd.DatetimeIndex) and len(merged.index) > 0:
                data.repair_times_and_fill(merged.index)
        except Exception:
            # Fallback: if repair fails, leave data as-is (callers will treat as missing).
            pass
        earliest_resolvable_start = (
            (getattr(df, "attrs", None) or {}).get("ibkr_cont_future_earliest_resolvable_start")
            or (getattr(existing_df, "attrs", None) or {}).get("ibkr_cont_future_earliest_resolvable_start")
        )
        # Validate outside the repair fallback: provenance failure must not be swallowed.
        assert_same_basis(merged, data.df)
        if stock_symbol and frozen_basis is not None:
            data.df.attrs["ibkr_equity_basis"] = frozen_basis.to_dict()
            self._equity_basis_snapshots[stock_symbol] = frozen_basis
        if earliest_resolvable_start:
            data.df.attrs["ibkr_cont_future_earliest_resolvable_start"] = earliest_resolvable_start
        share_frame_attrs(data.df)
        store_canonical_key, store_legacy_key = self._build_dataset_keys(
            storage_asset, quote, dataset_key, exchange
        )
        self._data_store.pop(store_canonical_key, None)
        self._data_store[store_canonical_key] = data
        # Only write the legacy key for minute data to avoid collisions with daily bars.
        if dataset_key == "minute":
            self._data_store.pop(store_legacy_key, None)
            self._data_store[store_legacy_key] = data
        self._data_store_revision = getattr(self, "_data_store_revision", 0) + 1

    def _is_past_prefetch_end(self, series_key: tuple, when: datetime, *, margin: timedelta = timedelta(0)) -> bool:
        loaded_end = getattr(self, "_prefetch_end_by_series", {}).get(series_key)
        if loaded_end is None:
            return False
        try:
            when_ts = pd.Timestamp(when) + margin
            end_ts = pd.Timestamp(loaded_end)
            if when_ts.tzinfo is not None and end_ts.tzinfo is not None:
                when_ts = when_ts.tz_convert("UTC")
                end_ts = end_ts.tz_convert("UTC")
            return bool(when_ts >= end_ts)
        except Exception:
            return False

    def _advance_prefetch_end_if_covered(self, series_key: tuple, data: Optional[Data]) -> bool:
        """Clear a roll-bounded prefetch endpoint only once ``data`` actually extends past it."""
        old_end = getattr(self, "_prefetch_end_by_series", {}).get(series_key)
        if old_end is None:
            return True
        df = getattr(data, "df", None) if data is not None else None
        if df is None or df.empty:
            return False
        try:
            max_ts = pd.Timestamp(df.index.max())
            old_ts = pd.Timestamp(old_end)
            if max_ts.tzinfo is not None and old_ts.tzinfo is not None:
                max_ts = max_ts.tz_convert("UTC")
                old_ts = old_ts.tz_convert("UTC")
            if max_ts <= old_ts:
                return False
        except Exception:
            return False
        self._prefetch_end_by_series.pop(series_key, None)
        return True

    def _should_clamp_dated_future_to_roll(self, asset, current_dt: Optional[datetime]) -> bool:
        """Clamp dated future prefetch to roll date when continuous futures are in play or mid-run.

        Standalone explicit dated-future runs accessed right at backtest start without any
        continuous-future wrapper still prefetch through expiration + 1 day in a single call.
        Continuous-futures runs (``CONT_FUTURE`` / ``auto_expiry``) and dated contracts first
        entered mid-run clamp to the roll date so post-roll tails are never downloaded unused.
        """
        if self._normalize_asset_type(getattr(asset, "asset_type", "")) != "future":
            return False
        if getattr(asset, "expiration", None) is None:
            return False
        root = str(getattr(asset, "symbol", "") or "").strip().upper()
        if root and root in getattr(self, "_cont_future_roots", ()):
            return True
        if current_dt is None:
            return False
        try:
            cur_ts = pd.Timestamp(current_dt)
            start_ts = pd.Timestamp(self.datetime_start)
            if cur_ts.tzinfo is not None and start_ts.tzinfo is not None:
                cur_ts = cur_ts.tz_convert("UTC")
                start_ts = start_ts.tz_convert("UTC")
            return (cur_ts - start_ts) > timedelta(days=7)
        except Exception:
            return False

    @staticmethod
    def _explicit_future_contract_bound(
        asset,
        tz,
        *,
        current_dt: Optional[datetime] = None,
        use_roll_bound: bool = True,
    ) -> Optional[datetime]:
        """Return the uncapped expiry or roll bound for a dated futures contract, or ``None``."""
        if InteractiveBrokersRESTBacktesting._normalize_asset_type(getattr(asset, "asset_type", "")) != "future":
            return None
        expiration = getattr(asset, "expiration", None)
        if expiration is None:
            return None
        if isinstance(expiration, datetime):
            expiration = expiration.date()
        tz = tz or LUMIBOT_DEFAULT_PYTZ
        last_day_end = datetime.combine(expiration + timedelta(days=1), datetime.min.time())
        last_day_end = tz.localize(last_day_end) if hasattr(tz, "localize") else last_day_end.replace(tzinfo=tz)
        bound = last_day_end
        if use_roll_bound and current_dt is not None:
            from lumibot.tools import futures_roll

            roll_dt = futures_roll.contract_roll_date(getattr(asset, "symbol", ""), expiration)
            if roll_dt is not None:
                try:
                    cur_ts = pd.Timestamp(current_dt)
                    roll_ts = pd.Timestamp(roll_dt)
                    if cur_ts.tzinfo is not None and roll_ts.tzinfo is not None:
                        cur_utc = cur_ts.tz_convert("UTC")
                        roll_utc = roll_ts.tz_convert("UTC")
                    else:
                        cur_utc, roll_utc = cur_ts, roll_ts
                    if cur_utc < roll_utc:
                        roll_bound = roll_dt.astimezone(tz) if (roll_dt.tzinfo is not None and tz is not None) else roll_dt
                        bound = min(bound, roll_bound)
                except Exception:
                    pass
        return bound

    @staticmethod
    def _explicit_future_history_end(
        asset,
        end_dt: datetime,
        *,
        current_dt: Optional[datetime] = None,
        use_roll_bound: bool = True,
    ) -> datetime:
        """Clamp a history request for a dated futures contract to its roll or expiry bound.

        IBKR pages history backward from the requested end. A request that starts after a
        contract's expiration returns an empty page, so asking for the full run window loaded
        none of the contract's final weeks and left orders on it pending until the run ended.

        When ``use_roll_bound`` is True and ``current_dt`` is before the continuous-futures roll
        date for this contract, clamp the initial prefetch to the roll boundary so continuous-
        futures backtests reuse the warmed roll-aligned cache without downloading 10 to 40 days
        of unused post-roll tail bars per contract. If the simulation later advances to or past
        the roll date on that same dated contract, ``current_dt >= roll_end`` automatically
        expands the bound to ``expiration + 1 day``.
        """
        bound = InteractiveBrokersRESTBacktesting._explicit_future_contract_bound(
            asset,
            end_dt.tzinfo or LUMIBOT_DEFAULT_PYTZ,
            current_dt=current_dt,
            use_roll_bound=use_roll_bound,
        )
        return min(end_dt, bound) if bound is not None else end_dt

    def _pull_source_symbol_bars(
        self,
        asset,
        length,
        timestep=None,
        timeshift=None,
        quote=None,
        exchange=None,
        include_after_hours=True,
    ):
        asset_separated = asset
        quote_asset = quote
        if isinstance(asset_separated, tuple):
            asset_separated, quote_asset = asset_separated

        if isinstance(asset_separated, str):
            asset_separated = Asset(symbol=asset_separated)
        if timestep is None:
            timestep = self.get_timestep()

        dataset_key = self._normalize_timestep_key(timestep)
        end_dt = self.get_datetime()
        execution_shift = (
            timeshift.total_seconds() < 0
            if isinstance(timeshift, timedelta)
            else timeshift is not None and timeshift < 0
        )
        if execution_shift:
            if isinstance(timeshift, timedelta):
                shift_span = abs(timeshift)
            else:
                shift_qty, shift_unit = parse_timestep_qty_and_unit(dataset_key)
                unit_l = str(shift_unit or "").strip().lower()
                if "day" in unit_l:
                    bar_td = timedelta(days=max(1, int(shift_qty)))
                elif "hour" in unit_l:
                    bar_td = timedelta(hours=max(1, int(shift_qty)))
                elif "second" in unit_l:
                    bar_td = timedelta(seconds=max(1, int(shift_qty)))
                else:
                    bar_td = timedelta(minutes=max(1, int(shift_qty)))
                shift_span = bar_td * abs(timeshift)
            end_margin = max(timedelta(minutes=60), shift_span + timedelta(minutes=5))
        else:
            end_margin = timedelta(0)
        effective_horizon_dt = end_dt + end_margin

        # PERF: warm-cache minute backtests call `_pull_source_symbol_bars()` in tight loops. Once a
        # (asset, quote, timestep) series has been prefetched for the full backtest window, we can
        # skip start/end datetime calculations and downloader bookkeeping and slice immediately.
        quote_key = quote_asset if quote_asset is not None else _USD_FOREX
        effective_exchange = exchange if exchange is not None else self.exchange
        exchange_key = self._normalize_exchange_key(effective_exchange)
        fully_loaded_key = (asset_separated, quote_key, dataset_key, exchange_key)
        if fully_loaded_key in self._empty_prefetch_series:
            self._sync_futures_contract_metadata(asset_separated, quote=quote_asset, exchange=effective_exchange)
            return None
        roll_crossed = self._is_past_prefetch_end(fully_loaded_key, effective_horizon_dt)
        if fully_loaded_key in self._fully_loaded_series:
            now = end_dt
            if roll_crossed:
                # Keep `_prefetch_end_by_series[fully_loaded_key]` intact until a replacement fetch
                # proves coverage past the roll boundary (avoids falling through to a stale pre-roll frame).
                self._fully_loaded_series.discard(fully_loaded_key)
            else:
                canonical_key, legacy_key = self._build_dataset_keys(asset_separated, quote_asset, dataset_key, effective_exchange)
                data = self._data_store.get(canonical_key)
                if data is None and dataset_key == "minute":
                    data = self._data_store.get(legacy_key)
                if data is None:
                    return None
                self._sync_futures_contract_metadata(
                    asset_separated, getattr(data, "asset", None), quote=quote_asset, exchange=effective_exchange
                )
                bars = None
                try:
                    bars = data.get_bars(now, length=length, timestep=timestep, timeshift=timeshift)
                    if execution_shift:
                        return bars
                    if bars is not None and len(bars) >= length:
                        return bars
                except ValueError:
                    if execution_shift:
                        return None
                    bars = None
                loaded_start = self._prefetch_start_by_series.get(fully_loaded_key)
                if loaded_start is not None:
                    req_start, req_unit = self.get_start_datetime_and_ts_unit(
                        length, timestep, start_dt=now, start_buffer=timedelta(0)
                    )
                    req_unit = str(req_unit or "").strip().lower()
                    req_asset_type = self._normalize_asset_type(getattr(asset_separated, "asset_type", ""))
                    if req_asset_type in {"future", "cont_future"} and req_unit == "day":
                        req_start -= timedelta(days=5)
                    elif req_asset_type in {"future", "cont_future"} and req_unit in {"minute", "hour"}:
                        fut_start = ibkr_helper._futures_history_start_for_bars(now, length, dataset_key)
                        req_start = min(req_start, fut_start.astimezone(req_start.tzinfo))
                    try:
                        req_ts = pd.Timestamp(req_start)
                        loaded_ts = pd.Timestamp(loaded_start)
                        if req_ts.tzinfo is not None and loaded_ts.tzinfo is not None:
                            req_ts = req_ts.tz_convert("UTC")
                            loaded_ts = loaded_ts.tz_convert("UTC")
                        if req_ts >= loaded_ts:
                            # The requested lookback already lies within the prefetched window
                            # (e.g., before the earliest resolvable futures contract or near a
                            # symbol's history start). Refetching cannot produce earlier bars.
                            return bars
                    except Exception:
                        pass
                # A later strategy request can need a longer lookback than the
                # initial prefetch. Full simulation coverage does not prove that
                # every possible lookback is loaded.
                self._fully_loaded_series.discard(fully_loaded_key)

        # IBKR crypto/futures trade outside equity calendars; do not add the default 5-day padding.
        start_dt, ts_unit = self.get_start_datetime_and_ts_unit(
            length, timestep, start_dt=end_dt, start_buffer=timedelta(0)
        )
        ts_unit = str(ts_unit or "").strip().lower()
        asset_type = self._normalize_asset_type(getattr(asset_separated, "asset_type", ""))
        self._end_at_feed_cutoff(asset_separated, dataset_key)
        if asset_type == "cont_future" or (
            asset_type == "future"
            and getattr(asset_separated, "expiration", None) is None
            and getattr(asset_separated, "auto_expiry", None)
        ):
            self.mark_continuous_future_root(getattr(asset_separated, "symbol", ""))
        include_after_hours = self._ibkr_include_after_hours(asset_type, ts_unit)
        if asset_type in {"stock", "index"} and ts_unit in {"day", "minute", "hour"}:
            session_start = ibkr_helper._equity_history_start_for_bars(
                end_dt, length, dataset_key, include_after_hours=include_after_hours and asset_type == "stock",
            )
            session_start = session_start.astimezone(start_dt.tzinfo)
            # Daily session counting is exact. Keeping the generic calendar-day
            # padding makes complete SMA history look incomplete and reload it.
            start_dt = session_start if ts_unit == "day" else min(start_dt, session_start)
        if asset_type in {"future", "cont_future"} and ts_unit == "day":
            start_dt -= timedelta(days=5)
        elif asset_type in {"future", "cont_future"} and ts_unit in {"minute", "hour"}:
            # Count trading bars back through maintenance hours, weekends and
            # holidays; a wall-clock window comes back short across any of them.
            session_start = ibkr_helper._futures_history_start_for_bars(end_dt, length, dataset_key)
            counted_start = ibkr_helper._futures_history_start_for_bars(
                end_dt, length, dataset_key, holiday_sessions=False)
            counted_start = min(start_dt, counted_start.astimezone(start_dt.tzinfo))
            start_dt = min(start_dt, session_start.astimezone(start_dt.tzinfo))
        if asset_type in {"future", "cont_future"} and ts_unit in {"minute", "hour", "day"}:
            # Futures strategies frequently request very small slices (e.g., `length=2`) at the
            # beginning of the backtest window. If we only fetch the tiny requested slice, IBKR's
            # history endpoint can return slightly-stale bars and leave the Data object underfilled,
            # causing strategies to see "no bars available" and skip trading entirely.
            #
            # Fix: on first access, prefetch the full backtest window for the series and reuse it.
            quote_key = quote_asset if quote_asset is not None else _USD_FOREX
            key = (asset_separated, quote_key, dataset_key, exchange_key)
            if key not in self._fully_loaded_series:
                # Prefetch from the run start, except for an explicit contract first used
                # well after it (typically the new contract after a roll): that one starts a
                # week before now. Its bars before then are never read by this request, and
                # walking a back-month contract's minute history from the run start took
                # 30+ minutes per roll on a 12-month MES run (2026-11-13). A later request
                # with a longer lookback is still served: it misses the fast path above and
                # fetches its own window.
                anchor = self.datetime_start
                if asset_type == "future" and getattr(asset_separated, "expiration", None) is not None:
                    anchor = max(self.datetime_start, end_dt - timedelta(days=7))
                prev_open = self._previous_us_futures_session_open(anchor)
                if prev_open is not None:
                    prefetch_start = min(start_dt, prev_open)
                else:
                    prefetch_start = min(start_dt, anchor - timedelta(days=1))
                # Coverage is judged without the holiday padding: a padded start
                # that lands on a closed holiday has no bars to return.
                coverage_start = prefetch_start
                if ts_unit in {"minute", "hour"}:
                    coverage_start = min(counted_start, prev_open or (anchor - timedelta(days=1)))
                use_roll_bound = self._should_clamp_dated_future_to_roll(asset_separated, end_dt)
                base_end = self._delayed_prefetch_base_end(asset_separated, dataset_key, self.datetime_end)
                contract_bound = self._explicit_future_contract_bound(
                    asset_separated,
                    base_end.tzinfo or LUMIBOT_DEFAULT_PYTZ if base_end is not None else LUMIBOT_DEFAULT_PYTZ,
                    current_dt=effective_horizon_dt,
                    use_roll_bound=use_roll_bound,
                )
                prefetch_end = self._explicit_future_history_end(
                    asset_separated,
                    base_end,
                    current_dt=effective_horizon_dt,
                    use_roll_bound=use_roll_bound,
                )
                if base_end is not None and prefetch_end is not None:
                    try:
                        if ibkr_helper._to_utc(prefetch_end) < ibkr_helper._to_utc(base_end):
                            if contract_bound is None or ibkr_helper._to_utc(prefetch_end) < ibkr_helper._to_utc(contract_bound):
                                contract_bound = prefetch_end
                    except Exception:
                        pass
                self._update_pandas_data(
                    asset_separated,
                    quote_asset,
                    dataset_key,
                    start_dt=prefetch_start,
                    end_dt=prefetch_end,
                    exchange=effective_exchange,
                    include_after_hours=True,
                )
                data_prefetched = self._data_store.get(key)
                df_prefetched = getattr(data_prefetched, "df", None) if data_prefetched is not None else None
                if df_prefetched is None or df_prefetched.empty:
                    is_roll_wrapper_asset = bool(
                        asset_type == "cont_future"
                        or (
                            asset_type == "future"
                            and getattr(asset_separated, "expiration", None) is None
                            and getattr(asset_separated, "auto_expiry", None)
                        )
                    )
                    if is_roll_wrapper_asset:
                        self._empty_prefetch_series.add(key)
                else:
                    self._clamp_end_to_delayed_tail(
                        df_prefetched, dataset_key, asset=asset_separated, contract_bound=contract_bound
                    )
                    coverage_end = self._min_utc_datetime(prefetch_end, self.datetime_end)
                    if ibkr_helper.frame_covers_requested_window(
                        df_prefetched,
                        asset=asset_separated,
                        timestep=dataset_key,
                        start_dt=coverage_start,
                        end_dt=coverage_end,
                    ):
                        self._fully_loaded_series.add(key)
                        self._prefetch_start_by_series[key] = prefetch_start
                        full_expiry_end = self._explicit_future_history_end(
                            asset_separated, self.datetime_end, use_roll_bound=False
                        )
                        try:
                            prefetch_end_utc = pd.Timestamp(prefetch_end).tz_convert("UTC")
                            full_expiry_utc = pd.Timestamp(full_expiry_end).tz_convert("UTC")
                            if prefetch_end_utc < full_expiry_utc:
                                self._prefetch_end_by_series[key] = prefetch_end
                            else:
                                self._prefetch_end_by_series.pop(key, None)
                        except Exception:
                            self._prefetch_end_by_series.pop(key, None)
        elif asset_type in {"stock", "index"} and ts_unit in {"minute", "hour"}:
            # Match futures/crypto reuse for historical stock strategies. Keep
            # the endpoint fixed to the simulation, never the wall clock.
            # The buffer supplies completed bars across weekends/holidays.
            prefetch_start = min(start_dt, self.datetime_start) - timedelta(days=5)
            prefetch_end = self._delayed_prefetch_base_end(asset_separated, dataset_key, self.datetime_end)
            self._update_pandas_data(
                asset_separated, quote_asset, dataset_key,
                start_dt=prefetch_start, end_dt=prefetch_end,
                exchange=effective_exchange, include_after_hours=include_after_hours,
            )
            data_prefetched = self._data_store.get(fully_loaded_key)
            df_prefetched = getattr(data_prefetched, "df", None) if data_prefetched is not None else None
            self._clamp_end_to_delayed_tail(
                df_prefetched, dataset_key, asset=asset_separated
            )
            coverage_end = self._min_utc_datetime(prefetch_end, self.datetime_end)
            if ibkr_helper.frame_covers_requested_window(
                df_prefetched, asset=asset_separated,
                timestep=dataset_key, start_dt=self.datetime_start, end_dt=coverage_end,
            ):
                self._fully_loaded_series.add(fully_loaded_key)
                self._prefetch_start_by_series[fully_loaded_key] = prefetch_start
        elif asset_type in {"stock", "index"} and ts_unit == "day":
            # Equity/index daily strategies repeatedly request overlapping windows.
            # Prefetch the full backtest range once and reuse in-memory slices.
            key = (asset_separated, quote_asset if quote_asset is not None else _USD_FOREX, dataset_key, exchange_key)
            if key not in self._fully_loaded_series:
                try:
                    lookback_days = max(7, int(length) + 5)
                except Exception:
                    lookback_days = 7
                req_start = pd.Timestamp(start_dt)
                base_start = pd.Timestamp(self.datetime_start - timedelta(days=lookback_days))
                if req_start.tzinfo is None and base_start.tzinfo is not None:
                    req_start = safe_tz_localize(req_start, base_start.tzinfo)
                elif req_start.tzinfo is not None and base_start.tzinfo is None:
                    base_start = safe_tz_localize(base_start, req_start.tzinfo)
                prefetch_start = min(req_start, base_start).to_pydatetime()
                prefetch_end = self.datetime_end
                self._update_pandas_data(
                    asset_separated,
                    quote_asset,
                    dataset_key,
                    start_dt=prefetch_start,
                    end_dt=prefetch_end,
                    exchange=effective_exchange,
                    include_after_hours=include_after_hours,
                )
                data_prefetched = self._data_store.get(key)
                df_prefetched = getattr(data_prefetched, "df", None) if data_prefetched is not None else None
                if ibkr_helper.frame_covers_requested_window(
                    df_prefetched,
                    asset=asset_separated,
                    timestep=dataset_key,
                    start_dt=prefetch_start,
                    end_dt=prefetch_end,
                ):
                    self._fully_loaded_series.add(key)
                    self._prefetch_start_by_series[key] = prefetch_start
        elif asset_type == "crypto" and ts_unit == "day":
            # Prefetch daily series for the full backtest window on first access so we do not
            # hammer the downloader once per simulated day.
            key = (asset_separated, quote_asset if quote_asset is not None else _USD_FOREX, dataset_key, exchange_key)
            if key not in self._fully_loaded_series:
                prefetch_start = min(start_dt, self.datetime_start - timedelta(days=max(7, int(length) + 5)))
                prefetch_end = self.datetime_end
                self._update_pandas_data(
                    asset_separated,
                    quote_asset,
                    dataset_key,
                    start_dt=prefetch_start,
                    end_dt=prefetch_end,
                    exchange=effective_exchange,
                    include_after_hours=True,
                )
                data_prefetched = self._data_store.get(key)
                df_prefetched = getattr(data_prefetched, "df", None) if data_prefetched is not None else None
                if ibkr_helper.frame_covers_requested_window(
                    df_prefetched,
                    asset=asset_separated,
                    timestep=dataset_key,
                    start_dt=prefetch_start,
                    end_dt=prefetch_end,
                ):
                    self._fully_loaded_series.add(key)
                    self._prefetch_start_by_series[key] = prefetch_start
        elif asset_type == "crypto" and ts_unit == "minute":
            # Crypto is 24/7 but IBKR history calls are still expensive. Intraday strategies can call
            # `get_historical_prices()` tens of thousands of times; prefetch the full window once
            # and then slice in-memory for warm-cache speed.
            key = (asset_separated, quote_asset if quote_asset is not None else _USD_FOREX, dataset_key, exchange_key)
            if key not in self._fully_loaded_series:
                self._update_pandas_data(
                    asset_separated,
                    quote_asset,
                    dataset_key,
                    start_dt=self.datetime_start,
                    end_dt=self.datetime_end,
                    exchange=effective_exchange,
                    include_after_hours=True,
                )
                data_prefetched = self._data_store.get(key)
                df_prefetched = getattr(data_prefetched, "df", None) if data_prefetched is not None else None
                if ibkr_helper.frame_covers_requested_window(
                    df_prefetched,
                    asset=asset_separated,
                    timestep=dataset_key,
                    start_dt=self.datetime_start,
                    end_dt=self.datetime_end,
                ):
                    self._fully_loaded_series.add(key)
                    self._prefetch_start_by_series[key] = self.datetime_start
        else:
                self._update_pandas_data(
                    asset_separated,
                    quote_asset,
                    dataset_key,
                    start_dt=start_dt,
                    end_dt=end_dt,
                    exchange=effective_exchange,
                    include_after_hours=include_after_hours,
                )
        # PERF: avoid `PandasData.find_asset_in_data_store()` candidate generation on every call.
        # IBKR uses stable canonical keys; slice directly from the cached `Data` object.
        canonical_key, legacy_key = self._build_dataset_keys(asset_separated, quote_asset, dataset_key, effective_exchange)
        data = self._data_store.get(canonical_key)
        if data is None and dataset_key == "minute":
            data = self._data_store.get(legacy_key)
        if data is None:
            return None
        self._sync_futures_contract_metadata(
            asset_separated, getattr(data, "asset", None), quote=quote_asset, exchange=effective_exchange
        )
        if roll_crossed and not self._advance_prefetch_end_if_covered(fully_loaded_key, data):
            return None

        now = self.get_datetime()
        try:
            return data.get_bars(now, length=length, timestep=timestep, timeshift=timeshift)
        except ValueError:
            return None

    def get_historical_prices_between_dates(
        self,
        asset,
        timestep="minute",
        quote=None,
        exchange=None,
        include_after_hours=True,
        start_date=None,
        end_date=None,
    ):
        asset_separated = asset
        quote_asset = quote
        if isinstance(asset_separated, tuple):
            asset_separated, quote_asset = asset_separated

        if isinstance(asset_separated, str):
            asset_separated = Asset(symbol=asset_separated)
        if start_date is None or end_date is None:
            return None

        dataset_key = self._normalize_timestep_key(timestep)
        qty, unit = parse_timestep_qty_and_unit(dataset_key)
        unit = str(unit or "").strip().lower()
        asset_type = self._normalize_asset_type(getattr(asset_separated, "asset_type", ""))
        include_after_hours = self._ibkr_include_after_hours(asset_type, unit)
        effective_exchange = exchange if exchange is not None else self.exchange
        self._update_pandas_data(
            asset_separated,
            quote_asset,
            dataset_key,
            start_dt=start_date,
            end_dt=end_date,
            exchange=effective_exchange,
            include_after_hours=include_after_hours,
        )

        canonical_key, legacy_key = self._build_dataset_keys(asset_separated, quote_asset, dataset_key, effective_exchange)
        data = self._data_store.get(canonical_key)
        if data is None and dataset_key == "minute":
            data = self._data_store.get(legacy_key)
        if data is None:
            return None
        self._sync_futures_contract_metadata(
            asset_separated, getattr(data, "asset", None), quote=quote_asset, exchange=effective_exchange
        )

        try:
            response = data.get_bars_between_dates(start_date=start_date, end_date=end_date, timestep=timestep)
        except ValueError:
            response = None
        if response is None:
            return None
        return self._parse_source_symbol_bars(response, asset_separated, quote=quote_asset)
