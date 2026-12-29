"""Kalshi completed-candle replay using PandasData and BacktestingBroker.

Like PolymarketBacktesting, this loads ordinary Data/Bars. Kalshi candles are
end-labelled and include real quote OHLC, so their availability and fills are
handled without borrowing Polymarket's close-time resolution shortcut.
"""

from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from threading import RLock

import pandas as pd

from lumibot.data_sources import PandasData
from lumibot.data_sources.kalshi_data import KalshiData
from lumibot.entities import Asset, Bars, Data, Order, Quote
from lumibot.tools.kalshi_client import KalshiClient


class KalshiBacktesting(PandasData):
    """Selected YES/NO candle replay; depth and queue fills remain estimates."""

    SOURCE = "KALSHI_BACKTESTING"

    def __init__(
        self,
        datetime_start,
        datetime_end,
        *,
        assets=None,
        pandas_data=None,
        kalshi_data=None,
        market_metadata=None,
        timestep="minute",
        quote=None,
        fee_rate="0.07",
        maker_fee_rate="0",
        balance_precision="0.0001",
        config=None,
        **kwargs,
    ):
        if kalshi_data is not None:
            self.kalshi_data = kalshi_data
            self._owns_kalshi_data = False
        else:
            backtest_config = dict(config or {})

            def _has_nonempty_url(key: str) -> bool:
                val = backtest_config.get(key)
                return isinstance(val, str) and bool(val.strip())

            has_explicit_env = (
                any(
                    key in backtest_config and backtest_config[key] is not None
                    for key in ("IS_DEMO", "KALSHI_IS_DEMO")
                )
                or any(
                    _has_nonempty_url(key)
                    for key in ("BASE_URL", "KALSHI_BASE_URL", "READ_BASE_URL", "KALSHI_READ_BASE_URL")
                )
            )
            if not has_explicit_env:
                backtest_config.pop("KALSHI_BASE_URL", None)
                backtest_config.pop("KALSHI_READ_BASE_URL", None)
                backtest_config["IS_DEMO"] = False
                backtest_config["BASE_URL"] = KalshiClient.PRODUCTION_URL
                backtest_config["READ_BASE_URL"] = KalshiClient.PRODUCTION_READ_URL
            backtest_config.setdefault("API_KEY_ID", None)
            backtest_config.setdefault("PRIVATE_KEY", None)
            backtest_config.setdefault("PRIVATE_KEY_PATH", None)
            self.kalshi_data = KalshiData(config=backtest_config)
            self._owns_kalshi_data = True
        self.quote_asset = quote or Asset("USD", "forex")
        self._prediction_period, _ = KalshiData._history_period(timestep)
        self.fee_rate = Decimal(str(fee_rate))
        self.maker_fee_rate = Decimal(str(maker_fee_rate))
        self.balance_precision = Decimal(str(balance_precision))
        if self.fee_rate < 0 or self.balance_precision <= 0:
            raise ValueError("Backtest fee rate must be nonnegative and balance precision positive")
        self._market_metadata = dict(market_metadata or {})
        self._frames = {}
        self._discovery_cache = {}
        self._load_lock = RLock()
        loaded = list(pandas_data.values()) if isinstance(pandas_data, dict) else list(pandas_data or [])
        for asset in assets or []:
            self.kalshi_data._validate_asset(asset, self.quote_asset)
            bars = self.kalshi_data.get_historical_prices(asset, None, timestep, start=datetime_start, end=datetime_end)
            self._frames[asset] = bars.df.copy()
            if asset.symbol not in self._market_metadata:
                self._market_metadata[asset.symbol] = self.kalshi_data.get_market_metadata(asset)
            if bars.df.empty:
                continue
            native = (
                "day"
                if self._prediction_period % 1440 == 0
                else "hour"
                if self._prediction_period % 60 == 0
                else "minute"
            )
            loaded.append(Data(asset, bars.df, timestep=native, quote=self.quote_asset))
        for item in loaded:
            asset = item.asset[0] if isinstance(item.asset, tuple) else item.asset
            self.kalshi_data._validate_asset(asset, self.quote_asset)
            self._frames.setdefault(asset, item.df.copy().sort_index())
            if asset.symbol not in self._market_metadata:
                self._market_metadata[asset.symbol] = self.kalshi_data.get_market_metadata(asset)
        kwargs.setdefault("market", "24/7")
        super().__init__(
            datetime_start=datetime_start,
            datetime_end=datetime_end,
            pandas_data=loaded,
            auto_adjust=kwargs.pop("auto_adjust", False),
            **kwargs,
        )
        self.name = "kalshi_backtesting"
        self.load_data()

    def load_data(self):
        # Reuse PandasData's store/calendar; do not forward-fill absent candles
        # or turn their empty trade prices into fabricated executions.
        self._data_store = self.pandas_data
        index = pd.DatetimeIndex([self.datetime_start, self.datetime_end])
        for frame in self._frames.values():
            index = index.union(frame.index)
        for row in self._market_metadata.values():
            if row.get("settlement_ts"):
                index = index.union(pd.DatetimeIndex([KalshiData._utc(row["settlement_ts"])]))
        index = index.tz_convert(self.datetime_start.tzinfo).sort_values().unique()
        self._date_index = index[(index >= self.datetime_start) & (index <= self.datetime_end)]
        self._timestep = (
            "day" if self._prediction_period % 1440 == 0 else "hour" if self._prediction_period % 60 == 0 else "minute"
        )
        self._find_asset_in_data_store_cache.clear()
        return self.get_trading_days_pandas()

    def _available(self, asset, end=None):
        KalshiData._validate_asset(asset)
        self._ensure_loaded(asset)
        frame = self._frames.get(asset)
        if frame is None:
            return pd.DataFrame(
                columns=["open", "high", "low", "close", "volume"], index=pd.DatetimeIndex([], tz="UTC")
            )
        end = KalshiData._utc(end if end is not None else self.get_datetime())
        return frame[frame.index <= end]

    def _ensure_loaded(self, asset):
        """Discover ordinary strategy assets on first use, once per outcome.

        Keep the same bounded provider history, PandasData store and simulated
        clock as explicitly preloaded assets. Empty histories are cached too;
        they must not cause a request on every trading iteration.
        """
        # The standard bulk-history API uses worker threads. Publish each
        # outcome's frame/store/calendar together, and avoid duplicate fetches.
        with self._load_lock:
            if asset in self._frames:
                return
            bars = self.kalshi_data.get_historical_prices(
                asset, None, f"{self._prediction_period}min",
                start=self.datetime_start, end=self.datetime_end,
            )
            frame = bars.df.copy().sort_index()
            if asset.symbol not in self._market_metadata:
                self._market_metadata[asset.symbol] = self.kalshi_data.get_market_metadata(asset)
            self._frames[asset] = frame
            if not frame.empty:
                data = Data(asset, frame, timestep=self._timestep, quote=self.quote_asset)
                self.pandas_data.update(self._set_pandas_data_keys([data]))
            self.load_data()

    def get_historical_prices(
        self, asset, length, timestep="", timeshift=None, quote=None, exchange=None, include_after_hours=True, **kwargs
    ):
        period, _ = KalshiData._history_period(timestep or f"{self._prediction_period}min")
        now = end = KalshiData._utc(self.get_datetime())
        if timeshift is not None:
            end -= (
                pd.Timedelta(minutes=period * timeshift)
                if isinstance(timeshift, (int, float))
                else pd.Timedelta(timeshift)
            )
        # A negative offset cannot make a preloaded future candle observable.
        end = min(end, now)
        frame = self._available(asset, end).copy()
        if period > self._prediction_period and not frame.empty:
            aggregation = {
                "open": "first",
                "high": "max",
                "low": "min",
                "close": "last",
                "volume": lambda values: values.sum(min_count=1),
            }
            aggregation.update({k: "last" for k in ("bid", "ask", "open_interest") if k in frame})
            frame = frame.resample(f"{period}min", closed="right", label="right").agg(aggregation)
            frame = frame[frame.index <= end].dropna(how="all")
        if length is not None:
            frame = frame.tail(int(length))
        return Bars(frame, self.SOURCE, asset, quote=quote or self.quote_asset)

    @staticmethod
    def _number(row, key):
        value = row.get(key)
        return None if value is None or pd.isna(value) else float(value)

    def get_last_price(self, asset, quote=None, exchange=None):
        frame = self._available(asset)
        prices = frame["close"].dropna()
        return float(prices.iloc[-1]) if len(prices) else None

    def get_quote(self, asset, quote=None, exchange=None):
        frame = self._available(asset)
        if frame.empty:
            return Quote(asset)
        row, stamp = frame.iloc[-1], frame.index[-1]
        return Quote(
            asset,
            price=self.get_last_price(asset),
            bid=self._number(row, "bid"),
            ask=self._number(row, "ask"),
            volume=self._number(row, "volume"),
            timestamp=stamp,
            quote_time=stamp,
            bid_time=stamp,
            ask_time=stamp,
            raw_data={
                "bar_timestamp": stamp,
                "bar_timestep": self._timestep,
                "source": self.SOURCE,
                "liquidity_model": "historical candle close; depth unavailable",
            },
        )

    @staticmethod
    def _is_created_by(row, now):
        """Return False when a market's public open/creation timestamp is strictly in the future."""
        if not isinstance(row, dict):
            return False
        opened = row.get("open_time") or row.get("created_time")
        if not opened:
            return True
        try:
            return KalshiData._utc(opened) <= now
        except Exception:
            return True

    @staticmethod
    def _point_in_time_status(row, now):
        if row.get("settlement_ts"):
            try:
                if KalshiData._utc(row["settlement_ts"]) <= now:
                    return "settled"
            except Exception:
                pass
        if row.get("close_time"):
            try:
                if now >= KalshiData._utc(row["close_time"]):
                    return "closed"
            except Exception:
                pass
        return "active"

    @staticmethod
    def _close_sort_key(row):
        close_time = row.get("close_time")
        ticker = str(row.get("ticker") or "")
        if close_time:
            try:
                return (KalshiData._utc(close_time), ticker)
            except Exception:
                pass
        return (pd.Timestamp.max.tz_localize("UTC"), ticker)

    @staticmethod
    def _matches_local_filters(row, *, query=None, category=None, tags=None, series_ticker=None, event_ticker=None):
        if not isinstance(row, dict) or not row.get("ticker"):
            return False
        if series_ticker and row.get("series_ticker") != series_ticker:
            return False
        if event_ticker and row.get("event_ticker") != event_ticker:
            return False
        if category and str(row.get("category") or "").casefold() != str(category).casefold():
            return False
        if tags:
            req_tags = {str(t).casefold() for t in (tags if isinstance(tags, (list, tuple, set)) else str(tags).split(","))}
            row_tags = {str(t).casefold() for t in (row.get("tags") or [])}
            if req_tags and not (req_tags & row_tags):
                return False
        terms = (query or "").casefold().split()
        if terms:
            text = " ".join(str(row.get(k, "")) for k in ("ticker", "title", "subtitle", "tags", "series_ticker")).casefold()
            if not all(term in text for term in terms):
                return False
        return True

    def _discover_point_in_time_candidates(self, query, limit, kwargs):
        """Fetch & cache historical + open candidates for a backtest search scope (zero look-ahead)."""
        base_kwargs = {k: v for k, v in kwargs.items() if k != "status"}
        tags_val = base_kwargs.get("tags")
        tags_key = tuple(tags_val) if isinstance(tags_val, (list, tuple)) else tags_val
        cache_key = (
            query,
            base_kwargs.get("category"),
            tags_key,
            base_kwargs.get("series_ticker"),
            base_kwargs.get("event_ticker"),
            tuple(sorted((k, repr(v)) for k, v in base_kwargs.items() if k not in ("category", "tags", "series_ticker", "event_ticker"))),
        )
        with self._load_lock:
            cached = self._discovery_cache.get(cache_key)
        if cached is not None:
            return cached

        is_scoped = bool(base_kwargs.get("series_ticker") or base_kwargs.get("event_ticker"))
        fetch_limit = min(max(int(limit) * 10, 150), 250) if is_scoped else min(max(int(limit) * 2, 15), 30)
        start_ts = int(KalshiData._utc(self.datetime_start).timestamp())
        end_ts = int((KalshiData._utc(self.datetime_end) + pd.Timedelta(days=14)).timestamp())
        merged = {}

        # Include preloaded / previously cached metadata matching this scope.
        with self._load_lock:
            local_rows = list(self._market_metadata.values())
        for row in local_rows:
            if self._matches_local_filters(
                row,
                query=query,
                category=base_kwargs.get("category"),
                tags=tags_val,
                series_ticker=base_kwargs.get("series_ticker"),
                event_ticker=base_kwargs.get("event_ticker"),
            ):
                merged[row["ticker"]] = row

        # Query markets that were settled inside/just after the backtest window (Kalshi returns newest-first,
        # so bounding max_close_ts prevents post-backtest markets from crowding out daily/weekly series!)
        # plus currently open long-dated markets.
        settled_kwargs = dict(base_kwargs)
        settled_kwargs.setdefault("min_close_ts", start_ts)
        settled_kwargs.setdefault("max_close_ts", end_ts)
        for status_arg, extra_kwargs, lim in (
            ("settled", settled_kwargs, fetch_limit),
            ("open", base_kwargs, min(max(int(limit), 10), 20)),
        ):
            try:
                rows = self.kalshi_data.search_markets(query=query, limit=lim, status=status_arg, **extra_kwargs) or []
            except Exception:
                rows = []
            for row in rows:
                ticker = row.get("ticker") if isinstance(row, dict) else None
                if ticker and ticker not in merged:
                    merged[ticker] = row

        # Also check archived /historical/markets for scoped series/event lookups (older backtests).
        if base_kwargs.get("series_ticker") or base_kwargs.get("event_ticker"):
            hist_params = {"limit": min(fetch_limit, 200)}
            if base_kwargs.get("series_ticker"):
                hist_params["series_ticker"] = base_kwargs["series_ticker"]
            if base_kwargs.get("event_ticker"):
                hist_params["event_ticker"] = base_kwargs["event_ticker"]
            try:
                payload = self.kalshi_data._client.request(
                    "GET", "/historical/markets", params=hist_params, authenticated=False
                )
                for row in payload.get("markets") or []:
                    if isinstance(row, dict) and row.get("ticker"):
                        market = self.kalshi_data._discovery_market(row)
                        if self._matches_local_filters(market, query=query):
                            merged.setdefault(market["ticker"], market)
            except Exception:
                pass

        result = list(merged.values())
        with self._load_lock:
            for row in result:
                ticker = row.get("ticker")
                if ticker:
                    self._market_metadata.setdefault(ticker, row)
            self._discovery_cache[cache_key] = result
        return result

    def search_markets(self, query=None, limit=20, **kwargs):
        """Find markets through the same public call live trading uses.

        Rows keep their identity, timing and rules. Future markets (open_time > now),
        prices, and any result not yet settled at the simulated time are excluded/removed
        so discovery cannot see the future.
        """
        now = KalshiData._utc(self.get_datetime())
        requested_status = kwargs.get("status")
        wants_active = requested_status is None or str(requested_status).strip().lower() in ("open", "active")

        if isinstance(self.kalshi_data, KalshiData) and wants_active:
            candidates = self._discover_point_in_time_candidates(query, limit, kwargs)
            visible = [
                row
                for row in candidates
                if self._is_created_by(row, now) and self._point_in_time_status(row, now) == "active"
            ]
            visible.sort(key=self._close_sort_key)
            return [self._visible_market_row(row) for row in visible[: int(limit)]]

        rows = self.kalshi_data.search_markets(query=query, limit=limit, **kwargs) or []
        with self._load_lock:
            for row in rows:
                if isinstance(row, dict) and row.get("ticker"):
                    self._market_metadata.setdefault(row["ticker"], row)
        return [self._visible_market_row(row) for row in rows if self._is_created_by(row, now)]

    def get_event(self, event_id=None, slug=None, **kwargs):
        """Read an event point-in-time, redacting future markets and unsettled outcomes."""
        event = self.kalshi_data.get_event(event_id=event_id, slug=slug, **kwargs)
        if not isinstance(event, dict):
            return {}
        now = KalshiData._utc(self.get_datetime())
        result = dict(event)
        raw_markets = result.get("markets")
        if isinstance(raw_markets, list):
            visible = []
            with self._load_lock:
                for row in raw_markets:
                    if isinstance(row, dict) and row.get("ticker"):
                        self._market_metadata.setdefault(row["ticker"], row)
            for row in raw_markets:
                if self._is_created_by(row, now):
                    visible.append(self._visible_market_row(row))
            result["markets"] = visible
        return result

    def get_market_metadata(self, market=None, **kwargs):
        ticker = market.symbol if isinstance(market, Asset) else (market or kwargs.get("market_id") or kwargs.get("ticker"))
        if not isinstance(ticker, str) or not ticker:
            return {}
        with self._load_lock:
            if ticker not in self._market_metadata:
                try:
                    fetched = self.kalshi_data.get_market_metadata(ticker)
                except Exception:
                    fetched = {}
                self._market_metadata[ticker] = dict(fetched) if isinstance(fetched, dict) else {}
            raw = self._market_metadata.get(ticker) or {}
        if not raw:
            return {}
        now = KalshiData._utc(self.get_datetime())
        if not self._is_created_by(raw, now):
            return {}
        return self._visible_market_row(raw)

    def _visible_market_row(self, source_row):
        row = dict(source_row or {})
        now = KalshiData._utc(self.get_datetime())
        settled = row.get("settlement_ts") and KalshiData._utc(row["settlement_ts"]) <= now
        for key in list(row):
            if (
                "price" in key
                or "bid" in key
                or "ask" in key
                or key.startswith("volume")
                or key.startswith("open_interest")
            ):
                row.pop(key)
        if not settled:
            for key in (
                "result",
                "settlement_value_dollars",
                "settlement_ts",
                "expiration_value",
                "updated_time",
                "occurrence_datetime",
            ):
                row.pop(key, None)
        row["status"] = (
            "settled"
            if settled
            else "closed"
            if row.get("close_time") and now >= KalshiData._utc(row["close_time"])
            else "active"
        )
        return row

    def get_resolution_status(self, market=None, **kwargs):
        row = self.get_market_metadata(market)
        return {
            "resolved": row.get("status") == "settled",
            "status": row.get("status", "unknown"),
            "winner": row.get("result"),
            "settlement_price": row.get("settlement_value_dollars"),
        }

    def get_prediction_contract_opposite(self, asset):
        if asset.asset_type != "prediction_contract":
            return None
        return Asset.from_dict({**asset.to_dict(), "outcome": "no" if asset.outcome == "yes" else "yes"})

    def validate_order(self, order):
        KalshiData._validate_asset(order.asset, order.quote, order.exchange)
        quantity = Decimal(str(order.quantity))
        if quantity <= 0 or quantity % Decimal(".01"):
            raise ValueError("Kalshi contract quantity must be positive in increments of .01")
        if order.order_type not in (Order.OrderType.MARKET, Order.OrderType.LIMIT):
            raise ValueError("Kalshi has no native stop/trailing/compound order at this endpoint")
        if order.limit_price is not None and not 0 < order.limit_price < 1:
            raise ValueError("Kalshi order limit price must be between zero and one")
        if str(order.time_in_force).lower() == "gtd" and order.good_till_date is None:
            raise ValueError("Kalshi GTD requires good_till_date")
        options = order.custom_params or {}
        if (getattr(order, "reduce_only", False) or options.get("reduce_only")) and str(order.time_in_force).lower() != "ioc":
            raise ValueError("Kalshi reduce_only requires time_in_force='ioc'")
        if options.get("post_only"):
            if order.order_type != Order.OrderType.LIMIT:
                raise ValueError("Kalshi post_only requires a limit order")
            quote = self.get_quote(order.asset)
            crossed = (order.is_buy_order() and quote.ask is not None and order.limit_price >= quote.ask) or (
                order.is_sell_order() and quote.bid is not None and order.limit_price <= quote.bid
            )
            if crossed:
                raise ValueError("Kalshi post_only order would cross the historical quote")

    def get_backtest_fill_price(self, order):
        self._ensure_loaded(order.asset)
        metadata = self._market_metadata.get(order.asset.symbol, {})
        if metadata.get("close_time") and KalshiData._utc(self.get_datetime()) >= KalshiData._utc(
            metadata["close_time"]
        ):
            return None
        frame = self._available(order.asset)
        if frame.empty or KalshiData._utc(frame.index[-1]) < KalshiData._utc(self.get_datetime()).floor(
            f"{self._prediction_period}min"
        ):
            return None
        price = self._number(frame.iloc[-1], "ask" if order.is_buy_order() else "bid")
        if price is None or not 0 < price < 1:
            return None
        if order.order_type == Order.OrderType.LIMIT:
            if (order.is_buy_order() and order.limit_price < price) or (
                order.is_sell_order() and order.limit_price > price
            ):
                return None
        return order.limit_price if (order.custom_params or {}).get("post_only") else price

    def get_backtest_fill_quantity(self, order, broker):
        if not (getattr(order, "reduce_only", False) or (order.custom_params or {}).get("reduce_only")):
            return order.quantity
        closing_asset = order.asset if order.is_sell_order() else self.get_prediction_contract_opposite(order.asset)
        position = broker.get_tracked_position(order.strategy, closing_asset)
        return min(order.quantity, max(0, position.quantity) if position is not None else 0)

    def calculate_backtest_trade_cost(self, order, price, quantity=None):
        quantity, price = Decimal(str(order.quantity if quantity is None else quantity)), Decimal(str(price))
        rate = self.maker_fee_rate if (order.custom_params or {}).get("post_only") else self.fee_rate
        model_fee = rate * quantity * price * (1 - price)
        trade_fee = model_fee.quantize(Decimal(".000001"), rounding=ROUND_CEILING)
        revenue = quantity * price * (-1 if order.is_buy_order() else 1)
        aligned = ((revenue - trade_fee) / self.balance_precision).to_integral_value(
            rounding=ROUND_FLOOR
        ) * self.balance_precision
        return revenue - aligned

    def process_backtest_lifecycle(self, broker, strategy):
        now = KalshiData._utc(self.get_datetime())
        for order in list(broker.get_active_tracked_orders(strategy.name)):
            row = self._market_metadata.get(order.asset.symbol, {})
            if row.get("close_time") and now >= KalshiData._utc(row["close_time"]):
                broker.cancel_order(order)
        for position in list(broker.get_tracked_positions(strategy.name)):
            if position.asset.asset_type != "prediction_contract":
                continue
            row = self._market_metadata.get(position.asset.symbol, {})
            if not row.get("settlement_ts") or now < KalshiData._utc(row["settlement_ts"]):
                continue
            value = row.get("settlement_value_dollars")
            if value is None and row.get("result") in ("yes", "no"):
                value = 1 if row["result"] == "yes" else 0
            if value is None:
                continue
            value = Decimal(str(value))
            value = value if position.asset.outcome == "yes" else Decimal(1) - value
            if not 0 <= value <= 1:
                raise ValueError("Kalshi settlement payout must be between zero and one")
            payout = float(Decimal(str(position.quantity)) * value)
            strategy._set_cash_position(strategy.cash + payout)
            strategy._record_backtest_cash_event(
                event_type="other_cash",
                amount=payout,
                raw_type="settlement",
                raw_subtype="prediction_settlement",
                description=f"Settlement of {position.asset}",
                is_external_cash_flow=False,
            )
            order = Order(strategy.name, position.asset, position.quantity, "sell", quote=self.quote_asset)
            broker._process_trade_event(order, broker.CASH_SETTLED, price=value, filled_quantity=position.quantity)

    def shutdown(self):
        super().shutdown()
        if self._owns_kalshi_data:
            self.kalshi_data.shutdown()
