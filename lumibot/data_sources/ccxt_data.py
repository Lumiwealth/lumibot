from __future__ import annotations

import time
from threading import Lock

from lumibot._lazy_imports import LazyLogger, LazyModule, lazy_class

from lumibot.tools.pem_utils import normalize_pem_key

from .data_source import DataSource

logger = LazyLogger(__name__)
datetime = LazyModule("datetime")
pd = LazyModule("pandas")
ccxt = LazyModule("ccxt")
Asset = lazy_class("lumibot.entities", "Asset")


_BINANCE_DEMO_EXCHANGES = frozenset({"binance", "binanceusdm", "binancecoinm"})


def _is_ccxt_rate_limit_error(exc: Exception) -> bool:
    """Return True when a CCXT exception indicates an HTTP 429 / rate-limit rejection."""
    try:
        import ccxt as _ccxt

        if isinstance(exc, _ccxt.RateLimitExceeded):
            return True
        if isinstance(
            exc,
            (
                _ccxt.AuthenticationError,
                _ccxt.PermissionDenied,
                _ccxt.AccountNotEnabled,
                _ccxt.BadSymbol,
                _ccxt.BadRequest,
                _ccxt.InvalidOrder,
                _ccxt.OrderNotFound,
                _ccxt.InsufficientFunds,
                _ccxt.NotSupported,
                _ccxt.ArgumentsRequired,
            ),
        ):
            return False
    except Exception:
        pass
    msg = str(exc).lower()
    return "429" in msg or "rate limit" in msg or "too many requests" in msg


def call_with_ccxt_rate_limit_retry(fn, *, max_attempts: int = 3, base_delay: float = 0.5):
    """Execute a CCXT REST call with bounded exponential backoff on HTTP 429 / rate limits."""
    attempts = max(1, int(max_attempts))
    for attempt in range(attempts):
        try:
            return fn()
        except Exception as exc:
            if attempt + 1 >= attempts or not _is_ccxt_rate_limit_error(exc):
                raise
            delay = min(base_delay * (2 ** attempt), 4.0)
            logger.warning(
                "CCXT rate limit hit (%s); retrying attempt %d/%d in %.2fs",
                type(exc).__name__,
                attempt + 2,
                attempts,
                delay,
            )
            time.sleep(delay)

# Keys inside CCXT market["info"] that LumiBot or CCXT adapters inspect at runtime.
_CCXT_MARKET_INFO_KEEP_KEYS = frozenset({
    "type",
    "markSymbol",
    "contractUnderlyingAssets",
    "fundingInterval",
    "fundingRate8hSymbol",
    "fundingRateSymbol",
    "instType",
    "instId",
    "instFamily",
    "symbol",
    "status",
    "priceScale",
    "ratioScale",
    "valueScale",
    "ctVal",
    "ctMult",
    "lotSz",
    "tickSz",
    "contractType",
    "settleCurrency",
    "quoteCurrency",
    "baseCurrency",
    "filters",
    "stepSize",
    "tickSize",
})


def configure_ccxt_sandbox_mode(api, is_sandbox: bool) -> None:
    """Enable sandbox/demo mode safely across CCXT exchanges.

    CCXT deprecated ``set_sandbox_mode(True)`` for Binance futures/demo endpoints
    in favor of ``enable_demo_trading(True)``. Use demo trading on the Binance
    exchange family when available and ``sandbox=True`` is requested.
    """
    exchange_id = str(getattr(api, "id", "") or "").lower()
    if (
        is_sandbox
        and exchange_id in _BINANCE_DEMO_EXCHANGES
        and callable(getattr(api, "enable_demo_trading", None))
        and "demo" in (getattr(api, "urls", None) or {})
    ):
        if getattr(api, "isSandboxModeEnabled", False):
            api.set_sandbox_mode(False)
        api.enable_demo_trading(True)
        return
    api.set_sandbox_mode(is_sandbox)


def slim_ccxt_market_info(market: dict) -> dict:
    """Return a shallow copy of a CCXT market dict with bloated unused raw ``info`` fields stripped."""
    if not isinstance(market, dict):
        return market
    info = market.get("info")
    if not isinstance(info, dict) or not info:
        return dict(market)
    slim_info = {k: v for k, v in info.items() if k in _CCXT_MARKET_INFO_KEEP_KEYS}
    copied = dict(market)
    copied["info"] = slim_info
    return copied


def slim_ccxt_markets(markets: dict | None) -> dict:
    """Return a copy of a CCXT markets mapping with unused raw ``info`` blobs removed."""
    if not isinstance(markets, dict):
        return {}
    return {symbol: slim_ccxt_market_info(market) for symbol, market in markets.items()}


class CcxtData(DataSource):
    SOURCE = "CCXT"
    MIN_TIMESTEP = "minute"
    TIMESTEP_MAPPING = [
        {"timestep": "minute", "representations": ["1m"]},
        {"timestep": "day", "representations": ["1d"]},
    ]
    IS_BACKTESTING_DATA_SOURCE = False

    """Common base class for data_sources/ccxt and brokers/ccxt"""

    @staticmethod
    def _format_datetime(dt):
        return pd.Timestamp(dt).isoformat()

    def __init__(self, config, max_workers=20, chunk_size=100, **kwargs):
        super().__init__(**kwargs)
        self.name = "ccxt"
        self.max_workers = min(max_workers, 200)
        self._markets_loaded = False
        self._markets_lock = Lock()
        self._stream = None

        # When requesting data for assets for example,
        # if there is too many assets, the best thing to do would
        # be to split it into chunks and request data for each chunk
        self.chunk_size = min(chunk_size, 100)

        try:
            import ccxt

            exchange_class = getattr(ccxt, config["exchange_id"])
        except (ImportError, AttributeError, KeyError):
            raise Exception(
                "Could not find exchange named '{}'. Are you sure you are spelling the exchange_id correctly?".format(
                    config["exchange_id"]
                )
            )

        normalized_config = dict(config)
        for key_field in ("secret", "privateKey"):
            if isinstance(normalized_config.get(key_field), str):
                normalized_config[key_field] = normalize_pem_key(normalized_config[key_field])
        self.config = normalized_config
        is_sandbox = True if "sandbox" not in normalized_config else normalized_config["sandbox"]
        init_config = dict(normalized_config)
        if is_sandbox and str(normalized_config.get("exchange_id") or "").lower() in _BINANCE_DEMO_EXCHANGES:
            # CCXT's Exchange.__init__ flips isSandboxModeEnabled when config["sandbox"] is True,
            # which causes enable_demo_trading(True) to raise NotSupported on Binance.
            init_config["sandbox"] = False
        self.api = exchange_class(init_config)
        # Remove CCXT's own partner IDs and builder fees; attach only LumiBot's configured ones.
        from lumibot.tools.ccxt_partner_ids import apply_partner_config

        apply_partner_config(self.api)
        configure_ccxt_sandbox_mode(self.api, is_sandbox)
        # Recommended two or less api calls per second.
        self.api.enableRateLimit = True

    def _ensure_markets_loaded(self):
        if self._markets_loaded:
            return
        with self._markets_lock:
            if self._markets_loaded:
                return
            try:
                self.api.load_markets()
                from lumibot.tools.ccxt_phemex import normalize_markets
                normalize_markets(self.api)
                if isinstance(getattr(self.api, "markets", None), dict):
                    for market in self.api.markets.values():
                        if isinstance(market, dict) and isinstance(market.get("info"), dict) and market["info"]:
                            market["info"] = {
                                k: v for k, v in market["info"].items() if k in _CCXT_MARKET_INFO_KEEP_KEYS
                            }
                self._markets_loaded = True
            except Exception as exc:
                logger.warning(
                    "[CCXT] load_markets() failed for exchange_id=%s sandbox=%s: %s",
                    self.config.get("exchange_id"),
                    self.config.get("sandbox", True),
                    exc,
                )
                raise

    def get_market(self, asset, quote=None):
        """Resolve a spot or contract instrument without losing settlement."""
        from lumibot.tools.symbol_normalization import resolve_ccxt_instrument_market

        self._ensure_markets_loaded()
        if getattr(asset, "asset_type", None) == "option":
            return self._get_option_market(asset, quote)
        from lumibot.tools.ccxt_phemex import normalize_market
        return normalize_market(self.api, resolve_ccxt_instrument_market(self.api.markets, asset, quote,
                                              exchange_id=self.config.get("exchange_id")))

    def _get_option_market(self, asset, quote=None):
        """Find the CCXT option market for a LumiBot option asset (base, expiry, strike, right)."""
        from decimal import Decimal

        right = str(getattr(asset, "right", "") or "").lower()
        expiration = getattr(asset, "expiration", None)
        strike = getattr(asset, "strike", None)
        if right not in ("call", "put") or expiration is None or strike is None:
            raise ValueError("A CCXT option needs expiration, strike and right (call or put)")
        quote_symbol = getattr(quote, "symbol", quote)
        candidates = []
        for market in self.api.markets.values():
            if not market.get("option") or market.get("base") != asset.symbol:
                continue
            if str(market.get("optionType") or "").lower() != right:
                continue
            if market.get("strike") is None or Decimal(str(market["strike"])) != Decimal(str(strike)):
                continue
            expiry = market.get("expiry")
            if expiry is None or datetime.datetime.fromtimestamp(
                    expiry / 1000, tz=datetime.timezone.utc).date() != expiration:
                continue
            candidates.append(market)
        if quote_symbol and len(candidates) > 1:
            narrowed = [m for m in candidates if quote_symbol in (m.get("quote"), m.get("settle"))]
            candidates = narrowed or candidates
        if len(candidates) == 1:
            return candidates[0]
        if not candidates:
            raise ValueError(f"No CCXT option market for {asset.symbol} {expiration} {strike} {right}")
        raise ValueError(f"Multiple CCXT option markets for {asset.symbol} {expiration} {strike} {right}; "
                         "pass the quote or settlement currency")

    def _pull_source_symbol_bars(
        self, asset, length, timestep=MIN_TIMESTEP, timeshift=None, quote=None, exchange=None, include_after_hours=True
    ):
        if exchange is not None:
            logger.warning(
                f"the exchange parameter is not implemented for CcxtData, but {exchange} was passed as the exchange"
            )

        """pull broker bars for a given asset"""
        response = self._pull_source_bars([asset], length, timestep=timestep, timeshift=timeshift, quote=quote)
        return response[asset]

    def _native_ccxt_timeframe(self, timestep):
        """The exchange's own candle interval for ``timestep`` ("1h" for "hour"), or None.

        Only intervals the exchange lists in ``api.timeframes`` count. Reading them
        directly avoids paging 60 one-minute candles for every hourly bar.
        """
        from lumibot.tools.helpers import parse_canonical_timestep

        parsed = parse_canonical_timestep(timestep) if timestep else None
        if parsed is None:
            return None
        multiplier, unit = parsed
        suffix = {"minute": "m", "hour": "h", "day": "d", "week": "w"}.get(unit)
        if suffix is None:
            return None
        frame = f"{int(multiplier)}{suffix}"
        timeframes = getattr(getattr(self, "api", None), "timeframes", None) or {}
        return frame if frame in timeframes else None

    def supports_native_timestep(self, timestep) -> bool:
        """Whether the exchange serves ``timestep`` candles directly (see _native_ccxt_timeframe)."""
        return self._native_ccxt_timeframe(timestep) is not None

    def _pull_source_bars(
        self, assets, length, timestep=MIN_TIMESTEP, timeshift=None, quote=None, include_after_hours=True
    ):
        """pull broker bars for a list assets"""
        parsed_timestep = self._native_ccxt_timeframe(timestep) or self._parse_source_timestep(
            timestep, reverse=True
        )
        kwargs = dict(limit=length)
        if timeshift:
            kwargs["end"] = datetime.datetime.now(datetime.timezone.utc) - timeshift

        result = {}
        for asset in assets:
            if isinstance(asset, tuple):
                symbol = self.get_market(asset[0], asset[1])["symbol"]
            else:
                symbol = self.get_market(asset, quote)["symbol"]
            data = self.get_barset_from_api(self.api, symbol, parsed_timestep, **kwargs)
            result[asset] = data

        return result

    def get_chains(self, asset: Asset, quote: Asset = None, exchange: str = None):
        raise NotImplementedError(
            "Lumibot CcxtData does not support historical options data. If you need this "
            "feature, please use a different data source."
        )

    def get_historical_prices(
        self, asset, length, timestep="", timeshift=None, quote=None, exchange=None, include_after_hours=True, return_polars: bool = False
    ):
        """Get bars for a given asset"""
        if isinstance(asset, str):
            asset = Asset(symbol=asset)

        if not timestep:
            timestep = self.get_timestep()

        response = self._pull_source_symbol_bars(
            asset,
            length,
            timestep=timestep,
            timeshift=timeshift,
            quote=quote,
            exchange=exchange,
            include_after_hours=include_after_hours,
        )
        if isinstance(response, float):
            return response
        elif response is None:
            return None

        bars = self._parse_source_symbol_bars(response, asset, quote=quote, length=length)
        return bars

    def get_barset_from_api(self, api, symbol, freq, limit=None, end=None):
        """
        gets historical bar data for the given stock symbol
        and time params.

        outputs a dataframe open, high, low, close columns and
        a UTC timezone aware index.

        Reads go through the shared bar cache (one series per exchange
        connection, symbol and bar size), so only uncached ranges are paged
        from the exchange.
        """
        from lumibot.tools import shared_bar_cache

        if not api.has.get("fetchOHLCV"):
            # Some CCXT exchanges publish no historical candles at all. Say so
            # plainly instead of failing later with a provider NotSupported.
            raise NotImplementedError(
                f"CCXT exchange '{getattr(api, 'id', 'unknown')}' does not provide historical "
                "candles (fetchOHLCV). Live prices, balances and orders still work; use another "
                "DATA_SOURCE for price history."
            )

        self._ensure_markets_loaded()
        market = self.api.markets.get(symbol, None)
        if market is None:
            logger.error(
                f"A request for market data for {symbol} was submitted. " f"The market for that pair does not exist"
            )
            return None

        if limit is None:
            limit = 300

        if end is None:
            end = datetime.datetime.now(datetime.timezone.utc)
        else:
            # Legacy naive endpoints denote UTC; aware endpoints retain their instant.
            end = pd.Timestamp(end)
            end = end.tz_localize("UTC") if end.tzinfo is None else end.tz_convert("UTC")
        end = pd.Timestamp(end).tz_convert("UTC")

        buffer = 10  # A few extra datapoints in the download then trim the df.
        timeframe_delta, _ = self.convert_timestep_str_to_timedelta(freq)
        timeframe_ms = int(timeframe_delta.total_seconds() * 1000)
        rate_limit = 10  # Requests per second in burst.
        # Exchanges disagree on how many candles one request may ask for: some
        # cap it, some accept only a fixed list (5, 10, 50, 100, 500, 1000) and
        # answer anything else with a generic "bad request". Try the size the
        # exchange advertises through CCXT first, then step through common
        # sizes until one is accepted, and keep using the size that worked.
        page_sizes = _candle_page_sizes(api, market)
        page_state = {"index": 0}

        def fetch(range_start, range_end):
            """Page CCXT candles covering [range_start, range_end]. Exchange errors raise."""
            curr_start = int(range_start.value // 1_000_000)
            endunix = int(range_end.value // 1_000_000)
            frames = []
            cnt = 0
            while curr_start <= endunix:
                cnt += 1
                from lumibot.tools.ccxt_phemex import fetch_ohlcv
                while True:
                    loop_limit = page_sizes[page_state["index"]]
                    try:
                        candles = fetch_ohlcv(self.api, symbol, freq, since=curr_start, limit=loop_limit, params={})
                        break
                    except ccxt.BadRequest:
                        # Only a rejected request is retried with a smaller
                        # page; auth, network and other errors still raise.
                        if page_state["index"] + 1 >= len(page_sizes):
                            raise
                        page_state["index"] += 1
                        logger.info(
                            f"{getattr(api, 'id', 'exchange')} rejected {loop_limit} candles per request "
                            f"for {symbol}; retrying with {page_sizes[page_state['index']]}."
                        )
                page_span_ms = loop_limit * timeframe_ms
                df = pd.DataFrame(candles, columns=["datetime", "open", "high", "low", "close", "volume"])
                df["datetime"] = pd.to_datetime(df["datetime"], unit="ms", utc=True)
                df = df.set_index("datetime")
                next_start = curr_start + page_span_ms
                last_curr_end = None
                if len(df) > 0:
                    frames.append(df)
                    last_curr_end = int(df.index[-1].value // 1_000_000)
                    next_start = max(last_curr_end + timeframe_ms, curr_start + timeframe_ms)
                if last_curr_end is not None and last_curr_end >= endunix:
                    break
                if next_start <= curr_start:
                    break
                curr_start = next_start
                if cnt % rate_limit == 0:
                    time.sleep(1)
                if cnt > 500:
                    break
            if not frames:
                return None
            out = pd.concat(frames).sort_index()
            out = out[~out.index.duplicated(keep="first")].copy()
            # Same rows a backtest keeps: a candle without a real price is not a bar.
            prices = ["open", "high", "low", "close"]
            out[prices] = out[prices].apply(pd.to_numeric, errors="coerce")
            out["volume"] = pd.to_numeric(out["volume"], errors="coerce").fillna(0)
            return out.dropna(subset=prices)

        exchange_id = (getattr(self, "config", None) or {}).get("exchange_id")
        sandbox = (getattr(self, "config", None) or {}).get("sandbox", True)
        unit = {"m": "minute", "h": "hour", "d": "day", "w": "week", "M": "month"}.get(str(freq)[-1:], "minute")
        timestep = shared_bar_cache.normalize_timestep(int(str(freq)[:-1] or 1), unit)
        # The live exchange's candles are public: charts, bots and backtests share one series.
        # A sandbox endpoint has its own prices, and a custom scope keeps its own series.
        public = bool(exchange_id) and not sandbox and not self.shared_bars_scope
        if public:
            series = shared_bar_cache.public_exchange_series(exchange_id, symbol, timestep)
        else:
            series = shared_bar_cache.BarSeries.make(
                "ccxt",
                symbol,
                timestep,
                # Candles are the exchange's public market data: one cache per exchange and
                # endpoint, shared by every connection (the API key is never part of the key).
                scope=self.shared_bars_scope
                or shared_bar_cache.shared_scope("ccxt", exchange_id, "sandbox" if sandbox else "live"),
                legacy_scopes=(
                    self.shared_bars_legacy_scope,
                    shared_bar_cache.credential_scope(
                        "ccxt", exchange_id, "sandbox" if sandbox else "live",
                        (getattr(self, "config", None) or {}).get("apiKey"),
                    ),
                ),
                # Crypto candles are traded prices; exchanges do not re-adjust them.
                adjusted=False,
                exchange=exchange_id,
                sandbox=bool(sandbox),
            )

        df_ret = None
        # No crypto candle predates the first Bitcoin block. Widening the lookback for a contract
        # with less history than asked walked the start before 1970, and Phemex rejects such a
        # request outright, so a daily chart of a recently listed perpetual never loaded.
        history_floor = pd.Timestamp("2009-01-03", tz="UTC")
        for lookback_multiplier in (1, 4, 16, 64):
            start = max(end - timeframe_delta * (limit + buffer) * lookback_multiplier, history_floor)
            # In the shared series an answer that starts late must not mark older bars as absent.
            df_ret = shared_bar_cache.read_bars(series, start, end, fetch, coverage_from_rows=public)
            if len(df_ret) >= limit or start <= history_floor:
                break

        if df_ret is None or df_ret.empty:
            raise ValueError(f"CCXT returned no {freq} bars for {symbol}; {limit} were requested")

        attrs = dict(df_ret.attrs)
        df_ret = df_ret[~df_ret.index.duplicated(keep="first")]
        df_ret = df_ret.loc[:end]
        df_ret = df_ret.iloc[-limit:]
        df_ret.index.name = "datetime"
        df_ret.attrs = attrs
        if len(df_ret) < limit:
            raise ValueError(
                f"CCXT returned only {len(df_ret)} of {limit} requested {freq} bars for {symbol}"
            )

        return df_ret

    def _parse_source_symbol_bars(self, response, asset, quote=None, length=None):
        from lumibot.entities import Bars

        # Parse the dataframe returned from CCXT.
        bars = Bars(response, self.SOURCE, asset, quote=quote, raw=response)
        return bars

    def get_last_price(self, asset, quote=None, exchange=None, **kwargs) -> Union[float, Decimal, None]:
        symbol = self.get_market(asset, quote)["symbol"]
        ticker = self._live_read(
            "watch_ticker",
            symbol,
            lambda: call_with_ccxt_rate_limit_retry(lambda: self.api.fetch_ticker(symbol)),
        )
        price = ticker["last"]

        return price

    def _live_read(self, method, symbol, rest, **kwargs):
        if self._stream is not None:
            import ccxt

            try:
                return self._stream.snapshot(method, symbol=symbol, **kwargs)
            except (TimeoutError, ccxt.NetworkError, ccxt.NotSupported):
                logger.debug("CCXT %s unavailable for %s; reading REST", method, symbol)
        return rest()

    def get_order_book(self, asset, quote=None, limit=None):
        symbol = self.get_market(asset, quote)["symbol"]
        kwargs = {"limit": limit} if limit is not None else {}
        return self._live_read("watch_order_book", symbol, lambda: self.api.fetch_order_book(symbol, **kwargs), **kwargs)

    def get_trades(self, asset, quote=None, since=None, limit=None):
        symbol = self.get_market(asset, quote)["symbol"]
        kwargs = {key: value for key, value in (("since", since), ("limit", limit)) if value is not None}
        return self._live_read("watch_trades", symbol, lambda: self.api.fetch_trades(symbol, **kwargs), **kwargs)

    def get_live_candles(self, asset, quote=None, timeframe="1m", limit=None):
        symbol = self.get_market(asset, quote)["symbol"]
        kwargs = {"timeframe": timeframe}
        if limit is not None:
            kwargs["limit"] = limit
        return self._live_read("watch_ohlcv", symbol, lambda: self.api.fetch_ohlcv(symbol, **kwargs), **kwargs)

    def get_quote(self, asset, quote=None, exchange=None):
        from lumibot.entities import Quote

        symbol = self.get_market(asset, quote)["symbol"]
        ticker = self._live_read(
            "watch_ticker",
            symbol,
            lambda: call_with_ccxt_rate_limit_retry(lambda: self.api.fetch_ticker(symbol)),
        )
        book = self.get_order_book(asset, quote)
        bids, asks = book.get("bids") or [], book.get("asks") or []
        timestamp = ticker.get("timestamp")
        source_time = datetime.datetime.fromtimestamp(timestamp / 1000, datetime.timezone.utc) if timestamp is not None else None
        book_timestamp = book.get("timestamp")
        book_time = datetime.datetime.fromtimestamp(book_timestamp / 1000, datetime.timezone.utc) if book_timestamp is not None else None
        return Quote(asset, price=ticker.get("last"), bid=bids[0][0] if bids else ticker.get("bid"),
                     ask=asks[0][0] if asks else ticker.get("ask"),
                     bid_size=bids[0][1] if bids else None, ask_size=asks[0][1] if asks else None,
                     volume=ticker.get("baseVolume"), timestamp=source_time, quote_time=source_time,
                     bid_time=book_time, ask_time=book_time, raw_data={"ticker": ticker, "order_book": book})


_COMMON_CANDLE_PAGE_SIZES = (300, 1000, 500, 200, 100, 50, 10)


def _candle_page_sizes(api, market):
    """Candle counts to try per request, most likely to be accepted first.

    CCXT publishes a per-market-type maximum in ``api.features`` for many
    exchanges. When present it caps every candidate; otherwise the common sizes
    are tried in order until the exchange accepts one.
    """
    advertised = None
    try:
        features = getattr(api, "features", None) or {}
        market_type = (market or {}).get("type") or "spot"
        node = features.get(market_type) or {}
        if "fetchOHLCV" not in node:
            sub_type = "linear" if (market or {}).get("linear", True) else "inverse"
            node = node.get((market or {}).get("subType") or sub_type) or {}
        advertised = (node.get("fetchOHLCV") or {}).get("limit")
        advertised = int(advertised) if advertised else None
    except (TypeError, ValueError, AttributeError):
        advertised = None
    sizes = []
    for size in ((min(300, advertised),) if advertised else ()) + _COMMON_CANDLE_PAGE_SIZES:
        if advertised and size > advertised:
            continue
        if size not in sizes:
            sizes.append(size)
    return sizes
