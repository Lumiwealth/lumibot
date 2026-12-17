"""Reproducible multi-asset backtesting performance benchmark suite.

Measures wall-clock latency across 6 representative workloads (all deterministic, zero network):
  1. cold_import_ms        : Python cold import of Strategy + Trader + Asset + Order + PandasDataBacktesting
  2. daily_stocks_5y_ind   : 5 years, 4 ETFs, 1D, self.indicators (SMA200/EMA20/RSI14/MACD/ATR14)
  3. intraday_stocks_1m    : 12 trading days, 4 tickers, 1M, 650-bar sliding window, high trade count
  4. futures_5m_stops      : 30 trading days, 2 futures (ES/NQ), 5M, resting stop/limit brackets
  5. crypto_24_7_5m        : 30 calendar days, 2 crypto pairs (BTC/ETH), 24/7 5M, EMA crossover
  6. options_daily_spread  : 60 trading days, SPY + 12 option contracts, 1D, get_quote() + SMART_LIMIT + mark-to-market

Usage:
    LUMIBOT_DISABLE_DOTENV=1 PYTHONPATH=. python benchmarks/backtest_asset_class_benchmark.py [--profile NAME]
"""
from __future__ import annotations

import argparse
import cProfile
import json
import os
import pstats
import subprocess
import sys
import tempfile
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd


def bench_cold_import() -> float:
    code = (
        "import time; t0=time.perf_counter(); "
        "from lumibot.strategies.strategy import Strategy; "
        "from lumibot.traders import Trader; "
        "from lumibot.entities import Asset, Order, TradingFee; "
        "from lumibot.backtesting import PandasDataBacktesting; "
        "print(f'{(time.perf_counter()-t0)*1000:.1f}')"
    )
    env = os.environ.copy()
    env["LUMIBOT_DISABLE_DOTENV"] = "1"
    out = subprocess.check_output([sys.executable, "-c", code], env=env, text=True).strip().splitlines()[-1]
    return float(out)


def _run_with_optional_profile(name: str, fn, profile_target: str | None) -> tuple[float, dict]:
    if profile_target == name:
        pr = cProfile.Profile()
        t0 = time.perf_counter()
        pr.enable()
        meta = fn()
        pr.disable()
        dt = time.perf_counter() - t0
        print(f"\n=== cProfile CUMTIME: {name} ({dt:.2f}s) ===")
        pstats.Stats(pr).sort_stats("cumtime").print_stats(25)
        print(f"=== cProfile TOTTIME: {name} ===")
        pstats.Stats(pr).sort_stats("tottime").print_stats(20)
        return dt, meta
    t0 = time.perf_counter()
    meta = fn()
    return time.perf_counter() - t0, meta


def bench_daily_stocks_5y_indicators() -> dict:
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Asset, Data
    from lumibot.strategies import Strategy

    rng = np.random.default_rng(101)
    dates = pd.bdate_range("2020-01-02", "2024-12-31", freq="B", tz="America/New_York")
    n = len(dates)
    pandas_data = {}
    syms = ["SPY", "QQQ", "TLT", "GLD"]
    for sym in syms:
        close = 100.0 * np.exp(np.cumsum(rng.normal(0.0003, 0.012, n)))
        df = pd.DataFrame(
            {
                "open": close * (1 + rng.uniform(-0.004, 0.004, n)),
                "high": close * (1 + rng.uniform(0.001, 0.012, n)),
                "low": close * (1 - rng.uniform(0.001, 0.012, n)),
                "close": close,
                "volume": rng.integers(1_000_000, 10_000_000, n),
            },
            index=dates,
        )
        asset = Asset(sym, asset_type=Asset.AssetType.STOCK)
        pandas_data[asset] = Data(asset, df, timestep="day")

    trades = [0]

    class DailyIndicatorStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1D"
            self.syms = syms

        def on_trading_iteration(self):
            for sym in self.syms:
                asset = Asset(sym, asset_type=Asset.AssetType.STOCK)
                sma200 = self.indicators.sma(asset, length=200)
                ema20 = self.indicators.ema(asset, length=20)
                rsi14 = self.indicators.rsi(asset, length=14)
                atr14 = self.indicators.atr(asset, length=14)
                if sma200 is None or ema20 is None or rsi14 is None or atr14 is None:
                    continue
                pos = self.get_position(asset)
                if ema20 > sma200 and rsi14 < 65 and (pos is None or pos.quantity == 0):
                    self.submit_order(self.create_order(asset, 50, "buy"))
                elif ema20 < sma200 and pos is not None and pos.quantity > 0:
                    self.submit_order(self.create_order(asset, pos.quantity, "sell"))

        def on_filled_order(self, pos, order, price, qty, mult):
            trades[0] += 1

    with tempfile.TemporaryDirectory() as tmp:
        DailyIndicatorStrat.run_backtest(
            PandasDataBacktesting,
            datetime(2020, 1, 2),
            datetime(2024, 12, 31),
            pandas_data=pandas_data,
            benchmark_asset=None,
            show_plot=False,
            show_tearsheet=False,
            show_indicators=False,
            save_tearsheet=False,
            save_logfile=False,
            quiet_logs=True,
            logfile=os.path.join(tmp, "log.txt"),
        )
    return {"bars": n * len(syms), "fills": trades[0]}


def bench_intraday_stocks_1m() -> dict:
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Asset, Data
    from lumibot.strategies import Strategy

    rng = np.random.default_rng(42)
    dates = pd.bdate_range("2025-01-02", periods=12, freq="B")
    idx = []
    for d in dates:
        idx.extend(pd.date_range(f"{d.date()} 09:30", f"{d.date()} 15:59", freq="1min", tz="America/New_York"))
    idx = pd.DatetimeIndex(idx)
    n = len(idx)

    pandas_data = {}
    syms = ["TQQQ", "SQQQ", "SOXL", "SOXS"]
    for sym in syms:
        close = 50.0 * np.exp(np.cumsum(rng.normal(0, 0.001, n)))
        df = pd.DataFrame(
            {
                "open": close * (1 + rng.uniform(-0.0005, 0.0005, n)),
                "high": close * (1 + rng.uniform(0.0, 0.001, n)),
                "low": close * (1 - rng.uniform(0.0, 0.001, n)),
                "close": close,
                "volume": rng.integers(1000, 100000, n),
            },
            index=idx,
        )
        asset = Asset(sym, asset_type=Asset.AssetType.STOCK)
        pandas_data[asset] = Data(asset, df, timestep="minute")

    trades = [0]

    class HighFreqCsvStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1M"
            self.syms = syms

        def on_trading_iteration(self):
            for sym in self.syms:
                bars = self.get_historical_prices(sym, 650, "minute")
                if bars is None or len(bars.df) < 610:
                    continue
                closes = bars.df["close"].to_numpy()
                ema = closes[-20:].mean()
                px = closes[-1]
                pos = self.get_position(sym)
                if px > ema and (pos is None or pos.quantity == 0):
                    self.submit_order(self.create_order(sym, 10, "buy"))
                elif px < ema and pos is not None and pos.quantity > 0:
                    self.submit_order(self.create_order(sym, pos.quantity, "sell"))

        def on_filled_order(self, pos, order, price, qty, mult):
            trades[0] += 1

    with tempfile.TemporaryDirectory() as tmp:
        HighFreqCsvStrat.run_backtest(
            PandasDataBacktesting,
            datetime(2025, 1, 2),
            datetime(2025, 1, 17),
            pandas_data=pandas_data,
            benchmark_asset=None,
            show_plot=False,
            show_tearsheet=False,
            show_indicators=False,
            save_tearsheet=False,
            save_logfile=False,
            quiet_logs=True,
            logfile=os.path.join(tmp, "log.txt"),
        )
    return {"bars": n * len(syms), "fills": trades[0]}


def bench_futures_5m_stops() -> dict:
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Asset, Data, Order
    from lumibot.strategies import Strategy

    rng = np.random.default_rng(77)
    dates = pd.bdate_range("2025-02-03", periods=30, freq="B")
    idx = []
    for d in dates:
        idx.extend(pd.date_range(f"{d.date()} 09:30", f"{d.date()} 15:55", freq="5min", tz="America/New_York"))
    idx = pd.DatetimeIndex(idx)
    n = len(idx)

    pandas_data = {}
    assets = [
        Asset("ES", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 6, 20), multiplier=50),
        Asset("NQ", asset_type=Asset.AssetType.FUTURE, expiration=date(2025, 6, 20), multiplier=20),
    ]
    for i, asset in enumerate(assets):
        base = 5800.0 if i == 0 else 20500.0
        close = base * np.exp(np.cumsum(rng.normal(0, 0.0012, n)))
        df = pd.DataFrame(
            {
                "open": close * (1 + rng.uniform(-0.0004, 0.0004, n)),
                "high": close * (1 + rng.uniform(0.0002, 0.0015, n)),
                "low": close * (1 - rng.uniform(0.0002, 0.0015, n)),
                "close": close,
                "volume": rng.integers(500, 20000, n),
            },
            index=idx,
        )
        pandas_data[asset] = Data(asset, df, timestep="minute")

    trades = [0]

    class FuturesStrat(Strategy):
        def initialize(self):
            self.sleeptime = "5M"
            self.assets = assets

        def on_trading_iteration(self):
            for asset in self.assets:
                bars = self.get_historical_prices(asset, 50, "minute")
                if bars is None or len(bars.df) < 30:
                    continue
                c = bars.df["close"].to_numpy()
                fast, slow = c[-5:].mean(), c[-20:].mean()
                pos = self.get_position(asset)
                if fast > slow and (pos is None or pos.quantity == 0):
                    self.cancel_open_orders()
                    px = float(c[-1])
                    self.submit_order(self.create_order(asset, 1, Order.OrderSide.BUY))
                    self.submit_order(
                        self.create_order(asset, 1, Order.OrderSide.SELL, order_type=Order.OrderType.STOP, stop_price=round(px * 0.995, 2))
                    )
                elif fast < slow and pos is not None and pos.quantity > 0:
                    self.cancel_open_orders()
                    self.submit_order(self.create_order(asset, pos.quantity, Order.OrderSide.SELL))

        def on_filled_order(self, pos, order, price, qty, mult):
            trades[0] += 1

    with tempfile.TemporaryDirectory() as tmp:
        FuturesStrat.run_backtest(
            PandasDataBacktesting,
            datetime(2025, 2, 3),
            datetime(2025, 3, 17),
            pandas_data=pandas_data,
            benchmark_asset=None,
            show_plot=False,
            show_tearsheet=False,
            show_indicators=False,
            save_tearsheet=False,
            save_logfile=False,
            quiet_logs=True,
            logfile=os.path.join(tmp, "log.txt"),
        )
    return {"bars": n * len(assets), "fills": trades[0]}


def bench_crypto_24_7_5m() -> dict:
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Asset, Data
    from lumibot.strategies import Strategy

    rng = np.random.default_rng(303)
    idx = pd.date_range("2025-03-01 00:00", "2025-03-21 00:00", freq="5min", tz="UTC")
    n = len(idx)
    quote = Asset("USDT", asset_type=Asset.AssetType.CRYPTO)
    assets = [
        Asset("BTC", asset_type=Asset.AssetType.CRYPTO),
        Asset("ETH", asset_type=Asset.AssetType.CRYPTO),
    ]
    pandas_data = {}
    for i, asset in enumerate(assets):
        base = 85000.0 if i == 0 else 3200.0
        close = base * np.exp(np.cumsum(rng.normal(0, 0.0015, n)))
        df = pd.DataFrame(
            {
                "open": close * (1 + rng.uniform(-0.0005, 0.0005, n)),
                "high": close * (1 + rng.uniform(0.0001, 0.0018, n)),
                "low": close * (1 - rng.uniform(0.0001, 0.0018, n)),
                "close": close,
                "volume": rng.uniform(10.0, 500.0, n),
            },
            index=idx,
        )
        pandas_data[(asset, quote)] = Data(asset, df, quote=quote, timestep="minute")

    trades = [0]

    class Crypto247Strat(Strategy):
        def initialize(self):
            self.set_market("24/7")
            self.sleeptime = "5M"
            self.assets = assets

        def on_trading_iteration(self):
            for asset in self.assets:
                bars = self.get_historical_prices(asset, 60, "minute", quote=self.quote_asset)
                if bars is None or len(bars.df) < 40:
                    continue
                c = bars.df["close"].to_numpy()
                pos = self.get_position(asset)
                if c[-8:].mean() > c[-32:].mean() and (pos is None or pos.quantity == 0):
                    qty = round(10000.0 / float(c[-1]), 4)
                    self.submit_order(self.create_order(asset, qty, "buy", quote=self.quote_asset))
                elif c[-8:].mean() < c[-32:].mean() and pos is not None and pos.quantity > 0:
                    self.submit_order(self.create_order(asset, pos.quantity, "sell", quote=self.quote_asset))

        def on_filled_order(self, pos, order, price, qty, mult):
            trades[0] += 1

    with tempfile.TemporaryDirectory() as tmp:
        Crypto247Strat.run_backtest(
            PandasDataBacktesting,
            datetime(2025, 3, 1),
            datetime(2025, 3, 21),
            pandas_data=pandas_data,
            quote_asset=quote,
            benchmark_asset=None,
            show_plot=False,
            show_tearsheet=False,
            show_indicators=False,
            save_tearsheet=False,
            save_logfile=False,
            quiet_logs=True,
            logfile=os.path.join(tmp, "log.txt"),
        )
    return {"bars": n * len(assets), "fills": trades[0]}


def bench_options_daily_spread() -> dict:
    from lumibot.backtesting import PandasDataBacktesting
    from lumibot.entities import Asset, Data, Order, SmartLimitConfig, SmartLimitPreset
    from lumibot.strategies import Strategy

    rng = np.random.default_rng(505)
    dates = pd.bdate_range("2025-01-02", periods=60, freq="B", tz="America/New_York")
    n = len(dates)
    spot = 580.0 * np.exp(np.cumsum(rng.normal(0.0005, 0.009, n)))
    spy = Asset("SPY", asset_type=Asset.AssetType.STOCK)
    pandas_data = {
        spy: Data(
            spy,
            pd.DataFrame(
                {
                    "open": spot * 0.999,
                    "high": spot * 1.006,
                    "low": spot * 0.994,
                    "close": spot,
                    "volume": np.full(n, 50_000_000),
                },
                index=dates,
            ),
            timestep="day",
        )
    }

    exp = date(2025, 4, 17)
    opt_assets = []
    for strike in [570.0, 580.0, 590.0, 600.0]:
        for right in ("call", "put"):
            opt = Asset("SPY", asset_type=Asset.AssetType.OPTION, expiration=exp, strike=strike, right=right)
            opt_assets.append(opt)
            intrinsic = np.maximum(0.0, spot - strike) if right == "call" else np.maximum(0.0, strike - spot)
            t_rem = np.linspace(0.28, 0.04, n)
            px = np.maximum(0.15, intrinsic + 12.0 * np.sqrt(t_rem))
            pandas_data[opt] = Data(
                opt,
                pd.DataFrame(
                    {
                        "open": px,
                        "high": px * 1.05,
                        "low": np.maximum(0.05, px * 0.95),
                        "close": px * 1.01,
                        "volume": np.full(n, 2000),
                    },
                    index=dates,
                ),
                timestep="day",
            )

    trades = [0]

    class OptionsSpreadStrat(Strategy):
        def initialize(self):
            self.sleeptime = "1D"
            self.step = 0

        def on_trading_iteration(self):
            self.step += 1
            long_c, short_c = opt_assets[2], opt_assets[4]  # 580C / 590C
            q1 = self.get_quote(long_c)
            q2 = self.get_quote(short_c)
            if self.step % 10 == 1 and q1 is not None and q2 is not None:
                o1 = self.create_order(
                    long_c, 2, Order.OrderSide.BUY_TO_OPEN,
                    order_type=Order.OrderType.SMART_LIMIT,
                    smart_limit=SmartLimitConfig(preset=SmartLimitPreset.FAST),
                )
                o2 = self.create_order(
                    short_c, 2, Order.OrderSide.SELL_TO_OPEN,
                    order_type=Order.OrderType.SMART_LIMIT,
                    smart_limit=SmartLimitConfig(preset=SmartLimitPreset.FAST),
                )
                self.submit_order([o1, o2])
            elif self.step % 10 == 6:
                for leg in (long_c, short_c):
                    pos = self.get_position(leg)
                    if pos is not None and pos.quantity != 0:
                        side = Order.OrderSide.SELL_TO_CLOSE if pos.quantity > 0 else Order.OrderSide.BUY_TO_CLOSE
                        self.submit_order(self.create_order(leg, abs(pos.quantity), side))

        def on_filled_order(self, pos, order, price, qty, mult):
            trades[0] += 1

    with tempfile.TemporaryDirectory() as tmp:
        OptionsSpreadStrat.run_backtest(
            PandasDataBacktesting,
            datetime(2025, 1, 2),
            datetime(2025, 3, 28),
            pandas_data=pandas_data,
            benchmark_asset=None,
            show_plot=False,
            show_tearsheet=False,
            show_indicators=False,
            save_tearsheet=False,
            save_logfile=False,
            quiet_logs=True,
            logfile=os.path.join(tmp, "log.txt"),
        )
    return {"bars": n * (1 + len(opt_assets)), "fills": trades[0]}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", default=None, help="Workload name to cProfile")
    parser.add_argument("--only", default=None, help="Comma-separated workload names")
    args = parser.parse_args()

    workloads = [
        ("daily_stocks_5y_ind", bench_daily_stocks_5y_indicators),
        ("intraday_stocks_1m", bench_intraday_stocks_1m),
        ("futures_5m_stops", bench_futures_5m_stops),
        ("crypto_24_7_5m", bench_crypto_24_7_5m),
        ("options_daily_spread", bench_options_daily_spread),
    ]
    only = set(args.only.split(",")) if args.only else None

    results = {}
    if only is None or "cold_import_ms" in only:
        results["cold_import_ms"] = bench_cold_import()

    for name, fn in workloads:
        if only is not None and name not in only:
            continue
        dt, meta = _run_with_optional_profile(name, fn, args.profile)
        results[name] = {"seconds": round(dt, 3), **meta}

    print("BENCHMARK_JSON=" + json.dumps(results, sort_keys=True))


if __name__ == "__main__":
    main()
