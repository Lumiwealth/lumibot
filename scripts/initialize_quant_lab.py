"""Create the Phase 1 package skeleton without modifying framework modules."""

from pathlib import Path

PACKAGES = """
config strategies strategies/directional strategies/volatility strategies/multi_leg
strategies/statistical_arbitrage models models/pricing models/volatility
models/forecasting models/regime_detection research research/patents
research/academic_papers research/experiments data data/providers data/processing
data/storage execution risk portfolio backtests agents monitoring utils tests
""".split()

if __name__ == "__main__":
    for name in ["", *PACKAGES]:
        package = Path("quant_lab") / name
        package.mkdir(parents=True, exist_ok=True)
        (package / "__init__.py").touch(exist_ok=True)
