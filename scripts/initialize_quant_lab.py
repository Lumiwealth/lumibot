"""Create the Phase 1 package skeleton without modifying framework modules."""

from pathlib import Path

PACKAGES = """
config strategies strategies/directional strategies/volatility strategies/multi_leg
strategies/statistical_arbitrage models models/pricing models/volatility
models/forecasting models/regime_detection research research/patents
research/academic_papers research/experiments research/options_education
research/statistical_arbitrage research/volatility_forecasting
research/options_pricing research/portfolio_optimization research/regime_detection
research/macro_cross_asset data data/providers data/processing
data/storage execution risk portfolio backtests agents monitoring utils tests
""".split()

if __name__ == "__main__":
    for name in ["", *PACKAGES]:
        package = Path("quant_lab") / name
        package.mkdir(parents=True, exist_ok=True)
        (package / "__init__.py").touch(exist_ok=True)
