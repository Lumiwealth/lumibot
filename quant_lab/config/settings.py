"""Explicit configuration loading; importing this module has no side effects."""

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import dotenv_values


class ConfigurationError(ValueError):
    """Invalid or unsafe application configuration."""


def _boolean(values: Mapping[str, str], name: str, default: str) -> bool:
    value = values.get(name, default).strip().lower()
    if value not in {"true", "false"}:
        raise ConfigurationError(f"{name} must be true or false")
    return value == "true"


@dataclass(frozen=True)
class Settings:
    trading_mode: str = "paper"
    enable_live_trading: bool = False
    alpaca_is_paper: bool = True
    alpaca_api_key: str = field(default="", repr=False)
    alpaca_api_secret: str = field(default="", repr=False)
    databento_api_key: str = field(default="", repr=False)
    log_level: str = "INFO"

    def __post_init__(self) -> None:
        self.assert_paper_only()
        if self.log_level not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ConfigurationError("LOG_LEVEL is invalid")

    def assert_paper_only(self) -> None:
        if (
            self.trading_mode != "paper"
            or self.enable_live_trading is not False
            or self.alpaca_is_paper is not True
        ):
            raise ConfigurationError("Only paper trading is permitted")

    def require_alpaca(self) -> None:
        self.assert_paper_only()
        if not self.alpaca_api_key.strip() or not self.alpaca_api_secret.strip():
            raise ConfigurationError("ALPACA_API_KEY and ALPACA_API_SECRET are required")

    def require_databento(self) -> None:
        if not self.databento_api_key.strip():
            raise ConfigurationError("DATABENTO_API_KEY is required")

    @classmethod
    def load(
        cls, env_file: Path | None = None, environ: Mapping[str, str] | None = None
    ) -> "Settings":
        # No implicit upward .env search and no environment mutation/interpolation.
        if env_file is not None and not env_file.is_file():
            raise ConfigurationError("The explicitly selected environment file is missing")
        values = dict(dotenv_values(env_file, interpolate=False)) if env_file else {}
        values.update(os.environ if environ is None else environ)
        clean = {key: value for key, value in values.items() if value is not None}
        return cls(
            trading_mode=clean.get("TRADING_MODE", "paper").strip().lower(),
            enable_live_trading=_boolean(clean, "ENABLE_LIVE_TRADING", "false"),
            alpaca_is_paper=_boolean(clean, "ALPACA_IS_PAPER", "true"),
            alpaca_api_key=clean.get("ALPACA_API_KEY", ""),
            alpaca_api_secret=clean.get("ALPACA_API_SECRET", ""),
            databento_api_key=clean.get("DATABENTO_API_KEY", ""),
            log_level=clean.get("LOG_LEVEL", "INFO").strip().upper(),
        )
