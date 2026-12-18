"""Read-only paper account access. No order submission API is exposed."""

from quant_lab.config.settings import Settings


def paper_account_client(settings: Settings):
    settings.require_alpaca()
    from alpaca.trading.client import TradingClient

    # The endpoint cannot be overridden by configuration or caller kwargs.
    return TradingClient(settings.alpaca_api_key, settings.alpaca_api_secret, paper=True)


class ExecutionDisabledError(RuntimeError):
    pass


class PaperExecution:
    """Future risk-gated native package execution boundary; disabled in Phase 1."""

    def __init__(self, settings: Settings):
        settings.assert_paper_only()

    def submit(self, order: object) -> None:
        raise ExecutionDisabledError("Order submission is disabled during Phase 1")
