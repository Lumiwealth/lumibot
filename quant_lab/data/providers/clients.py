"""Lazy SDK construction only. Import and factory construction do not fetch market data."""

from quant_lab.config.settings import Settings


def alpaca_market_data_clients(settings: Settings, *, raw_data: bool = False):
    settings.require_alpaca()
    from alpaca.data.historical import OptionHistoricalDataClient, StockHistoricalDataClient

    return (
        StockHistoricalDataClient(
            settings.alpaca_api_key, settings.alpaca_api_secret, raw_data=raw_data
        ),
        OptionHistoricalDataClient(
            settings.alpaca_api_key, settings.alpaca_api_secret, raw_data=raw_data
        ),
    )


def databento_metadata_client(settings: Settings):
    settings.require_databento()
    import databento as db

    return db.Historical(key=settings.databento_api_key)
