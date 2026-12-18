"""Lazy SDK construction only. Data fetching and paid subscriptions are not enabled."""

from quant_lab.config.settings import Settings


def alpaca_market_data_clients(settings: Settings):
    settings.require_alpaca()
    from alpaca.data.historical import OptionHistoricalDataClient, StockHistoricalDataClient

    return (
        StockHistoricalDataClient(settings.alpaca_api_key, settings.alpaca_api_secret),
        OptionHistoricalDataClient(settings.alpaca_api_key, settings.alpaca_api_secret),
    )


def databento_metadata_client(settings: Settings):
    settings.require_databento()
    import databento as db

    return db.Historical(key=settings.databento_api_key)
