"""Read-only Basic-plan scanner. --demo is offline and explicitly synthetic."""

import argparse
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from quant_lab.config.settings import Settings
from quant_lab.data.examples import example_chain
from quant_lab.data.providers.alpaca import AlpacaProvider
from quant_lab.data.scanner import ScanFilters, scan
from quant_lab.data.storage.local import MarketStore

EXPORT_SCHEMA = pa.schema(
    [
        ("symbol", pa.string()),
        ("underlying", pa.string()),
        ("expiration", pa.string()),
        ("strike", pa.float64()),
        ("right", pa.string()),
        ("bid", pa.float64()),
        ("ask", pa.float64()),
        ("bid_size", pa.float64()),
        ("ask_size", pa.float64()),
        ("source", pa.string()),
        ("feed", pa.string()),
        ("nature", pa.string()),
        ("timestamp", pa.string()),
        ("received_at", pa.string()),
        ("delta", pa.float64()),
        ("iv", pa.float64()),
        ("open_interest", pa.int64()),
        ("open_interest_date", pa.string()),
        ("volume", pa.int64()),
        ("analytics_time", pa.string()),
        ("normalized_record", pa.string()),
    ]
)


def export_results(results, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.suffix == ".parquet":
        rows = []
        for result in results:
            for row in result.chain.observations:
                quote = row.quote
                rows.append(
                    dict(
                        symbol=row.contract.symbol,
                        underlying=row.contract.underlying,
                        expiration=row.contract.expiration.isoformat(),
                        strike=row.contract.strike,
                        right=row.contract.right,
                        bid=quote.bid,
                        ask=quote.ask,
                        bid_size=quote.bid_size,
                        ask_size=quote.ask_size,
                        source=quote.provenance.source,
                        feed=quote.provenance.feed,
                        nature=json.dumps(quote.provenance.nature),
                        timestamp=quote.provenance.event_time.isoformat(),
                        received_at=quote.provenance.received_at.isoformat(),
                        delta=row.greeks.delta if row.greeks else None,
                        iv=row.implied_volatility,
                        open_interest=row.contract.metadata.open_interest,
                        open_interest_date=(
                            row.contract.metadata.open_interest_date.isoformat()
                            if row.contract.metadata.open_interest_date
                            else None
                        ),
                        volume=row.volume,
                        analytics_time=row.analytics_time.isoformat()
                        if row.analytics_time
                        else None,
                        normalized_record=row.model_dump_json(),
                    )
                )
        table = pa.Table.from_pylist(rows, schema=EXPORT_SCHEMA)
        pq.write_table(table, path)
    else:
        path.write_text(json.dumps([r.model_dump(mode="json") for r in results], indent=2) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--symbols", nargs="+", default=["SPY", "QQQ", "SLV", "GLD"])
    parser.add_argument("--demo", action="store_true")
    parser.add_argument("--env-file", type=Path)
    parser.add_argument("--expiration", type=date.fromisoformat)
    parser.add_argument("--right", choices=["call", "put"])
    parser.add_argument("--moneyness", choices=["itm", "atm", "otm"])
    for name in ("min-dte", "max-dte", "min-open-interest", "min-volume"):
        parser.add_argument(
            "--" + name,
            type=int,
            default=0 if name == "min-dte" else 60 if name == "max-dte" else None,
        )
    for name in (
        "min-strike",
        "max-strike",
        "min-delta",
        "max-delta",
        "min-iv",
        "max-iv",
        "max-spread",
        "max-spread-fraction",
        "max-quote-age",
    ):
        parser.add_argument(
            "--" + name, type=float, default=120 if name == "max-quote-age" else None
        )
    parser.add_argument("--output", type=Path)
    parser.add_argument("--db", type=Path)
    parser.add_argument("--retention-hours", type=float)
    args = parser.parse_args()
    if args.db and (args.retention_hours is None or not 0 < args.retention_hours <= 168):
        parser.error(
            "--db requires explicit --retention-hours in (0, 168]; verify your data license"
        )
    provider = None
    try:
        filters = ScanFilters(
            **{
                name: getattr(args, name)
                for name in ScanFilters.model_fields
                if hasattr(args, name)
            }
        )
        if not args.demo:
            provider = AlpacaProvider(Settings.load(args.env_file))
        results = []
        for symbol in args.symbols:
            symbol = symbol.upper().strip()
            now = datetime.now(UTC)
            today = now.astimezone(ZoneInfo("America/New_York")).date()
            start = args.expiration or today + timedelta(days=filters.min_dte)
            end = args.expiration or today + timedelta(days=filters.max_dte or 0)
            chain = (
                example_chain(symbol)
                if args.demo
                else provider.chain(symbol, start, end, max_quote_age=filters.max_quote_age)
            )
            as_of = chain.provenance.received_at if args.demo else datetime.now(UTC)
            result = scan(chain, filters, as_of)
            results.append(result)
            if args.db:
                with MarketStore(args.db) as store:
                    store.write([chain], retention=timedelta(hours=args.retention_hours), now=as_of)
        if args.output:
            export_results(results, args.output)
        else:
            print(json.dumps([r.model_dump(mode="json") for r in results], indent=2))
    except Exception:
        parser.exit(1, "Scanner failed; check configuration, provider access and filter values.\n")
    finally:
        if provider:
            provider.close()


if __name__ == "__main__":
    main()
