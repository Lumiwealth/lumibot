"""Local immutable revisions and explicit TTL. No storage or network activity on import."""

import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from quant_lab.data.models import Candle, OptionChain, UnderlyingPrice

MODELS = {"candle": Candle, "chain": OptionChain, "price": UnderlyingPrice}


def _without_receipt(value):
    if isinstance(value, dict):
        return {k: _without_receipt(v) for k, v in value.items() if k != "received_at"}
    if isinstance(value, list):
        return [_without_receipt(v) for v in value]
    return value


class MarketStore:
    def __init__(self, path: Path | str):
        if str(path) != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.connection = duckdb.connect(str(path))
        self.connection.execute("""
            CREATE TABLE IF NOT EXISTS market_records (
                record_id VARCHAR PRIMARY KEY, kind VARCHAR NOT NULL,
                instrument VARCHAR NOT NULL, source VARCHAR NOT NULL, feed VARCHAR NOT NULL,
                event_time TIMESTAMPTZ NOT NULL, observed_at TIMESTAMPTZ NOT NULL,
                expires_at TIMESTAMPTZ NOT NULL, payload VARCHAR NOT NULL
            )
        """)

    def write(self, records, *, retention: timedelta, now: datetime | None = None) -> int:
        now = now or datetime.now(UTC)
        if now.tzinfo is None or retention.total_seconds() <= 0:
            raise ValueError("Require aware time and positive explicit retention")
        prepared = []
        for record in records:
            kind = next((k for k, model in MODELS.items() if isinstance(record, model)), None)
            if kind is None:
                raise ValueError("Unsupported market record")
            # Revalidate even objects produced with Pydantic's unchecked model_copy.
            record = MODELS[kind].model_validate_json(record.model_dump_json())
            stamp = record.provenance
            if stamp.received_at > now:
                raise ValueError("Cannot persist a future observation")
            instrument = record.underlying if kind == "chain" else record.symbol
            event = stamp.event_time or stamp.received_at
            if event > now:
                raise ValueError("Cannot persist future market data")
            payload = record.model_dump(mode="json")
            fingerprint = json.dumps(_without_receipt(payload), sort_keys=True)
            key = hashlib.sha256((kind + fingerprint).encode()).hexdigest()
            prepared.append(
                (
                    key,
                    kind,
                    instrument,
                    stamp.source,
                    stamp.feed,
                    event,
                    stamp.received_at,
                    now + retention,
                    json.dumps(payload),
                )
            )
        before = self.connection.execute("SELECT count(*) FROM market_records").fetchone()[0]
        self.connection.execute("BEGIN")
        try:
            if prepared:
                self.connection.executemany(
                    "INSERT INTO market_records VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
                    prepared,
                )
            self.connection.execute("COMMIT")
        except Exception:
            self.connection.execute("ROLLBACK")
            raise
        after = self.connection.execute("SELECT count(*) FROM market_records").fetchone()[0]
        return after - before

    def read(
        self,
        kind: str,
        instrument: str,
        start: datetime,
        end: datetime,
        *,
        as_of: datetime | None = None,
        now: datetime | None = None,
    ):
        now = now or datetime.now(UTC)
        as_of = as_of or now
        if (
            kind not in MODELS
            or any(t.tzinfo is None for t in (start, end, now, as_of))
            or end <= start
            or as_of > now
        ):
            raise ValueError("Invalid storage query")
        rows = self.connection.execute(
            """
            SELECT payload FROM market_records
            WHERE kind=? AND instrument=? AND event_time>=? AND event_time<?
              AND event_time<=? AND observed_at<=? AND expires_at>?
            ORDER BY event_time, observed_at, record_id
        """,
            [kind, instrument, start, end, as_of, as_of, now],
        ).fetchall()
        # Different corrected revisions remain visible, with their observation times.
        return tuple(MODELS[kind].model_validate_json(row[0]) for row in rows)

    def export_parquet(self, path: Path, *, now: datetime | None = None) -> int:
        now = now or datetime.now(UTC)
        rows = self.connection.execute(
            "SELECT * FROM market_records WHERE expires_at>? ORDER BY record_id",
            [now],
        ).fetchall()
        names = [description[0] for description in self.connection.description]
        columns = list(zip(*rows, strict=True)) if rows else [[] for _ in names]
        fields = [
            pa.field(
                name,
                pa.timestamp("us", tz="UTC")
                if name.endswith("_at") or name == "event_time"
                else pa.string(),
            )
            for name in names
        ]
        table = pa.Table.from_arrays(
            [
                pa.array(column, type=field.type)
                for column, field in zip(columns, fields, strict=True)
            ],
            schema=pa.schema(fields),
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(table, path)
        return len(rows)

    def purge_expired(self, now: datetime | None = None) -> None:
        self.connection.execute(
            "DELETE FROM market_records WHERE expires_at<=?", [now or datetime.now(UTC)]
        )

    def import_parquet(self, path: Path, *, now: datetime | None = None) -> int:
        """Revalidate local exports; preserve expiry instead of extending retention."""
        now = now or datetime.now(UTC)
        prepared = []
        for row in pq.read_table(path).to_pylist():
            if row["kind"] not in MODELS:
                raise ValueError("Unknown Parquet record kind")
            record = MODELS[row["kind"]].model_validate_json(row["payload"])
            if row["expires_at"] > now:
                prepared.append((record, row["expires_at"] - now))
        return sum(
            self.write([record], retention=retention, now=now) for record, retention in prepared
        )

    def close(self) -> None:
        self.connection.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
