"""Comprehensive offline unit tests for lumibot.fundamentals helper modules.

Covers:
- lumibot/fundamentals/company_records.py
- lumibot/fundamentals/listings.py
- lumibot/fundamentals/metrics_history.py
"""

from __future__ import annotations

import gzip
import json
from datetime import date, datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lumibot.fundamentals.company_records import PREDECESSOR_CIK, SHARE_CLASS_UNITS
from lumibot.fundamentals.listings import (
    BLANK_CHECK_SIC,
    TABLE_VERSION,
    ListingsTable,
    _Filing,
    _as_date,
    _confirmed_transfer,
    _document_url,
    _exchange,
    _filings,
    _public_by,
    build_listings,
    classify_listing,
    parse_form_index,
    ticker_from_prospectus,
)
from lumibot.fundamentals.metrics_history import (
    BASE_COLUMNS,
    ENV_SWITCH,
    HISTORY_VERSION,
    NEW_YORK,
    MetricsHistory,
    _local_path,
    _price_metric_names,
    build_metrics_history,
    reading_enabled,
    remote_key,
    save_metrics_history,
    session_close,
)


# ===========================================================================
# 1. company_records.py
# ===========================================================================


class TestCompanyRecords:
    def test_predecessor_cik_format_and_known_chains(self):
        assert len(PREDECESSOR_CIK) >= 6
        for successor, predecessor in PREDECESSOR_CIK.items():
            assert len(successor) == 10 and successor.isdigit()
            assert len(predecessor) == 10 and predecessor.isdigit()
            assert successor != predecessor

        # Broadcom 2-step succession chain (Broadcom Inc -> Broadcom Ltd -> Avago)
        assert PREDECESSOR_CIK["0001730168"] == "0001649338"
        assert PREDECESSOR_CIK["0001649338"] == "0001441634"
        # Alphabet -> Google
        assert PREDECESSOR_CIK["0001652044"] == "0001288776"

    def test_share_class_units_berkshire_structure(self):
        assert "0001067983" in SHARE_CLASS_UNITS
        brk = SHARE_CLASS_UNITS["0001067983"]
        assert brk["units"]["CommonClassAMember"] == 1500.0
        assert brk["units"]["CommonClassBMember"] == 1.0
        for ticker, member in brk["tickers"].items():
            assert isinstance(ticker, str) and ticker
            assert member in brk["units"]
        assert brk["tickers"]["BRK-A"] == "CommonClassAMember"
        assert brk["tickers"]["BRK.B"] == "CommonClassBMember"
        assert date.fromisoformat(brk["valid_from"]) == date(2010, 1, 21)


# ===========================================================================
# 2. listings.py
# ===========================================================================


class TestListingsHelpers:
    def test_parse_form_index_filters_and_parses(self):
        sample = "\n".join(
            [
                "Form Type   Company Name                 CIK       Date Filed  File Name",
                "------------------------------------------------------------------------",
                "10-K        OLD CORP                     0000123456 2024-03-01  edgar/data/123456/0001.txt",
                "424B4       ACME ROBOTICS INC            0001999001 2024-05-10  edgar/data/1999001/0001-24-000001.txt",
                "424B1       BETA CLOUD LTD               1999002    2024-06-15  edgar/data/1999002/0002-24-000002.txt",
                "424B4X      BAD FORM                     0001999003 2024-06-15  edgar/data/1999003/0003.txt",
                "424B4       MALFORMED LINE WITHOUT PATH",
            ]
        )
        rows = parse_form_index(sample)
        assert len(rows) == 2
        assert rows[0] == {
            "form": "424B4",
            "company": "ACME ROBOTICS INC",
            "cik": 1999001,
            "filed": "2024-05-10",
            "path": "edgar/data/1999001/0001-24-000001.txt",
        }
        assert rows[1]["form"] == "424B1"
        assert rows[1]["cik"] == 1999002

    def test_ticker_from_prospectus_variants_and_shortest_choice(self):
        # Units/warrants listed before common shares -> shortest wins
        html_doc = (
            "<p>Our units trade under the trading symbol &ldquo;ACMEU&rdquo; "
            "and our common shares under the symbol “ACME.” and warrants under the ticker symbol 'ACMEW'.</p>"
        )
        assert ticker_from_prospectus(html_doc) == "ACME"

        # Class symbol with dot/dash
        assert ticker_from_prospectus('Listed under the ticker symbols "BRK.B" on NYSE.') == "BRK.B"
        assert ticker_from_prospectus("Listed under ticker symbol 'ABC-A'") == "ABC-A"
        assert ticker_from_prospectus("No ticker mentioned here.") is None
        assert ticker_from_prospectus("") is None
        assert ticker_from_prospectus(None) is None  # type: ignore[arg-type]

    def test_filings_exchange_document_url_and_public_by(self):
        submissions = {
            "filings": {
                "recent": {
                    "form": ["424B4", "25-NSE"],
                    "filingDate": ["2024-01-10", "2025-01-15"],
                    "acceptanceDateTime": ["2024-01-10T16:30:00.000Z"],  # shorter column
                    "accessionNumber": ["0001234567-24-000001", "0001234567-25-000002"],
                    "primaryDocument": ["prospectus.htm", "xslF25X02/form25.xml"],
                }
            },
            "historical_filings": [
                {
                    "form": ["S-1"],
                    "filingDate": ["2023-12-01"],
                }
            ],
        }
        rows = _filings(submissions)
        assert len(rows) == 3
        assert rows[0].accepted == "2024-01-10T16:30:00.000Z"
        assert rows[1].accepted is None
        assert rows[2].document is None

        assert _exchange("listed on the new york stock exchange") == "nyse"
        assert _exchange("traded on nasdaq global") == "nasdaq"
        assert _exchange("nyse arca listing") == "nyse arca"
        assert _exchange("cboe bzx exchange") == "cboe bzx"
        assert _exchange("london stock exchange") is None

        good_f = _Filing("25-NSE", "2025-01-15", None, "0001234567-25-000002", "dir/form25.xml")
        assert _document_url(1234567, good_f) == (
            "https://www.sec.gov/Archives/edgar/data/1234567/000123456725000002/form25.xml"
        )
        bad_acc = _Filing("25-NSE", "2025-01-15", None, "123", "form25.xml")
        bad_doc = _Filing("25-NSE", "2025-01-15", None, "0001234567-25-000002", "bad.pdf")
        assert _document_url(1234567, bad_acc) is None
        assert _document_url(1234567, bad_doc) is None

        # _public_by with date cutoff, valid instant cutoff, and invalid acceptance fallback
        cut_date = date(2024, 5, 10)
        instant_before = datetime(2024, 5, 10, 12, 0, tzinfo=timezone.utc)
        instant_after = datetime(2024, 5, 10, 18, 0, tzinfo=timezone.utc)
        assert _public_by(cut_date, "2024-05-10T16:30:00Z", cut_date, instant_before) is False
        assert _public_by(cut_date, "2024-05-10T16:30:00Z", cut_date, instant_after) is True
        assert _public_by(cut_date, "invalid-dt", cut_date, instant_before) is True
        assert _public_by(cut_date, None, cut_date, None) is True

        # _as_date variants
        assert _as_date(datetime(2024, 5, 10, 12, 0)) == date(2024, 5, 10)
        assert _as_date(date(2024, 5, 10)) == date(2024, 5, 10)
        assert _as_date("2024-05-10T00:00:00Z") == date(2024, 5, 10)

    def test_confirmed_transfer_xml_html_and_negative_branches(self):
        reg_url = "https://www.sec.gov/Archives/edgar/data/100/000000010025000001/f8a.htm"
        rem_xml_url = "https://www.sec.gov/Archives/edgar/data/100/000000010025000002/f25.xml"
        rem_html_url = "https://www.sec.gov/Archives/edgar/data/100/000000010025000003/f25.htm"

        reg = _Filing("8-A12B", "2025-02-01", "2025-02-01T10:00:00Z", "0000000100-25-000001", "f8a.htm")
        rem_xml = _Filing("25-NSE", "2025-02-05", "2025-02-05T15:00:00Z", "0000000100-25-000002", "f25.xml")
        rem_html = _Filing("25", "2025-02-01", "2025-02-01T14:00:00Z", "0000000100-25-000003", "f25.htm")
        rem_15 = _Filing("15-12B", "2025-02-05", "2025-02-05T15:00:00Z", "0000000100-25-000004", "f15.htm")

        docs = {
            rem_xml_url: (
                "<edgarSubmission><exchange><entityName>New York Stock Exchange</entityName></exchange>"
                "<descriptionClassSecurity>Class A Common Stock, par value $0.001</descriptionClassSecurity>"
                "</edgarSubmission>"
            ),
            rem_html_url: (
                "<p>New York Stock Exchange\n(Exact name of issuer and exchange)</p>"
                "<p>Class A Common Stock, par value $0.01\n(Description of class of securities)</p>"
            ),
            reg_url: (
                "<p>This filing relates to the transfer of the listing of its Class A Common Stock "
                "from the New York Stock Exchange to Nasdaq Global Select Market.</p>"
            ),
        }

        # Guard checks
        assert _confirmed_transfer(100, rem_xml, [reg], None) is False
        assert _confirmed_transfer(100, rem_xml, [], docs.__getitem__) is False
        assert _confirmed_transfer(100, rem_15, [reg], docs.__getitem__) is False

        # XML transfer confirmed
        assert _confirmed_transfer(100, rem_xml, [reg], docs.__getitem__) is True

        # Same-day HTML transfer confirmed (reg accepted before removal)
        assert _confirmed_transfer(100, rem_html, [reg], docs.__getitem__) is True

        # Same-day where registration accepted AFTER removal -> rejected
        late_reg = _Filing("8-A12B", "2025-02-01", "2025-02-01T18:00:00Z", "0000000100-25-000001", "f8a.htm")
        assert _confirmed_transfer(100, rem_html, [late_reg], docs.__getitem__) is False

        # Outside 30-day window -> rejected
        old_reg = _Filing("8-A12B", "2024-12-01", "2024-12-01T10:00:00Z", "0000000100-24-000001", "f8a.htm")
        assert _confirmed_transfer(100, rem_xml, [old_reg], docs.__getitem__) is False

        # Bad URL on removal or witness -> False
        bad_rem = _Filing("25-NSE", "2025-02-05", None, "bad", "f25.xml")
        assert _confirmed_transfer(100, bad_rem, [reg], docs.__getitem__) is False
        bad_witness = _Filing("8-A12B", "2025-02-02", "2025-02-02T10:00:00Z", "bad-acc", "f8a.htm")
        assert _confirmed_transfer(100, rem_xml, [bad_witness], docs.__getitem__) is False

        # Missing security/origin in notice -> False
        assert _confirmed_transfer(100, rem_html, [reg], lambda u: "<p>empty notice</p>") is False

        # Same exchange transfer text (nyse -> nyse) -> False
        same_ex = {
            rem_xml_url: docs[rem_xml_url],
            reg_url: "<p>transfer of listing of Class A Common Stock from NYSE to New York Stock Exchange.</p>",
        }
        assert _confirmed_transfer(100, rem_xml, [reg], same_ex.__getitem__) is False

    def test_classify_listing_kinds_followon_and_delisting(self):
        offering = {
            "form": "424B4",
            "company": "Acme Corp",
            "cik": 500,
            "filed": "2024-04-01",
            "path": "edgar/data/500/0000000500-24-000001.txt",
        }

        # Follow-on (prior 10-K) -> None
        followon_sub = {
            "name": "Acme Corp",
            "sic": "7372",
            "filings": {"recent": {"form": ["10-K", "424B4"], "filingDate": ["2023-03-01", "2024-04-01"]}},
        }
        assert classify_listing(offering, followon_sub) is None

        # Operating company with exact accession acceptance & delisting
        op_sub = {
            "name": "Acme Corp",
            "sic": "7372",
            "filings": {
                "recent": {
                    "form": ["424B4", "25-NSE"],
                    "filingDate": ["2024-04-01", "2025-06-01"],
                    "acceptanceDateTime": ["2024-04-01T16:10:00Z", "2025-06-01T17:00:00Z"],
                    "accessionNumber": ["0000000500-24-000001", "0000000500-25-000009"],
                    "primaryDocument": ["p.htm", "d.xml"],
                }
            },
        }
        row = classify_listing(offering, op_sub)
        assert row is not None
        assert row["kind"] == "operating_company"
        assert row["prospectus_accepted_at"] == "2024-04-01T16:10:00Z"
        assert row["delisting_filed"] == "2025-06-01"
        assert row["delisting_accepted_at"] == "2025-06-01T17:00:00Z"

        # Blank check via SIC 6770
        spac_sic = {"name": "Alpha Holdings", "sic": BLANK_CHECK_SIC, "filings": {"recent": {}}}
        assert classify_listing(offering, spac_sic)["kind"] == "blank_check"

        # Blank check via company name regex
        spac_name = {"name": "Star Acquisition Corp", "sic": "9999", "filings": {"recent": {}}}
        assert classify_listing(offering, spac_name)["kind"] == "blank_check"

        # Other when no SIC
        fund_sub = {"name": "Income Trust", "sic": "", "filings": {"recent": {}}}
        other_row = classify_listing(offering, fund_sub)
        assert other_row["kind"] == "other" and other_row["sic"] is None

    def test_listings_table_pit_between_for_symbol_and_save_load(self, tmp_path):
        rows = [
            {
                "cik": 20,
                "name": "Zeta Inc",
                "ticker": "ZETA",
                "prospectus_date": "2024-05-10",
                "prospectus_accepted_at": "2024-05-10T17:00:00Z",
                "form": "424B4",
                "kind": "operating_company",
                "sic": "7372",
                "delisting_filed": "2024-08-01",
                "delisting_accepted_at": "2024-08-01T18:00:00Z",
                "prospectus_url": "https://www.sec.gov/Archives/edgar/data/20/p.txt",
            },
            {
                "cik": 10,
                "name": "Alpha SPAC",
                "ticker": "ALPH",
                "prospectus_date": "2024-02-01",
                "prospectus_accepted_at": "2024-02-01T16:00:00Z",
                "form": "424B4",
                "kind": "blank_check",
                "sic": "6770",
                "delisting_filed": None,
                "delisting_accepted_at": None,
                "prospectus_url": "https://www.sec.gov/Archives/edgar/data/10/p.txt",
            },
        ]
        table = ListingsTable(rows, built_at="2025-01-01T00:00:00Z")
        # Sorted by (prospectus_date, cik)
        assert [r["cik"] for r in table.rows] == [10, 20]

        # Before Zeta acceptance timestamp (naive datetime treated as NY time: 12:00 EDT = 16:00 UTC < 17:00 UTC)
        early = table.between("2024-01-01", "2024-12-31", as_of=datetime(2024, 5, 10, 12, 0))
        assert early == []

        # After prospectus, before delisting -> delisting_filed masked as None
        mid = table.between("2024-01-01", "2024-12-31", as_of="2024-06-01")
        assert len(mid) == 1
        assert mid[0]["ticker"] == "ZETA"
        assert mid[0]["delisting_filed"] is None
        assert "prospectus_accepted_at" not in mid[0]
        assert "delisting_accepted_at" not in mid[0]

        # After delisting -> delisting_filed visible
        late = table.between("2024-01-01", "2024-12-31", as_of="2024-09-01")
        assert late[0]["delisting_filed"] == "2024-08-01"

        # Kinds as single string
        spacs = table.between("2024-01-01", "2024-12-31", as_of="2024-09-01", kinds="blank_check")
        assert [r["ticker"] for r in spacs] == ["ALPH"]

        # for_symbol across all kinds
        assert table.for_symbol(" alph ", as_of="2024-09-01")["cik"] == 10
        assert table.for_symbol("MISSING", as_of="2024-09-01") is None

        # Save & load round-trip + version mismatch
        out_path = tmp_path / "sub" / "listings.json.gz"
        table.save(out_path)
        loaded = ListingsTable.load(out_path)
        assert loaded.rows == table.rows
        assert loaded.built_at == table.built_at

        bad_path = tmp_path / "bad.json.gz"
        with gzip.open(bad_path, "wt", encoding="utf-8") as fh:
            json.dump({"version": TABLE_VERSION + 99, "rows": []}, fh)
        with pytest.raises(ValueError, match="listings table version"):
            ListingsTable.load(bad_path)

    def test_build_listings_end_to_end_and_error_paths(self):
        q1_idx = (
            "424B4   FIRST CO    0001000001  2023-02-15  edgar/data/1000001/0001.txt\n"
            "424B4   OLD CO      0001000002  2023-03-01  edgar/data/1000002/0002.txt\n"
        )
        q2_idx = (
            "424B4   FIRST CO    0001000001  2023-05-01  edgar/data/1000001/0003.txt\n"
            "424B1   NO TICKER   0001000003  2023-06-01  edgar/data/1000003/0004.txt\n"
        )
        indexes = {
            "https://www.sec.gov/Archives/edgar/full-index/2023/QTR1/form.gz": q1_idx,
            "https://www.sec.gov/Archives/edgar/full-index/2023/QTR2/form.gz": q2_idx,
            "https://www.sec.gov/Archives/edgar/full-index/2023/QTR3/form.gz": "",
            "https://www.sec.gov/Archives/edgar/full-index/2023/QTR4/form.gz": "",
        }
        subs = {
            1000001: {"name": "First Co", "sic": "7372", "filings": {"recent": {}}},
            1000002: {
                "name": "Old Co",
                "sic": "7372",
                "filings": {"recent": {"form": ["10-K"], "filingDate": ["2022-03-01"]}},
            },
            1000003: {"name": "No Ticker Co", "sic": "7372", "filings": {"recent": {}}},
        }

        def fetch_head(url: str) -> str:
            if "1000003" in url:
                raise RuntimeError("404 head")
            return 'Shares trade under the symbol "FRST".'

        msgs = []
        # Include a far-future year to exercise the future-quarter skip branch
        table = build_listings(
            sec=None,
            years=[2023, 2099],
            fetch_text=indexes.__getitem__,
            fetch_head=fetch_head,
            fetch_submissions=subs.__getitem__,
            progress=msgs.append,
            max_workers=2,
        )
        assert len(table.rows) == 2
        by_cik = {r["cik"]: r for r in table.rows}
        assert by_cik[1000001]["prospectus_date"] == "2023-02-15"  # earliest kept
        assert by_cik[1000001]["ticker"] == "FRST"
        assert by_cik[1000003]["ticker"] is None  # head failure tolerated
        assert len(msgs) >= 1

        # Form index failure raises RuntimeError
        with pytest.raises(RuntimeError, match="form index"):
            build_listings(
                sec=None,
                years=[2023],
                fetch_text=lambda url: (_ for _ in ()).throw(OSError("down")),
                fetch_head=fetch_head,
                fetch_submissions=subs.__getitem__,
            )

        # Submissions failure raises RuntimeError
        with pytest.raises(RuntimeError, match="submissions for CIK"):
            build_listings(
                sec=None,
                years=[2023],
                fetch_text=indexes.__getitem__,
                fetch_head=fetch_head,
                fetch_submissions=lambda cik: (_ for _ in ()).throw(OSError("sub down")),
            )


# ===========================================================================
# 3. metrics_history.py
# ===========================================================================


class _FakeSEC:
    def __init__(self, cache_dir: Path, *, remote_store: dict[str, bytes] | None = None, fail_symbols=()):
        self.cache_dir = cache_dir
        self.remote_store = remote_store if remote_store is not None else {}
        self.fail_symbols = set(fail_symbols)
        self.pushed_keys: list[str] = []
        self.pulled_keys: list[str] = []

    def _cache_path(self, *parts: str) -> Path:
        return self.cache_dir.joinpath(*parts)

    def _pull_remote(self, path: Path, key: str) -> bool:
        self.pulled_keys.append(key)
        blob = self.remote_store.get(key)
        if blob is None:
            return False
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(blob)
        return True

    def _push_remote(self, path: Path, key: str) -> None:
        self.pushed_keys.append(key)
        self.remote_store[key] = path.read_bytes()

    def get_metrics(self, symbol: str, names: list[str], *, as_of: datetime, price: float | None):
        if symbol in self.fail_symbols:
            raise RuntimeError("sec failure")
        values = {}
        reasons = {}
        price_metrics = _price_metric_names()
        for name in names:
            if name in price_metrics:
                if price is None:
                    values[name] = None
                    reasons[name] = "missing price"
                else:
                    values[name] = float(price) * 10.0
            else:
                values[name] = 123.45
        return {"values": values, "reasons": reasons, "cik": "0000320193"}


class TestMetricsHistory:
    def test_helpers_and_env_switch(self, monkeypatch, tmp_path):
        assert remote_key(2024) == f"sec/metrics_daily/v{HISTORY_VERSION}/2024.parquet"
        sc = session_close(date(2024, 6, 3))
        assert sc == datetime(2024, 6, 3, 16, 0, tzinfo=NEW_YORK)

        monkeypatch.delenv(ENV_SWITCH, raising=False)
        assert reading_enabled() is True
        for off in ("0", "false", "NO", " off "):
            monkeypatch.setenv(ENV_SWITCH, off)
            assert reading_enabled() is False
        monkeypatch.setenv(ENV_SWITCH, "1")
        assert reading_enabled() is True

        sec = _FakeSEC(tmp_path)
        assert _local_path(sec, 2024) == tmp_path / "metrics_daily" / f"v{HISTORY_VERSION}" / "2024.parquet"
        assert "market_cap" in _price_metric_names()

    def test_build_save_and_lookup_pit_cross_year_and_edge_cases(self, tmp_path):
        sec = _FakeSEC(tmp_path, fail_symbols={"BROKEN"})
        metrics = ["market_cap", "revenue_ttm"]

        closes = {
            "aapl": pd.Series(
                [190.0, np.nan, 195.0],
                index=pd.to_datetime(["2023-12-29", "2024-01-02", "2024-01-03"]),
            ),
            "BROKEN": pd.Series([50.0], index=pd.to_datetime(["2024-01-03"])),
        }
        frame = build_metrics_history(sec, closes, metrics=metrics)
        assert list(frame.columns) == [*BASE_COLUMNS, *metrics]
        assert len(frame) == 4

        # Check missing-price reason override & exception handling
        nan_row = frame[(frame["symbol"] == "AAPL") & (frame["date"] == date(2024, 1, 2))].iloc[0]
        assert pd.isna(nan_row["market_cap"])
        assert json.loads(nan_row["reasons"])["market_cap"] == "no traded close for this session"

        broken_row = frame[frame["symbol"] == "BROKEN"].iloc[0]
        assert pd.isna(broken_row["revenue_ttm"])
        assert "SEC data unavailable: RuntimeError" in json.loads(broken_row["reasons"])["revenue_ttm"]

        # Default metrics=None uses full FUNDAMENTAL_METRICS
        full_frame = build_metrics_history(
            sec,
            {"MSFT": pd.Series([300.0], index=pd.to_datetime(["2024-01-03"]))},
            metrics=None,
        )
        assert "market_cap" in full_frame.columns and len(full_frame) == 1

        # Empty / None save returns []
        assert save_metrics_history(sec, None) == []
        assert save_metrics_history(sec, frame.iloc[:0]) == []

        # Save spans 2023 & 2024, pushes both keys
        written = save_metrics_history(sec, frame)
        assert written == [remote_key(2023), remote_key(2024)]
        assert set(sec.pushed_keys) == set(written)

        # Save again merges and overwrites duplicate (date, symbol) keeping last
        update_frame = build_metrics_history(
            sec,
            {"AAPL": pd.Series([200.0], index=pd.to_datetime(["2024-01-03"]))},
            metrics=metrics,
        )
        save_metrics_history(sec, update_frame)

        # Lookup on a fresh SEC pointing to a new local cache that pulls from remote_store
        sec2 = _FakeSEC(tmp_path / "cache2", remote_store=sec.remote_store)
        hist = MetricsHistory(sec2)

        # Cross-year PIT lookup: 2024-01-02 at 10:00 NY (before 16:00 close) -> latest_day is 2024-01-01
        # Must read 2023-12-29 row from 2023 parquet (within 7-day MAX_ROW_AGE)!
        early_2024 = hist.lookup(["aapl"], metrics, datetime(2024, 1, 2, 10, 0))  # naive -> NY
        assert early_2024["AAPL"]["market_cap"] == pytest.approx(1900.0)
        assert early_2024["AAPL"]["cik"] == "0000320193"

        # Second call hits cached year frames (no extra remote pulls)
        pulls_before = len(sec2.pulled_keys)
        after_close = hist.lookup(["AAPL", "BROKEN"], metrics, datetime(2024, 1, 3, 21, 0, tzinfo=timezone.utc))
        # 21:00 UTC in January = 16:00 EST -> includes 2024-01-03 updated value (200 * 10 = 2000)
        assert len(sec2.pulled_keys) == pulls_before
        assert after_close["AAPL"]["market_cap"] == pytest.approx(2000.0)
        assert after_close["BROKEN"]["market_cap"] is None
        assert "SEC data unavailable" in after_close["BROKEN"]["reasons"]["market_cap"]

        # Beyond MAX_ROW_AGE (7 days) -> empty
        stale = hist.lookup(["AAPL"], metrics, datetime(2024, 1, 20, 17, 0, tzinfo=NEW_YORK))
        assert stale == {}

        # Empty symbols, missing metric column, unknown symbol
        assert hist.lookup([], metrics, datetime(2024, 1, 3, 17, 0, tzinfo=NEW_YORK)) == {}
        assert hist.lookup(["AAPL"], ["nonexistent_metric"], datetime(2024, 1, 3, 17, 0, tzinfo=NEW_YORK)) == {}
        assert hist.lookup(["UNKNOWN"], metrics, datetime(2024, 1, 3, 17, 0, tzinfo=NEW_YORK)) == {}

    def test_corrupt_parquet_and_invalid_reasons_json_fallback(self, tmp_path):
        # Corrupt parquet file is ignored gracefully (returns {})
        sec_bad = _FakeSEC(tmp_path / "bad")
        bad_file = _local_path(sec_bad, 2024)
        bad_file.parent.mkdir(parents=True, exist_ok=True)
        bad_file.write_bytes(b"not a parquet file")
        assert MetricsHistory(sec_bad).lookup(["AAPL"], ["market_cap"], datetime(2024, 1, 5, 17, 0, tzinfo=NEW_YORK)) == {}

        # Invalid JSON in stored reasons column falls back to "not available"
        sec_json = _FakeSEC(tmp_path / "bad_json")
        good_file = _local_path(sec_json, 2024)
        good_file.parent.mkdir(parents=True, exist_ok=True)
        df = pd.DataFrame(
            [
                {
                    "date": date(2024, 1, 5),
                    "symbol": "AAPL",
                    "available_at": session_close(date(2024, 1, 5)),
                    "close": None,
                    "cik": "0000320193",
                    "reasons": "{not valid json",
                    "market_cap": np.nan,
                }
            ]
        )
        df.to_parquet(good_file, index=False)
        res = MetricsHistory(sec_json).lookup(["AAPL"], ["market_cap"], datetime(2024, 1, 5, 17, 0, tzinfo=NEW_YORK))
        assert res["AAPL"]["market_cap"] is None
        assert res["AAPL"]["reasons"]["market_cap"] == "not available"
