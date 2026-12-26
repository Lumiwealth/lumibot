"""Targeted offline coverage gap tests for lumibot/fundamentals/sec.py."""
from __future__ import annotations

import datetime as dt
import gzip
import json
import os
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pandas as pd
import pytest
import requests

from lumibot.fundamentals import sec


def _make_client(tmp_path, **kwargs):
    defaults = dict(
        cache_dir=tmp_path / "sec_cache",
        min_request_interval_seconds=0.0,
        remote_cache=None,
        split_history=None,
    )
    defaults.update(kwargs)
    return sec.SECFundamentals(**defaults)


def _sample_companyfacts(cik="0000320193", extra_us_gaap=None, dei_shares=None):
    us_gaap = {
        "Revenues": {
            "units": {
                "USD": [
                    {
                        "start": "2024-01-01",
                        "end": "2024-12-31",
                        "val": 1000.0,
                        "accn": "0001-25-000001",
                        "form": "10-K",
                        "fy": 2024,
                        "fp": "FY",
                        "filed": "2025-02-01",
                    },
                ]
            }
        },
        "NetIncomeLoss": {
            "units": {
                "USD": [
                    {
                        "start": "2024-01-01",
                        "end": "2024-12-31",
                        "val": 200.0,
                        "accn": "0001-25-000001",
                        "form": "10-K",
                        "fy": 2024,
                        "fp": "FY",
                        "filed": "2025-02-01",
                    },
                ]
            }
        },
    }
    if extra_us_gaap:
        us_gaap.update(extra_us_gaap)
    facts = {"us-gaap": us_gaap}
    if dei_shares is not None:
        facts["dei"] = {"EntityCommonStockSharesOutstanding": {"units": {"shares": dei_shares}}}
    return {"cik": cik, "facts": facts}


# =============================================================================
# 1. Pure helpers: datetime, section aliases, filing availability, _to_date, ratio
# =============================================================================


class TestSecPureHelpersGaps:
    def test_datetime_and_availability_helpers(self):
        # _parse_dt (lines 178, 185-189)
        assert sec._parse_dt(dt.date(2026, 1, 5)) == dt.datetime(2026, 1, 5, 0, 0)
        assert sec._parse_dt("2026-01-05 extra-junk") == dt.datetime(2026, 1, 5, 0, 0)
        assert sec._parse_dt("totally-invalid") is None
        assert sec._parse_dt("") is None

        # _as_of_datetime fallback (line 196)
        now_dt = sec._as_of_datetime(None)
        assert now_dt.tzinfo is not None

        # _same_tz all 4 combinations (lines 203, 206)
        naive = dt.datetime(2026, 1, 5, 12, 0)
        aware_utc = dt.datetime(2026, 1, 5, 12, 0, tzinfo=dt.timezone.utc)
        aware_ny = dt.datetime(2026, 1, 5, 12, 0, tzinfo=ZoneInfo("America/New_York"))
        assert sec._same_tz(naive, aware_utc).tzinfo == dt.timezone.utc
        assert sec._same_tz(aware_utc, naive).tzinfo is None
        assert sec._same_tz(aware_utc, aware_ny).tzinfo == ZoneInfo("America/New_York")
        assert sec._same_tz(naive, naive) == naive

        # _filing_section_id & _section_alias_candidates (lines 229, 249, 251)
        assert sec._filing_section_id("Overview without item") == ""
        assert sec._section_alias_candidates("item_7") == ["item_7"]
        assert sec._section_alias_candidates("item7") == ["item_7"]
        assert sec._section_alias_candidates("risk") == ["item_1a"]
        assert sec._section_alias_candidates("custom_heading") == ["custom_heading"]

        # _iso_from_timestamp(None) & _next_session_open over weekend (lines 268, 276)
        assert sec._iso_from_timestamp(None) is None
        fri = dt.datetime(2026, 3, 20, 17, 0, tzinfo=ZoneInfo("America/New_York"))
        nxt = sec._next_session_open(fri)
        assert nxt.weekday() == 0 and nxt.date() == dt.date(2026, 3, 23)

        # _available_from_filed_dt (lines 286-287, 291)
        assert sec._available_from_filed_dt("2026-02-31") is None
        naive_ts = sec._available_from_filed_dt("2026-01-05 14:30:00")
        assert naive_ts is not None and naive_ts.tzinfo == dt.timezone.utc

        # _available_from_filed (lines 304, 307-308)
        assert sec._available_from_filed("") is None
        assert sec._available_from_filed("bad-date-xx") is None

        # _available_from_acceptance (lines 317, 319)
        assert sec._available_from_acceptance("bad") is None
        acc_ts = sec._available_from_acceptance("2026-01-05T15:00:00")
        assert acc_ts is not None
        # Weekend acceptance shifts to Monday open
        sat_ts = sec._available_from_acceptance("2026-03-21T15:00:00Z")
        assert dt.datetime.fromtimestamp(sat_ts, ZoneInfo("America/New_York")).weekday() == 0

        # _ratio_text (lines 3285-3286) & _to_date (lines 3650-3651)
        assert sec._ratio_text(10.0) == "10-for-1"
        assert sec._ratio_text(0.1) == "1-for-10"
        assert sec._to_date("not-a-date") is None

    def test_split_like_ratio_and_xbrl_cover_counts_and_frame_helpers(self):
        # _split_like_ratio (lines 3299-3305, 3318)
        assert sec._split_like_ratio("bad", 2.0) is None
        assert sec._split_like_ratio(0.0, 2.0) is None
        assert sec._split_like_ratio(-2.0, 2.0) is None
        assert sec._split_like_ratio(0.01, 0.02) is None
        assert sec._split_like_ratio(10.0, 9.5) is None
        # Non-split ratio (~1.39 is midway between 4/3=1.333 and 3/2=1.50)
        assert sec._split_like_ratio(13.9, 10.0) is None
        assert sec._split_like_ratio(20.0, 10.0) == pytest.approx(2.0)
        assert sec._split_like_ratio(10.0, 20.0) == pytest.approx(0.5)

        # _cover_share_counts_from_xbrl (lines 3265, 3269-3270)
        xml = """
        <xbrl xmlns:dei="http://xbrl.sec.gov/dei/2023" xmlns:xbrldi="http://xbrl.org/2006/xbrldi">
          <context id="c_ok">
            <period><instant>2025-01-20</instant></period>
            <entity><segment><xbrldi:explicitMember>us-gaap:CommonClassAMember</xbrldi:explicitMember></segment></entity>
          </context>
          <context id="c_multi">
            <period><instant>2025-01-20</instant></period>
            <entity><segment>
              <xbrldi:explicitMember>a:M1</xbrldi:explicitMember>
              <xbrldi:explicitMember>a:M2</xbrldi:explicitMember>
            </segment></entity>
          </context>
          <dei:EntityCommonStockSharesOutstanding contextRef="c_missing">100</dei:EntityCommonStockSharesOutstanding>
          <dei:EntityCommonStockSharesOutstanding contextRef="c_ok">not_a_number</dei:EntityCommonStockSharesOutstanding>
          <dei:EntityCommonStockSharesOutstanding contextRef="c_ok">5,000</dei:EntityCommonStockSharesOutstanding>
        </xbrl>
        """
        parsed = sec._cover_share_counts_from_xbrl(xml)
        assert parsed["classes"] == {"CommonClassAMember": 5000.0}

        # _frame_dates & _split_events_from_frame (lines 3426-3427, 3434-3440)
        assert sec._frame_dates(object()) == (None, None)
        assert sec._split_events_from_frame(object()) == []
        df_splits = pd.DataFrame(
            {"stock_splits": ["bad", 0.0, 1.0, float("nan"), 2.0]},
            index=pd.DatetimeIndex(["2025-01-01", "2025-01-02", "2025-01-03", "2025-01-04", "2025-01-05"]),
        )
        assert sec._split_events_from_frame(df_splits) == [(dt.date(2025, 1, 5), 2.0)]

        # _adjustment_evidence all branches (lines 3456-3478)
        assert sec._adjustment_evidence(None) is None
        assert sec._adjustment_evidence(pd.DataFrame({"_split_adjusted": [True]})) is True
        assert sec._adjustment_evidence(pd.DataFrame({"open": [1.0]})) is None
        assert sec._adjustment_evidence(SimpleNamespace(columns=property(lambda self: (_ for _ in ()).throw(RuntimeError())))) is None

        # Broken index inside map -> returns None (lines 3463-3464)
        df_bad_idx = pd.DataFrame({"close": [100.0, 50.0], "stock_splits": [0.0, 2.0]}, index=["2025-01-01", "2025-01-05"])
        assert sec._adjustment_evidence(df_bad_idx) is None

        # Split on first day (before.empty -> continue) then valid unadjusted split (returns False)
        df_unadj = pd.DataFrame(
            {"close": [100.0, 100.0, 50.0], "stock_splits": [2.0, 0.0, 2.0]},
            index=pd.DatetimeIndex(["2025-01-01", "2025-01-02", "2025-01-03"]),
        )
        assert sec._adjustment_evidence(df_unadj) is False

        # Adjusted split (close stays flat -> returns True)
        df_adj = pd.DataFrame(
            {"close": [50.0, 50.0], "stock_splits": [0.0, 2.0]},
            index=pd.DatetimeIndex(["2025-01-02", "2025-01-03"]),
        )
        assert sec._adjustment_evidence(df_adj) is True

        # Ambiguous jump (neither ~ratio nor ~1 -> returns None)
        df_amb = pd.DataFrame(
            {"close": [100.0, 70.0], "stock_splits": [0.0, 4.0]},
            index=pd.DatetimeIndex(["2025-01-02", "2025-01-03"]),
        )
        assert sec._adjustment_evidence(df_amb) is None


# =============================================================================
# 2. _CompanyTimeline, _SplitBasis, _AsTradedPrices, _sec_split_events
# =============================================================================


class TestSecTimelineSplitsAndTradedGaps:
    def test_company_timeline_edge_branches(self):
        payload = {
            "facts": {
                "bad-taxonomy": "not-a-dict",
                "us-gaap": {
                    "BadFact": "not-a-dict",
                    "EmptyUnits": {"units": "not-a-dict"},
                    "BadRows": {"units": {"USD": "not-a-list"}},
                    "Revenues": {
                        "units": {
                            "USD": [
                                "not-a-dict",
                                {"val": 10},  # missing filed
                                {"filed": "bad-date", "val": 20},  # invalid filed -> not in filing_ts
                                {"filed": "2025-02-01", "end": "2024-12-31", "start": "2024-01-01", "val": 100.0, "accn": "A1"},
                            ],
                            "EUR": [
                                {"filed": "2025-02-01", "end": "2024-12-31", "start": "2024-01-01", "val": 90.0, "accn": "A1"},
                            ],
                        }
                    },
                    "NoValidRows": {"units": {"USD": [{"val": 1}]}},
                },
            }
        }
        tl = sec._CompanyTimeline("0000000001", payload, ["Revenues", "EmptyUnits", "BadRows", "NoValidRows"], "http://x", "2025-03-01")
        # Calling add_tags again with already-loaded tag hits line 417
        tl.add_tags(payload["facts"], ["Revenues"])
        # reindex with unparseable filing_published and out-of-order published dates (branches 471, 473)
        tl.filing_ts["X_BAD"] = tl.filing_ts["A1"] - 10.0
        tl.filing_published["X_BAD"] = "not-a-date"
        tl.filing_ts["X_OLD"] = tl.filing_ts["A1"] + 10.0
        tl.filing_published["X_OLD"] = "2020-01-01"
        tl.reindex()

        # needs_acceptance when acceptance_loaded is True (line 481)
        tl.acceptance_loaded = True
        assert tl.needs_acceptance(tl.filing_ts["A1"] - 100.0) is False

        # available_ts with no filed (line 507)
        assert tl.available_ts({"val": 1}) is None
        assert tl.available_ts({"filed": "2025-05-01"}) is not None

        # visible_periods with unit filter skipping EUR (line 520)
        got = list(tl.visible_periods("Revenues", tl.filing_ts["A1"] + 1000.0, unit="USD"))
        assert len(got) == 1 and got[0][0] == "USD"

    def test_sec_split_events_edge_cases(self):
        # Exercises invalid dates (line 3352), bad share ratio (lines 3359-3360), outlier reversal, refuted restatement
        payload = {
            "facts": {
                "us-gaap": {
                    "EarningsPerShareDiluted": {
                        "units": {
                            "USD/shares": [
                                # Same filed date -> by <= after (skipped line 3352)
                                {"start": "2023-01-01", "end": "2023-12-31", "val": 10.0, "filed": "2024-02-01", "accn": "A1"},
                                {"start": "2023-01-01", "end": "2023-12-31", "val": 5.0, "filed": "2024-02-01", "accn": "A2"},
                                # Valid later filing with non-numeric share count -> triggers lines 3359-3360
                                {"start": "2023-01-01", "end": "2023-12-31", "val": 2.5, "filed": "2024-05-01", "accn": "A3"},
                            ]
                        }
                    },
                    "WeightedAverageNumberOfDilutedSharesOutstanding": {
                        "units": {
                            "shares": [
                                {"start": "2023-01-01", "end": "2023-12-31", "val": "bad", "filed": "2024-02-01", "accn": "A2"},
                                {"start": "2023-01-01", "end": "2023-12-31", "val": 100.0, "filed": "2024-05-01", "accn": "A3"},
                            ]
                        }
                    },
                }
            }
        }
        tl = sec._CompanyTimeline("0000000002", payload, sec._COMPACT_TAGS, "http://x", "2025-01-01")
        events = sec._sec_split_events(tl)
        assert isinstance(events, list)

    def test_split_basis_factor_all_branches(self):
        # _load exception swallowed (lines 3500-3501)
        b_err = sec._SplitBasis((), dt.date(2025, 1, 1), price_loader=lambda: (_ for _ in ()).throw(RuntimeError("x")))
        assert b_err._load("price") is None

        # end <= start returns 1.0 (line 3510)
        assert b_err.factor(dt.date(2025, 1, 10), dt.date(2025, 1, 5)) == (1.0, None)

        # beyond_sec with no split history returns reason (line 3532)
        f, r = b_err.factor(dt.date(2024, 1, 1), dt.date(2025, 6, 1))
        assert f is None and "no split history is available" in r

        # ambiguous SEC split not dated by known source -> reason (line 3541)
        sec_ev = [(dt.date(2024, 1, 1), dt.date(2024, 6, 1), 2.0)]
        b_amb = sec._SplitBasis(
            sec_ev,
            dt.date(2025, 1, 1),
            price_loader=lambda: ([], dt.date(2020, 1, 1), dt.date(2025, 1, 1), "price data"),
        )
        f2, r2 = b_amb.factor(dt.date(2024, 2, 1), dt.date(2024, 5, 1))
        assert f2 is None and "does not date" in r2

        # Non-SEC split inside [start, sec_end] (line 3551) + beyond_sec not covered (line 3555)
        b_cov = sec._SplitBasis(
            [],
            dt.date(2025, 1, 1),
            price_loader=lambda: ([(dt.date(2024, 6, 1), 3.0)], dt.date(2024, 1, 1), dt.date(2025, 3, 1), "price data"),
        )
        f3, r3 = b_cov.factor(dt.date(2024, 1, 1), dt.date(2024, 12, 31))
        assert f3 == pytest.approx(3.0) and r3 is None

        f4, r4 = b_cov.factor(dt.date(2024, 1, 1), dt.date(2025, 6, 1))
        assert f4 is None and "does not cover that range" in r4

        # beyond_sec covered WITH a post-horizon split (line 3561)
        b_post = sec._SplitBasis(
            [],
            dt.date(2025, 1, 1),
            price_loader=lambda: ([(dt.date(2025, 4, 1), 4.0)], dt.date(2024, 1, 1), dt.date(2025, 12, 31), "price data"),
        )
        f5, r5 = b_post.factor(dt.date(2024, 6, 1), dt.date(2025, 6, 1))
        assert f5 == pytest.approx(4.0) and r5 is None

    def test_as_traded_prices_from_frame_ratio_and_splits(self):
        # Broken frame -> empty (lines 3594-3595)
        empty = sec._AsTradedPrices.from_frame(object())
        assert empty.days == []

        # Non-numeric close (3599-3600), non-positive/NaN (3602), duplicate/out-of-order/bad date (3605)
        df = pd.DataFrame(
            {
                "close": ["bad", -1.0, 100.0, 100.0, 100.0, 100.0, 100.0],
                "as_traded_close": [10.0, 10.0, 200.0, 200.0, 200.0, 100.0, 80.0],
            },
            index=["2025-01-01", "2025-01-02", "2025-01-03", "2025-01-03", "not-a-date", "2025-01-06", "2025-01-07"],
        )
        atp = sec._AsTradedPrices.from_frame(df)
        assert len(atp.days) == 3

        # ratio_on gap > 10 days -> (None, reason) (line 3613)
        ratio, reason = atp.ratio_on(dt.date(2025, 2, 1))
        assert ratio is None and "no as-traded close" in reason

        # split_events detects 2:1 jump and filters small ratio unless confirmed by sec_events
        assert any(r == pytest.approx(2.0) for _, r in atp.split_events())


# =============================================================================
# 3. SECFundamentals caching, remote, HTTP, listings, preload, filtering, filings
# =============================================================================


class TestSecClientCacheNetworkListingsAndFilingsGaps:
    def test_init_meta_headers_remote_text_and_ticker_map_gaps(self, tmp_path, monkeypatch):
        with pytest.raises(ValueError, match="cache_mode"):
            _make_client(tmp_path, cache_mode="bogus")

        client = _make_client(tmp_path, cache_mode="backtest", backtest_end=dt.datetime(2025, 6, 1, tzinfo=dt.timezone.utc))

        # _cache_meta corrupted JSON (lines 626-627)
        cp = client._cache_path("test.json")
        cp.parent.mkdir(parents=True, exist_ok=True)
        client._cache_meta_path(cp).write_text("{corrupt", encoding="utf-8")
        assert client._cache_meta(cp) == {}

        # _response_header missing (line 637)
        assert client._response_header({"X-Other": "1"}, "etag") is None

        # _cache_is_usable backtest mode with no fetched_at meta (uses mtime, branch 729->731)
        cp.write_text("{}", encoding="utf-8")
        client._cache_meta_path(cp).unlink()
        assert client._cache_is_usable(cp, mutable=True) is True

        # _write_json_cache with list payload (branch 782->784)
        lp = client._cache_path("list.json")
        client._write_json_cache(lp, [1, 2, 3])
        assert json.loads(lp.read_text(encoding="utf-8")) == [1, 2, 3]

        # _remote default loader raising (lines 744-745)
        from lumibot.tools import backtest_cache
        monkeypatch.setattr(backtest_cache, "get_backtest_cache", lambda: (_ for _ in ()).throw(RuntimeError("no rc")))
        c_def = _make_client(tmp_path, cache_mode="backtest", remote_cache=sec._DEFAULT_REMOTE_CACHE)
        assert c_def._remote() is None

        # _pull_remote & _push_remote raising (lines 757, 759, 767-768)
        bad_remote = SimpleNamespace(
            enabled=True,
            ensure_local_file=lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("pull fail")),
            on_local_update=lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("push fail")),
        )
        c_rem = _make_client(tmp_path, cache_mode="backtest", remote_cache=bad_remote)
        assert c_rem._pull_remote(cp, "sec/test.json") is False
        c_rem._push_remote(cp, "sec/test.json")

        # _get_text: pull from remote (line 826), 304 revalidation (lines 830, 833-835), mutable=True 200 (branch 841->843)
        pulled_path = client._cache_path("pulled.txt")

        class PullRemote:
            enabled = True
            def ensure_local_file(self, p, remote_relative=None):
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text("from-remote", encoding="utf-8")
                return True
            def on_local_update(self, p, remote_relative=None):
                pass

        c_pull = _make_client(tmp_path, cache_mode="backtest", remote_cache=PullRemote())
        assert c_pull._get_text("http://sec/x", pulled_path, mutable=False, remote_relative="sec/x") == "from-remote"

        c_live = _make_client(tmp_path, cache_mode="live", mutable_cache_ttl_seconds=0.0)
        tp = c_live._cache_path("reval.txt")
        tp.write_text("cached-body", encoding="utf-8")
        c_live._cache_meta_path(tp).write_text(json.dumps({"fetched_at": "2020-01-01T00:00:00+00:00", "etag": '"e1"'}), encoding="utf-8")
        monkeypatch.setattr(requests, "get", lambda *a, **kw: SimpleNamespace(status_code=304, headers={"ETag": '"e1"'}))
        assert c_live._get_text("http://sec/reval", tp, mutable=True) == "cached-body"

        tp2 = c_live._cache_path("mut200.txt")
        monkeypatch.setattr(
            requests,
            "get",
            lambda *a, **kw: SimpleNamespace(status_code=200, headers={}, text="fresh-mut", raise_for_status=lambda: None),
        )
        assert c_live._get_text("http://sec/mut200", tp2, mutable=True) == "fresh-mut"

        # _strategy_as_of when get_datetime raises (lines 860-861)
        bad_strat = SimpleNamespace(get_datetime=lambda: (_ for _ in ()).throw(RuntimeError("clock")))
        c_strat = _make_client(tmp_path, strategy=bad_strat)
        assert c_strat._strategy_as_of().tzinfo is not None

        # _ticker_map with non-dict entry and missing cik_str (lines 891, 893->889)
        monkeypatch.setattr(
            c_live,
            "_get_json",
            lambda *a, **kw: {"0": "not-a-dict", "1": {"ticker": "AAPL", "cik_str": None}, "2": {"ticker": "AAPL", "cik_str": 320193}},
        )
        assert c_live._ticker_map() == {"AAPL": "0000320193"}

        # _listings_table missing -> pulls remote -> raises FileNotFoundError (lines 951, 953)
        with pytest.raises(FileNotFoundError, match="listings table is not built"):
            client._listings_table()

    def test_build_listings_table_fetch_head_and_submissions_callbacks(self, tmp_path, monkeypatch):
        from lumibot.fundamentals import listings

        client = _make_client(tmp_path)

        class FakeStreamResp:
            def __init__(self, chunks):
                self._chunks = chunks
            def __enter__(self):
                return self
            def __exit__(self, *a):
                return False
            def raise_for_status(self):
                pass
            def iter_content(self, _sz):
                return iter(self._chunks)

        monkeypatch.setattr(
            requests,
            "get",
            lambda url, **kw: FakeStreamResp([b"A" * 250_000, b"B" * 250_000]) if kw.get("stream") else SimpleNamespace(
                content=gzip.compress(b"gztext"), text="plain", raise_for_status=lambda: None
            ),
        )
        monkeypatch.setattr(
            client,
            "_get_submissions_payload",
            lambda _s, cik=None: {"filings": {"files": [{"name": f"CIK{cik}-submissions-001.json"}]}},
        )
        monkeypatch.setattr(client, "_get_json", lambda *a, **kw: {"recent": {}})

        def fake_build(self_arg, years, *, fetch_text, fetch_head, fetch_submissions, progress=None):
            assert fetch_text("http://x/a.gz") == "gztext"
            assert fetch_text("http://x/a.txt") == "plain"
            # Cover fetch_head breaking at PROSPECTUS_HEAD_BYTES AND finishing normally (lines 1012-1021)
            head1 = fetch_head("http://x/p1.htm")
            assert len(head1) >= 65536
            monkeypatch.setattr(requests, "get", lambda url, **kw: FakeStreamResp([b"short"]))
            assert fetch_head("http://x/p2.htm") == "short"

            # Valid historical submissions archive
            sub = fetch_submissions(320193)
            assert len(sub["historical_filings"]) == 1

            # Invalid historical submissions archive name raises ValueError (line 1030)
            monkeypatch.setattr(
                client,
                "_get_submissions_payload",
                lambda _s, cik=None: {"filings": {"files": [{"name": "../evil.json"}]}},
            )
            with pytest.raises(ValueError, match="Unexpected SEC submissions archive name"):
                fetch_submissions(320193)

            return SimpleNamespace(save=lambda p: p.parent.mkdir(parents=True, exist_ok=True))

        monkeypatch.setattr(listings, "build_listings", fake_build)
        client.build_listings_table([2025])

    def test_compact_facts_timeline_acceptance_preload_and_filters(self, tmp_path, monkeypatch):
        client = _make_client(tmp_path, cache_mode="backtest", backtest_end=dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc))
        cik = "0000320193"
        compact_path, _ = client._compact_facts_location(cik)
        compact_path.parent.mkdir(parents=True, exist_ok=True)

        # _load_compact_facts: corrupt gz (1090-1091), wrong version (1093), missing tags (1095), stale from_remote (1100)
        compact_path.write_bytes(b"not-gzip")
        assert client._load_compact_facts(cik) is None

        with gzip.open(compact_path, "wt", encoding="utf-8") as h:
            json.dump({"version": 999}, h)
        assert client._load_compact_facts(cik) is None

        with gzip.open(compact_path, "wt", encoding="utf-8") as h:
            json.dump({"version": sec._COMPACT_FACTS_VERSION, "tags": ["Revenues"]}, h)
        assert client._load_compact_facts(cik) is None

        # Stale from_remote -> returns None (line 1100)
        compact_path.unlink()
        with monkeypatch.context() as mp:
            def pull_stale(p, _rel):
                p.parent.mkdir(parents=True, exist_ok=True)
                with gzip.open(p, "wt", encoding="utf-8") as h:
                    json.dump(
                        {
                            "version": sec._COMPACT_FACTS_VERSION,
                            "tags": list(sec._COMPACT_TAGS),
                            "fetched_at": "2020-01-01T00:00:00+00:00",
                            "facts": {},
                        },
                        h,
                    )
                return True

            mp.setattr(client, "_pull_remote", pull_stale)
            assert client._load_compact_facts(cik) is None

        # _store_compact_facts OSError swallowed (lines 1144-1145)
        payload = _sample_companyfacts(cik, extra_us_gaap={"CustomTag": {"units": {"USD": [{"filed": "2025-02-01", "end": "2024-12-31", "val": 7.0, "accn": "0001-25-000001"}]}}})
        tl = sec._CompanyTimeline(cik, payload, sec._COMPACT_TAGS, "http://x", "2026-02-01T00:00:00+00:00")
        with monkeypatch.context() as mp:
            mp.setattr(os, "replace", lambda *a: (_ for _ in ()).throw(OSError("disk full")))
            client._store_compact_facts(cik, payload, tl, "2026-02-01T00:00:00+00:00")
        # Now store cleanly so compact exists on disk
        client._store_compact_facts(cik, payload, tl, "2026-02-01T00:00:00+00:00")

        # _timeline_for_cik: loads compact + extra tag outside _COMPACT_TAGS (lines 1189-1190), then cached timeline adds another tag (line 1180)
        monkeypatch.setattr(client, "_load_companyfacts_payload", lambda _c: payload)
        tl1 = client._timeline_for_cik(cik, extra_tags=["CustomTag"])
        assert "CustomTag" in tl1.loaded_tags
        tl2 = client._timeline_for_cik(cik, extra_tags=["AnotherTag"])
        assert "AnotherTag" in tl2.loaded_tags
        # Stale timeline in live mode preserves previously loaded_tags on rebuild (line 1180)
        c_live_tl = _make_client(tmp_path, cache_mode="live", mutable_cache_ttl_seconds=0.0)
        c_live_tl._timelines[cik] = tl2
        tl2.loaded_at = 0.0
        monkeypatch.setattr(c_live_tl, "_load_companyfacts_payload", lambda _c: payload)
        monkeypatch.setattr(c_live_tl, "_load_compact_facts", lambda _c: None)
        tl3 = c_live_tl._timeline_for_cik(cik)
        assert "AnotherTag" in tl3.loaded_tags

        # _ensure_acceptance failure falls back to {} (lines 1207, 1210, 1213)
        monkeypatch.setattr(client, "_load_acceptance_times", lambda _s, _c: (_ for _ in ()).throw(RuntimeError("sub err")))
        client._ensure_acceptance("AAPL", tl2, None, force=True)
        assert tl2.acceptance_loaded is True

        # _load_acceptance_times: corrupt cache (1238-1239), OSError writing cache (1264-1265), empty acceptance entry
        monkeypatch.undo()
        acc_path, _ = client._acceptance_times_location(cik)
        acc_path.parent.mkdir(parents=True, exist_ok=True)
        acc_path.write_text("{corrupt", encoding="utf-8")
        monkeypatch.setattr(
            client,
            "_get_submissions_payload",
            lambda _s, _c=None: {
                "fetched_at": "2026-02-01T00:00:00+00:00",
                "filings": {"recent": {"accessionNumber": ["A1", "A2"], "acceptanceDateTime": ["2025-02-01T15:00:00Z", ""]}},
            },
        )
        with monkeypatch.context() as mp:
            mp.setattr(os, "replace", lambda *a: (_ for _ in ()).throw(OSError("ro")))
            got_acc = client._load_acceptance_times("AAPL", cik)
        assert got_acc == {"A1": "2025-02-01T15:00:00Z"}

        # _prefetch_acceptance_times error in _resolve_as_of (lines 1277-1278)
        with monkeypatch.context() as mp:
            mp.setattr(client, "_resolve_as_of", lambda _a: (_ for _ in ()).throw(RuntimeError("bad dt")))
            client._prefetch_acceptance_times(["AAPL", "MSFT"], "2025-02-01")

        # _point_in_time predecessor lookup error breaks cleanly (lines 1308-1309)
        monkeypatch.setattr(client, "_ticker_map", lambda: {"PRED": "0000009999"})
        monkeypatch.setitem(sec.PREDECESSOR_CIK, "0000009999", "0000008888")
        tl_empty_hist = sec._CompanyTimeline("0000009999", {"facts": {"us-gaap": {}}}, sec._COMPACT_TAGS, "http://x", "2026-01-01")
        client._timelines["0000009999"] = tl_empty_hist
        orig_tl_for_cik = client._timeline_for_cik
        monkeypatch.setattr(
            client,
            "_timeline_for_cik",
            lambda c, extra=(): (_ for _ in ()).throw(RuntimeError("no pred")) if c == "0000008888" else orig_tl_for_cik(c, extra),
        )
        _, _, got_tl = client._point_in_time("PRED", "2025-01-01")
        assert got_tl is tl_empty_hist

        # preload covering 404, 500, generic error, empty series, predecessor failure, include_submissions=True, empty symbols (lines 1399-1416)
        monkeypatch.setattr(
            client,
            "_ticker_map",
            lambda: {"A404": "0001", "A500": "0002", "AERR": "0003", "AEMP": "0004", "AOK": "0005"},
        )
        monkeypatch.setitem(sec.PREDECESSOR_CIK, "0005", "0006")
        tl_ok = sec._CompanyTimeline("0005", payload, sec._COMPACT_TAGS, "http://x", "2026-01-01")
        tl_emp = sec._CompanyTimeline("0004", {"facts": {"us-gaap": {}}}, sec._COMPACT_TAGS, "http://x", "2026-01-01")

        def fake_timeline(sym):
            if sym == "MISS":
                raise sec.SECTickerNotFoundError("nope")
            if sym == "A404":
                raise requests.HTTPError(response=SimpleNamespace(status_code=404))
            if sym == "A500":
                raise requests.HTTPError(response=SimpleNamespace(status_code=500))
            if sym == "AERR":
                raise RuntimeError("boom")
            if sym == "AEMP":
                return tl_emp
            return tl_ok

        monkeypatch.setattr(client, "_timeline", fake_timeline)
        monkeypatch.setattr(client, "_timeline_for_cik", lambda c, extra=(): (_ for _ in ()).throw(RuntimeError("pred fail")))
        monkeypatch.setattr(client, "_ensure_acceptance", lambda *a, **kw: None)
        res = client.preload(["MISS", "A404", "A500", "AERR", "AEMP", "AOK"], include_submissions=True)
        assert res["loaded"] == ["AOK"]
        assert set(res["missing"]) == {"MISS", "A404", "AEMP"}
        assert set(res["errors"]) == {"A500", "AERR"}
        assert client.preload([])["loaded"] == []

        # _latest_visible returning None (1549), _latest_visible_from_payload (1560, 1563, 1568)
        assert client._latest_visible(tl_ok, "NonExistentTag", 0.0) is None
        tag_payload = {
            "units": {
                "USD": [
                    "not-a-dict",
                    {"filed": "2028-01-01", "end": "2027-12-31", "val": 99.0},
                    {"filed": "2025-02-01", "end": "2024-12-31", "val": 10.0},
                    {"filed": "2024-02-01", "end": "2023-12-31", "val": 5.0},
                ]
            }
        }
        assert client._latest_visible_from_payload(tl_ok, tag_payload, sec._timestamp(dt.datetime(2026, 1, 1)))["value"] == 10.0
        assert client._latest_visible_from_payload(tl_ok, {"units": {"USD": ["bad"]}}, 0.0) is None

        # _filter_company_facts_visible (1593-1610) & _filter_company_facts_as_of (1636-1658)
        messy_facts = {
            "cik": "0005",
            "facts": {
                "bad_tax": "not-a-dict",
                "us-gaap": {
                    "bad_fact": "not-a-dict",
                    "bad_units": {"units": "not-a-dict"},
                    "Revenues": {
                        "units": {
                            "bad_rows": "not-a-list",
                            "USD": [
                                "not-a-dict",
                                {"filed": "2025-02-01", "val": 1.0},
                                {"filed": "2027-02-01", "val": 2.0},
                                {"val": 3.0},
                            ],
                        }
                    },
                },
            },
        }
        vis = client._filter_company_facts_visible(messy_facts, tl_ok, sec._timestamp(dt.datetime(2026, 1, 1)))
        assert len(vis["facts"]["us-gaap"]["Revenues"]["units"]["USD"]) == 2
        asof_f = client._filter_company_facts_as_of(messy_facts, dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc))
        assert len(asof_f["facts"]["us-gaap"]["Revenues"]["units"]["USD"]) == 2

        # _filter_submissions_as_of malformed recent / form (lines 1664-1671)
        s1 = client._filter_submissions_as_of({"filings": {"recent": "bad"}}, dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc))
        assert s1["published_at"] is None
        s2 = client._filter_submissions_as_of({"filings": {"recent": {"form": "bad"}}}, dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc))
        assert s2["published_at"] is None

    def test_statements_filings_search_sections_and_cover_counts_gaps(self, tmp_path, monkeypatch):
        client = _make_client(tmp_path)
        cik = "0000320193"
        payload = _sample_companyfacts(
            cik,
            extra_us_gaap={
                "NetCashProvidedByUsedInOperatingActivities": {
                    "units": {"USD": [{"start": "2024-01-01", "end": "2024-12-31", "val": "bad", "filed": "2025-02-01", "accn": "A1", "form": "10-K"}]}
                },
                "PaymentsToAcquirePropertyPlantAndEquipment": {
                    "units": {"USD": [{"start": "2024-01-01", "end": "2024-12-31", "val": 10.0, "filed": "2025-02-01", "accn": "A1", "form": "10-K"}]}
                },
            },
        )
        tl = sec._CompanyTimeline(cik, payload, sec._COMPACT_TAGS, "http://x", "2026-01-01")
        monkeypatch.setattr(client, "_ticker_map", lambda: {"AAPL": cik})
        monkeypatch.setattr(client, "_load_companyfacts_payload", lambda _c: payload)
        client._timelines[cik] = tl

        # get_cash_flow non-numeric ocf swallows exception (lines 1714-1715)
        cf = client.get_cash_flow("AAPL", as_of="2026-01-01")
        assert "free_cash_flow" not in cf["values"]

        # _normalized_statement raw=True (line 1728)
        raw_st = client.get_income_statement("AAPL", as_of="2026-01-01", raw=True)
        assert "facts" in raw_st

        # _statement_candidate_sort_key tag not in list (lines 1808-1809)
        assert client._statement_candidate_sort_key({"tag": "Other", "end": "2024-12-31"}, ["Revenues"])[-1] == 0

        # _best_matching_statement_fact (lines 1832, 1834) & _same_statement_period (lines 1850-1857)
        assert client._best_matching_statement_fact([], None) is None
        assert client._best_matching_statement_fact([{"x": 1}], None) == {"x": 1}
        assert client._same_statement_period({"end": ""}, {"end": "2024-12-31"}) is False
        assert client._same_statement_period(
            {"end": "2024-12-31", "accession_number": "A1", "start": "2024-01-01"},
            {"end": "2024-12-31", "accession_number": "A2", "start": "2024-07-01"},
        ) is False
        assert client._same_statement_period(
            {"end": "2024-12-31", "accession_number": "A1", "start": "2024-01-01", "fy": 2024, "fp": "FY", "form": "10-K"},
            {"end": "2024-12-31", "accession_number": "A2", "start": "2024-01-01", "fy": 2024, "fp": "FY", "form": "10-K"},
        ) is True

        # get_metrics unknown metric (line 1923)
        with pytest.raises(ValueError, match="Unknown fundamental metric"):
            client.get_metrics("AAPL", ["not_a_metric"])

        # get_metrics_table generic exception row (lines 2038-2040)
        with monkeypatch.context() as mp:
            mp.setattr(client, "get_metrics", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("boom")))
            df_t = client.get_metrics_table(["AAPL"], ["ttm_revenue"], as_of="2026-01-01", preload=False)
            assert "SEC data unavailable" in df_t.loc["AAPL", "reasons"]["ttm_revenue"]

        # _stored_metric_rows exception swallowed (lines 2057-2058)
        from lumibot.fundamentals import metrics_history
        c_bt = _make_client(tmp_path, cache_mode="backtest")
        monkeypatch.setattr(metrics_history, "reading_enabled", lambda: True)
        monkeypatch.setattr(metrics_history, "MetricsHistory", lambda _o: SimpleNamespace(lookup=lambda *a: (_ for _ in ()).throw(RuntimeError("mh"))))
        assert c_bt._stored_metric_rows(["AAPL"], ["ttm_revenue"], "2026-01-01") == {}

        # _cover_share_counts: skips non-10K/10Q & catches _load_cover_share_counts error (lines 2074, 2078)
        tl_cov = sec._CompanyTimeline(
            cik,
            {"facts": {"us-gaap": {"Revenues": {"units": {"USD": [
                {"filed": "2025-01-01", "form": "8-K", "accn": "A8K", "val": 1.0},
                {"filed": "2025-02-01", "form": "10-K", "accn": "A10K", "val": 2.0},
            ]}}}}},
            sec._COMPACT_TAGS,
            "http://x",
            "2026-01-01",
        )
        with monkeypatch.context() as mp:
            mp.setattr(client, "_load_cover_share_counts", lambda _c, _a: (_ for _ in ()).throw(RuntimeError("xbrl err")))
            assert client._cover_share_counts(tl_cov, sec._timestamp(dt.datetime(2026, 1, 1))) is None
            # Second call hits memo cache (line 2078)
            assert client._cover_share_counts(tl_cov, sec._timestamp(dt.datetime(2026, 1, 1))) is None

        # _load_cover_share_counts OSError on write (lines 2142-2143)
        with monkeypatch.context() as mp:
            mp.setattr(client, "_read_cover_share_counts", lambda _c, _a: {"instant": "2025-01-20", "classes": {"A": 100}})
            mp.setattr(os, "replace", lambda *a: (_ for _ in ()).throw(OSError("disk")))
            assert client._load_cover_share_counts(cik, "A_WRITE_ERR") == {"instant": "2025-01-20", "classes": {"A": 100}}

        # _read_cover_share_counts cached derived file (line 2150) & no XML instance (line 2172)
        derived = client._cache_path("filings", cik, "A_DER", "cover_share_counts.json")
        derived.parent.mkdir(parents=True, exist_ok=True)
        derived.write_text(json.dumps({"instant": "2025-01-01", "classes": {"": 10}}), encoding="utf-8")
        assert client._read_cover_share_counts(cik, "A_DER")["classes"] == {"": 10}

        monkeypatch.setattr(client, "_get_text", lambda *a, **kw: json.dumps({"directory": {"item": [{"name": "FilingSummary.xml"}]}}))
        assert client._read_cover_share_counts(cik, "A_NOXML") is None

        # get_filings filtering, bad date, future date, limit (lines 2422, 2426, 2428, 2451)
        monkeypatch.setattr(
            client,
            "get_submissions",
            lambda _s, as_of=None: {
                "cik": cik,
                "id": "sub",
                "source": "sec_edgar_submissions",
                "source_url": "http://x",
                "fetched_at": "2026-01-01",
                "filings": {
                    "recent": {
                        "form": ["8-K", "10-K", "10-K", "10-K", "10-K"],
                        "accessionNumber": ["A0", "A1", "A2", "A3", "A4"],
                        "filingDate": ["2025-01-01", "bad-date", "2028-01-01", "2025-02-01", "2025-03-01"],
                        "reportDate": ["2025-01-01"] * 5,
                        "acceptanceDateTime": ["", "", "", "", ""],
                        "primaryDocument": ["d0.htm", "d1.htm", "d2.htm", "d3.htm", "d4.htm"],
                        "primaryDocDescription": ["desc"] * 5,
                    }
                },
            },
        )
        filings = client.get_filings("AAPL", form="10-K", as_of="2026-01-01", limit=1)
        assert len(filings["filings"]) == 1 and filings["filings"][0]["accession_number"] == "A3"

        # get_filing_document: missing primary_document (2546), max_chars truncation (2556-2557)
        monkeypatch.setattr(client, "_get_submissions_payload", lambda _s: {"filings": {"recent": {"accessionNumber": []}}})
        with pytest.raises(ValueError, match="primary_document is required"):
            client.get_filing_document("AAPL", accession_number="NOT_IN_LIST", as_of="2026-01-01")

        doc_html = "<p>Item 1. Business\nAlpha alpha alpha beta beta beta\nItem 1A. Risk Factors\n" + ("risk " * 50) + "</p>"
        monkeypatch.setattr(client, "_get_text", lambda *a, **kw: doc_html)
        doc = client.get_filing_document("AAPL", accession_number="A3", primary_document="d3.htm", max_chars=20, as_of="2026-01-01")
        assert doc["truncated"] is True and len(doc["text"]) == 20

        # search_filing hitting max_results in inner & outer loops (lines 2491, 2493)
        sr = client.search_filing("AAPL", accession_number="A3", primary_document="d3.htm", query="alpha beta", max_results=2, as_of="2026-01-01")
        assert sr["match_count"] == 2

        # get_filing_section not found (2644) & max_chars truncation (2667-2668)
        nf = client.get_filing_section("AAPL", accession_number="A3", primary_document="d3.htm", section="item_99", as_of="2026-01-01")
        assert nf["ok"] is False and nf["error"]["type"] == "SectionNotFound"
        found = client.get_filing_section("AAPL", accession_number="A3", primary_document="d3.htm", section="risk", max_chars=25, as_of="2026-01-01")
        assert found["ok"] is True and found["truncated"] is True and len(found["text"]) == 25

        # _detect_filing_sections empty section_id & duplicate key (lines 2695, 2698)
        with monkeypatch.context() as mp:
            mp.setattr(sec, "_filing_section_id", lambda _h: "")
            assert client._detect_filing_sections("Item 1. Business\nHello") == []
        fake_match = SimpleNamespace(group=lambda _i: "Item 1. Business", start=lambda _i: 0)
        with monkeypatch.context() as mp:
            mp.setattr(sec, "_FILING_SECTION_RE", SimpleNamespace(finditer=lambda _t: [fake_match, fake_match]))
            assert len(client._detect_filing_sections("Item 1. Business")) == 1


# =============================================================================
# 4. Price helpers (_as_traded_prices, _price_source_splits, _external_split_history,
#    _metric_price, _as_traded_backtest_price) & _MetricContext gaps
# =============================================================================


class TestSecPriceAndMetricContextGaps:
    def test_price_loaders_external_splits_and_as_traded_backtest_price(self, tmp_path, monkeypatch):
        # _as_traded_prices error (2202-2203) & memo hit (2209) + _prefetch_as_traded_prices (2225, 2227)
        df_at = pd.DataFrame(
            {"close": [100.0], "as_traded_close": [200.0]},
            index=pd.DatetimeIndex(["2025-01-02"], tz="America/New_York"),
        )
        ds_err = SimpleNamespace(
            get_backtest_as_traded_daily_closes=lambda _a: (_ for _ in ()).throw(RuntimeError("fail")),
            prefetch_backtest_as_traded_daily_closes=lambda _a: (_ for _ in ()).throw(RuntimeError("pf")),
            _get_backtest_daily_corporate_action_frame=lambda _a: (_ for _ in ()).throw(RuntimeError("ca")),
        )
        strat_err = SimpleNamespace(is_backtesting=True, broker=SimpleNamespace(data_source=ds_err))
        c_err = _make_client(tmp_path, strategy=strat_err)
        assert c_err._as_traded_prices("AAPL") is None
        c_err._prefetch_as_traded_prices(["AAPL"])
        assert c_err._price_source_splits("AAPL")() is None

        # _price_source_splits with frame whose _frame_dates returns (None, None) (line 2265)
        ds_bad_dates = SimpleNamespace(
            _get_backtest_daily_corporate_action_frame=lambda _a: pd.DataFrame({"stock_splits": [0.0]}, index=["bad"])
        )
        c_bd = _make_client(tmp_path, strategy=SimpleNamespace(is_backtesting=True, broker=SimpleNamespace(data_source=ds_bad_dates)))
        assert c_bd._price_source_splits("AAPL")() is None

        # _as_traded_prices memo hit (line 2209) + prefetch success (line 2225)
        prefetched = []
        ds_ok = SimpleNamespace(
            get_backtest_as_traded_daily_closes=lambda _a: df_at,
            prefetch_backtest_as_traded_daily_closes=lambda assets: prefetched.extend(assets),
        )
        c_ok = _make_client(tmp_path, strategy=SimpleNamespace(is_backtesting=True, broker=SimpleNamespace(data_source=ds_ok)))
        p1 = c_ok._as_traded_prices("AAPL")
        p2 = c_ok._as_traded_prices("AAPL")
        assert p1 is p2
        c_ok._prefetch_as_traded_prices(["AAPL"])
        assert len(prefetched) == 1

        # _external_split_history: Yahoo default (2286-2287), bad/invalid ratios (2293-2296), exception
        from lumibot.tools.yahoo_helper import YahooHelper
        monkeypatch.setattr(
            YahooHelper,
            "get_symbol_splits",
            staticmethod(lambda _s: pd.Series(["bad", 0.0, 1.0, 2.0], index=pd.DatetimeIndex(["2024-01-01", "2024-02-01", "2024-03-01", "2024-06-01"]))),
        )
        c_yh = _make_client(tmp_path, split_history=sec._DEFAULT_SPLIT_HISTORY)
        ext = c_yh._external_split_history("AAPL")
        assert ext is not None and ext[0] == [(dt.date(2024, 6, 1), 2.0)]
        c_yh_err = _make_client(tmp_path, split_history=lambda _s: (_ for _ in ()).throw(RuntimeError("ext fail")))
        assert c_yh_err._external_split_history("AAPL") is None

        # _metric_price branches (lines 2305-2323)
        tl = sec._CompanyTimeline("0001", {"facts": {}}, (), "http://x", "2026-01-01")
        ctx = sec._MetricContext(c_ok, tl, dt.datetime(2025, 3, 1, tzinfo=dt.timezone.utc), sec._timestamp(dt.datetime(2025, 3, 1)))
        assert c_ok._metric_price("AAPL", "not-num", ctx, lambda: None) == (None, "price= is not a number")
        assert c_ok._metric_price("AAPL", -5.0, ctx, lambda: None) == (None, "price= is not positive")

        c_lp_err = _make_client(tmp_path, strategy=SimpleNamespace(get_last_price=lambda _s: (_ for _ in ()).throw(RuntimeError("p")), is_backtesting=False))
        assert c_lp_err._metric_price("AAPL", None, ctx, lambda: None) == (None, None)

        c_lp_zero = _make_client(tmp_path, strategy=SimpleNamespace(get_last_price=lambda _s: 0.0, is_backtesting=False))
        assert c_lp_zero._metric_price("AAPL", None, ctx, lambda: None) == (None, None)

        c_lp_live = _make_client(tmp_path, strategy=SimpleNamespace(get_last_price=lambda _s: 150.0, is_backtesting=False))
        assert c_lp_live._metric_price("AAPL", None, ctx, lambda: None) == (150.0, None)

        # Backtest with as_traded ratio_on returning (None, reason) (line 2323)
        c_bt_gap = _make_client(
            tmp_path,
            strategy=SimpleNamespace(is_backtesting=True, get_last_price=lambda _s: 100.0, broker=SimpleNamespace(data_source=ds_ok)),
        )
        val_gap, reason_gap = c_bt_gap._metric_price("AAPL", None, ctx, lambda: None)
        assert val_gap is None and "no as-traded close" in reason_gap

        # _as_traded_backtest_price all branches (lines 2351-2380)
        ctx.as_of_date = dt.date(2024, 1, 15)
        ctx.basis = sec._SplitBasis([(dt.date(2024, 5, 1), dt.date(2024, 7, 1), 2.0)], dt.date(2025, 1, 1))
        # evidence is None & should_apply raises -> adjusted is None (lines 2354-2362)
        ds_raise = SimpleNamespace(should_apply_stock_splits_to_positions=lambda _a: (_ for _ in ()).throw(RuntimeError("x")))
        loaded_none_ev = ([], dt.date(2024, 1, 1), dt.date(2024, 3, 1), "price", pd.DataFrame({"open": [1.0]}), ds_raise)
        v1, r1 = c_ok._as_traded_backtest_price("AAPL", 100.0, ctx, lambda: loaded_none_ev)
        assert v1 is None and "cannot tell whether" in r1

        # evidence is None, unadjusted (should_apply=True), no unexplained split -> returns value (line 2369)
        ds_unadj = SimpleNamespace(should_apply_stock_splits_to_positions=lambda _a: True)
        loaded_unadj = ([(dt.date(2024, 6, 1), 2.0)], dt.date(2024, 1, 1), dt.date(2024, 12, 31), "price", pd.DataFrame({"open": [1.0]}), ds_unadj)
        assert c_ok._as_traded_backtest_price("AAPL", 100.0, ctx, lambda: loaded_unadj) == (100.0, None)

        # evidence is True (adjusted) with unexplained split after frame_end -> returns None + reason (lines 2371-2372)
        df_adj_mark = pd.DataFrame({"_split_adjusted": [True]})
        loaded_unexp = ([], dt.date(2024, 1, 1), dt.date(2024, 3, 1), "price", df_adj_mark, ds_unadj)
        v2, r2 = c_ok._as_traded_backtest_price("AAPL", 100.0, ctx, lambda: loaded_unexp)
        assert v2 is None and "after the price data ends" in r2

        # evidence is True, no unexplained, later.factor returns (None, reason) (line 2380) and succeeds (line 2381)
        loaded_amb = ([], dt.date(2024, 1, 1), dt.date(2024, 6, 15), "price", df_adj_mark, ds_unadj)
        v3, r3 = c_ok._as_traded_backtest_price("AAPL", 100.0, ctx, lambda: loaded_amb)
        assert v3 is None and r3 is not None
        loaded_dated = ([(dt.date(2024, 6, 1), 2.0)], dt.date(2024, 1, 1), dt.date(2024, 12, 31), "price", df_adj_mark, ds_unadj)
        assert c_ok._as_traded_backtest_price("AAPL", 100.0, ctx, lambda: loaded_dated) == (200.0, None)

    def test_metric_context_edge_branches(self, tmp_path, monkeypatch):
        client = _make_client(tmp_path)
        as_of_dt = dt.datetime(2025, 6, 1, tzinfo=dt.timezone.utc)
        as_ts = sec._timestamp(as_of_dt)

        # Build facts covering: bad end/None val (2744), revenue_growth_yoy before <= 0 (2911),
        # gross_margin rev <= 0 (2919) & missing cost/gp (2925), net_margin rev <= 0 (2933),
        # ttm_free_cash_flow missing capex (2945), _balance stale & share split fail (2958-2961),
        # current_ratio missing assets (2970) & liab <= 0 (2972), debt_to_equity stale earlier & eq <= 0 (3003, 3014),
        # _shares / _filed_share_count / _share_count_disagreement / _shares_from_classes / bvps / ps / pb
        payload_neg = {
            "facts": {
                "us-gaap": {
                    "Revenues": {
                        "units": {
                            "USD": [
                                {"start": "2023-01-01", "end": "bad-date", "val": 100.0, "filed": "2024-02-01", "accn": "A0"},
                                {"start": "2023-01-01", "end": "2023-12-31", "val": -50.0, "filed": "2024-02-01", "accn": "A1"},
                                {"start": "2024-01-01", "end": "2024-12-31", "val": -10.0, "filed": "2025-02-01", "accn": "A2"},
                            ]
                        }
                    },
                    "NetCashProvidedByUsedInOperatingActivities": {
                        "units": {"USD": [{"start": "2024-01-01", "end": "2024-12-31", "val": 50.0, "filed": "2025-02-01", "accn": "A2"}]}
                    },
                    "LiabilitiesCurrent": {
                        "units": {"USD": [{"end": "2024-12-31", "val": 0.0, "filed": "2025-02-01", "accn": "A2"}]}
                    },
                    "StockholdersEquity": {
                        "units": {
                            "USD": [
                                {"end": "2021-12-31", "val": 500.0, "filed": "2022-02-01", "accn": "A_OLD"},
                                {"end": "2024-12-31", "val": -100.0, "filed": "2025-02-01", "accn": "A2"},
                            ]
                        }
                    },
                    "LongTermDebt": {
                        "units": {"USD": [{"end": "2024-12-31", "val": 200.0, "filed": "2025-02-01", "accn": "A2"}]}
                    },
                },
                "dei": {
                    "EntityCommonStockSharesOutstanding": {
                        "units": {"shares": [{"end": "2024-12-31", "val": 100.0, "filed": "2025-02-01", "accn": "A2"}]}
                    }
                },
            }
        }
        tl_neg = sec._CompanyTimeline("0001", payload_neg, sec._COMPACT_TAGS, "http://x", "2025-06-01")
        ctx = sec._MetricContext(client, tl_neg, as_of_dt, as_ts)
        ctx.price = 10.0

        assert ctx.metric("revenue_growth_yoy")[0] is None  # before <= 0 (line 2911)
        assert ctx.metric("gross_margin")[0] is None  # revenue <= 0 (line 2919)
        assert ctx.metric("net_margin")[0] is None  # revenue <= 0 (line 2933)
        assert ctx.metric("ttm_free_cash_flow")[0] is None  # capex missing (line 2945)
        assert ctx.metric("current_ratio")[0] is None  # assets missing (line 2970)
        assert ctx.metric("debt_to_equity")[0] is None  # equity <= 0 (line 3014)
        assert ctx.metric("ps_ratio")[0] is None  # revenue <= 0 (line 3222)
        assert ctx.metric("pb_ratio")[0] is None  # equity <= 0 (line 3233)

        # Positive revenue with no gross profit/cost of revenue (line 2925) + current_ratio liab <= 0 with assets present (line 2972)
        # + debt_to_equity stale earlier break (line 3003) + pb_ratio equity is None (line 3231)
        payload_misc = {
            "facts": {
                "us-gaap": {
                    "Revenues": {"units": {"USD": [{"start": "2024-01-01", "end": "2024-12-31", "val": 500.0, "filed": "2025-02-01", "accn": "A2"}]}},
                    "AssetsCurrent": {"units": {"USD": [{"end": "2024-12-31", "val": 100.0, "filed": "2025-02-01", "accn": "A2"}]}},
                    "LiabilitiesCurrent": {"units": {"USD": [{"end": "2024-12-31", "val": 0.0, "filed": "2025-02-01", "accn": "A2"}]}},
                    "StockholdersEquity": {
                        "units": {
                            "USD": [
                                {"end": "2020-12-31", "val": 100.0, "filed": "2021-02-01", "accn": "A0"},
                                {"end": "2024-12-31", "val": 200.0, "filed": "2025-02-01", "accn": "A2"},
                            ]
                        }
                    },
                },
                "dei": {"EntityCommonStockSharesOutstanding": {"units": {"shares": [{"end": "2024-12-31", "val": 0.0, "filed": "2025-02-01", "accn": "A2"}]}}},
            }
        }
        tl_m = sec._CompanyTimeline("0002", payload_misc, sec._COMPACT_TAGS, "http://x", "2025-06-01")
        ctx_m = sec._MetricContext(client, tl_m, as_of_dt, as_ts)
        ctx_m.price = 10.0
        assert ctx_m.metric("gross_margin")[0] is None
        assert ctx_m.metric("current_ratio")[0] is None
        assert ctx_m.metric("debt_to_equity")[0] is None  # hits stale earlier candidate break (3003)
        assert ctx_m.metric("book_value_per_share")[0] is None  # shares <= 0 (line 3190)

        # _balance on _SHARE_COUNT_KEYS failing & succeeding (lines 2958-2961) + pb_ratio equity is None (line 3231)
        ctx_m.basis = sec._SplitBasis([], dt.date(2025, 1, 1))  # beyond_sec -> factor fails
        assert ctx_m._balance("shares", "shares")[0] is None
        ctx_m.basis = sec._SplitBasis([], dt.date(2026, 1, 1))
        assert ctx_m._balance("shares", "shares")[0] is not None

        tl_no_eq = sec._CompanyTimeline(
            "0003",
            {"facts": {"dei": {"EntityCommonStockSharesOutstanding": {"units": {"shares": [{"end": "2024-12-31", "val": 100.0, "filed": "2025-02-01", "accn": "A1"}]}}}}},
            sec._COMPACT_TAGS,
            "http://x",
            "2025-06-01",
        )
        ctx_no_eq = sec._MetricContext(client, tl_no_eq, as_of_dt, as_ts)
        ctx_no_eq.price = 10.0
        assert ctx_no_eq.metric("pb_ratio")[0] is None  # equity is None (line 3231)

        # _shares: weighted stale (3045), weighted split fail (3048), no weighted & no classes (3040)
        tl_w = sec._CompanyTimeline(
            "0004",
            {"facts": {"us-gaap": {"WeightedAverageNumberOfSharesOutstandingBasic": {"units": {"shares": [
                {"start": "2021-01-01", "end": "2021-12-31", "val": 100.0, "filed": "2022-02-01", "accn": "A1"},
            ]}}}}},
            sec._COMPACT_TAGS,
            "http://x",
            "2025-06-01",
        )
        ctx_w = sec._MetricContext(client, tl_w, as_of_dt, as_ts)
        assert ctx_w._shares()[0] is None  # stale weighted (line 3045)

        tl_w2 = sec._CompanyTimeline(
            "0005",
            {"facts": {"us-gaap": {"WeightedAverageNumberOfSharesOutstandingBasic": {"units": {"shares": [
                {"start": "2024-01-01", "end": "2024-12-31", "val": 100.0, "filed": "2025-02-01", "accn": "A1"},
            ]}}}}},
            sec._COMPACT_TAGS,
            "http://x",
            "2025-06-01",
        )
        ctx_w2 = sec._MetricContext(client, tl_w2, as_of_dt, as_ts)
        ctx_w2.basis = sec._SplitBasis([], dt.date(2025, 1, 1))
        assert ctx_w2._shares()[0] is None  # split fail on weighted (line 3048)

        tl_empty = sec._CompanyTimeline("0006", {"facts": {}}, sec._COMPACT_TAGS, "http://x", "2025-06-01")
        ctx_emp = sec._MetricContext(client, tl_empty, as_of_dt, as_ts)
        monkeypatch.setattr(client, "_cover_share_counts", lambda *a: None)
        assert ctx_emp._shares()[0] is None  # line 3040
        with monkeypatch.context() as mp:
            mp.setattr(ctx_emp, "_shares_from_classes", lambda _r: (None, "class mismatch"))
            assert ctx_emp._shares() == (None, "class mismatch")

        # _m_gross_margin fallback to cost_of_revenue when gross_profit is absent (line 2925)
        tl_cor = sec._CompanyTimeline(
            "0010",
            {"facts": {"us-gaap": {
                "Revenues": {"units": {"USD": [{"start": "2024-01-01", "end": "2024-12-31", "val": 500.0, "filed": "2025-02-01", "accn": "A1"}]}},
                "CostOfRevenue": {"units": {"USD": [{"start": "2024-01-01", "end": "2024-12-31", "val": 300.0, "filed": "2025-02-01", "accn": "A1"}]}},
            }}},
            sec._COMPACT_TAGS,
            "http://x",
            "2025-06-01",
        )
        ctx_cor = sec._MetricContext(client, tl_cor, as_of_dt, as_ts)
        assert ctx_cor.metric("gross_margin")[0] == pytest.approx(0.4)

        # _filed_share_count: stale at index > 0 (line 3079), split fail at index > 0 (line 3084), > 12 earlier witnesses (line 3109)
        many_shares = [
            {"end": f"202{y}-0{m}-01", "val": 1000.0, "filed": f"202{y}-0{m}-15", "accn": f"A{y}{m}"}
            for y in (1, 2, 3, 4)
            for m in (1, 4, 7, 9)
        ]
        many_shares.append({"end": "2025-01-01", "val": 1000000000.0, "filed": "2025-02-01", "accn": "A_BAD"})
        tl_many = sec._CompanyTimeline(
            "0007",
            {"facts": {"dei": {"EntityCommonStockSharesOutstanding": {"units": {"shares": many_shares}}}}},
            sec._COMPACT_TAGS,
            "http://x",
            "2025-06-01",
        )
        ctx_many = sec._MetricContext(client, tl_many, as_of_dt, as_ts)
        # First candidate disagrees with > 12 priors (line 3109), second candidate succeeds
        got_s, _, _ = ctx_many._filed_share_count()
        assert got_s is not None and got_s["value"] == 1000.0

        # First candidate disagrees, second is stale (line 3079)
        tl_stale2 = sec._CompanyTimeline(
            "0008",
            {"facts": {"dei": {"EntityCommonStockSharesOutstanding": {"units": {"shares": [
                {"end": "2021-01-01", "val": 1000.0, "filed": "2021-02-01", "accn": "A1"},
                {"end": "2025-01-01", "val": 1000000000.0, "filed": "2025-02-01", "accn": "A2"},
            ]}}}}},
            sec._COMPACT_TAGS,
            "http://x",
            "2025-06-01",
        )
        ctx_s2 = sec._MetricContext(client, tl_stale2, as_of_dt, as_ts)
        assert ctx_s2._filed_share_count()[2] is True  # final=True

        # First candidate disagrees, second fails _on_as_of_basis (line 3084)
        tl_fail2 = sec._CompanyTimeline(
            "0009",
            {"facts": {"dei": {"EntityCommonStockSharesOutstanding": {"units": {"shares": [
                {"end": "2024-06-01", "val": 1000.0, "filed": "2024-07-01", "accn": "A1"},
                {"end": "2025-01-01", "val": 1000000000.0, "filed": "2025-02-01", "accn": "A2"},
            ]}}}}},
            sec._COMPACT_TAGS,
            "http://x",
            "2025-06-01",
        )
        ctx_f2 = sec._MetricContext(client, tl_fail2, as_of_dt, as_ts)
        # Split ambiguous for 2024-07-01 but NOT for 2025-02-01 (which is after 2024-12-01)
        ctx_f2.basis = sec._SplitBasis([(dt.date(2024, 6, 1), dt.date(2024, 12, 1), 2.0)], dt.date(2026, 1, 1))
        # Make index 0 disagree via weighted witness while index 1 fails _on_as_of_basis
        monkeypatch.setattr(ctx_f2, "_share_count_disagreement", lambda row, earlier: 1000.0)
        assert ctx_f2._filed_share_count()[2] is True

        # _shares_from_classes edge branches (lines 3142, 3146, 3154, 3161)
        # stale end -> None (3142)
        monkeypatch.setattr(client, "_cover_share_counts", lambda *a: {"instant": "2020-01-01", "classes": {"A": 10}})
        assert ctx_emp._shares_from_classes(None) == (None, None)

        # no named members -> uses "" (line 3146)
        monkeypatch.setattr(client, "_cover_share_counts", lambda *a: {"instant": "2025-01-01", "classes": {"": 500.0}})
        row_blank, _ = ctx_emp._shares_from_classes(None)
        assert row_blank["value"] == 500.0

        # record with unknown ticker or before valid_from -> error reason (line 3154)
        monkeypatch.setattr(client, "_cover_share_counts", lambda *a: {"instant": "2025-01-01", "classes": {"ClassA": 500.0}})
        ctx_emp.symbol = "UNKNOWN"
        rec = {"tickers": {"BRK.A": "ClassA"}, "units": {"ClassA": 1.0}, "valid_from": "2026-01-01"}
        r_cls, err_cls = ctx_emp._shares_from_classes(rec)
        assert r_cls is None and "not in LumiBot's share class records" in err_cls

        # total == 0 -> (None, None) (line 3161)
        monkeypatch.setattr(client, "_cover_share_counts", lambda *a: {"instant": "2025-01-01", "classes": {"ClassA": 0.0}})
        assert ctx_emp._shares_from_classes(None) == (None, None)
