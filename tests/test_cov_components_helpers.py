"""Comprehensive offline unit tests for LumiBot component helpers:
- perplexity_helper
- grok_helper
- quiver_helper
- community
- configs_helper
- drift_rebalancer_logic
"""

from __future__ import annotations

import datetime
import json
import os
import runpy
import sys
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pandas as pd
import pytest
import requests

import lumibot.components.drift_rebalancer_logic as drift_mod
import lumibot.components.grok_helper as grok_mod
import lumibot.components.perplexity_helper as pplx_mod
import lumibot.components.quiver_helper as quiver_mod
from lumibot.components.community import CommunityClient
from lumibot.components.configs_helper import ConfigsHelper
from lumibot.components.drift_rebalancer_logic import (
    DriftCalculationLogic,
    DriftOrderLogic,
    DriftRebalancerLogic,
    DriftType,
    get_last_price_or_raise,
)
from lumibot.components.grok_helper import GrokHelper
from lumibot.components.perplexity_helper import (
    DEFAULT_GENERAL_JSON_SCHEMA,
    FINANCIAL_NEWS_JSON_SCHEMA,
    PerplexityHelper,
    _build_response_format,
    _strip_think_block,
)
from lumibot.components.quiver_helper import QuiverHelper
from lumibot.entities import Asset, Order, TradingFee


# ===========================================================================
# 1. PerplexityHelper
# ===========================================================================


def _make_completion(text: str):
    return SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content=text))]
    )


def _make_chunks(parts):
    chunks = []
    for part in parts:
        if part is None:
            chunks.append(SimpleNamespace(choices=[SimpleNamespace(delta=None)]))
        else:
            chunks.append(
                SimpleNamespace(
                    choices=[SimpleNamespace(delta=SimpleNamespace(content=part))]
                )
            )
    return chunks


class TestPerplexityHelper:
    def test_utilities_and_client_factory(self):
        assert pplx_mod._openai_client_class().__name__ == "OpenAI"
        assert _strip_think_block("<think>chain of thought</think>\n  {\"a\": 1}") == '{"a": 1}'
        assert _strip_think_block('{"a": 1}') == '{"a": 1}'
        assert _build_response_format({"type": "object"}) == {
            "type": "json_schema",
            "json_schema": {"schema": {"type": "object"}},
        }

    def test_init_direct_env_placeholder_and_missing_key(self, monkeypatch):
        mock_client_cls = MagicMock()
        monkeypatch.setattr(pplx_mod, "_openai_client_class", lambda: mock_client_cls)

        helper = PerplexityHelper(api_key="pplx-direct")
        assert helper.api_key == "pplx-direct"
        mock_client_cls.assert_called_once_with(
            api_key="pplx-direct",
            base_url="https://api.perplexity.ai",
            default_headers={"X-Pplx-Integration": "lumibot"},
        )

        # Placeholder triggers env lookup
        monkeypatch.setenv("PERPLEXITY_API_KEY", "pplx-from-env")
        helper_env = PerplexityHelper(api_key="YOUR_API_KEY_HERE")
        assert helper_env.api_key == "pplx-from-env"

        # Empty key without env raises ValueError
        monkeypatch.delenv("PERPLEXITY_API_KEY", raising=False)
        with pytest.raises(ValueError, match="PERPLEXITY_API_KEY"):
            PerplexityHelper(api_key="")

    def test_clean_response_and_prompt_builders(self, monkeypatch):
        monkeypatch.setattr(pplx_mod, "_openai_client_class", lambda: MagicMock())
        helper = PerplexityHelper(api_key="key")

        assert helper._clean_response('  ```json\n{"k": 1}\n```  ') == '{"k": 1}'
        assert helper._clean_response('Here is your result:\n{"k": 2}') == '{"k": 2}'
        assert helper._clean_response("no braces at all") == "no braces at all"

        fin_prompt = helper._build_financial_news_prompt("NVDA earnings")
        assert "NVDA earnings" in fin_prompt
        assert '"sentiment_score"' in fin_prompt

        gen_default = helper._build_general_prompt("market drivers")
        assert "market drivers" in gen_default
        assert '"response_summary"' in gen_default

        gen_dict = helper._build_general_prompt("quantum", {"query": "str", "tickers": []})
        assert '"tickers"' in gen_dict

        gen_str = helper._build_general_prompt("quantum", '{"custom": "<string>"}')
        assert '{"custom": "<string>"}' in gen_str

    def test_send_request_streaming_non_streaming_reasoning_and_retries(self, monkeypatch):
        mock_client = MagicMock()
        monkeypatch.setattr(pplx_mod, "_openai_client_class", lambda: MagicMock(return_value=mock_client))
        monkeypatch.setattr(pplx_mod.time, "sleep", lambda _: None)

        helper = PerplexityHelper(api_key="key")

        # 1. Auto streaming (max_tokens=35000 clamped to 8000 >= 4000) + reasoning think strip
        mock_client.chat.completions.create.return_value = _make_chunks(
            [None, "", "<think>reason</think>\n", '{"ok": true}']
        )
        res = helper._send_request(
            "sys", "user", model="sonar-reasoning", max_tokens=35000, stream=None, schema=DEFAULT_GENERAL_JSON_SCHEMA
        )
        assert res == '{"ok": true}'
        kwargs = mock_client.chat.completions.create.call_args.kwargs
        assert kwargs["max_tokens"] == 8000
        assert kwargs["stream"] is True
        assert kwargs["response_format"] == _build_response_format(DEFAULT_GENERAL_JSON_SCHEMA)

        # 2. Auto non-streaming (max_tokens=1000 < 4000) & no schema
        mock_client.chat.completions.create.return_value = _make_completion('{"plain": 1}')
        res2 = helper._send_request("sys", "user", model="unknown-model", max_tokens=1000, stream=None, schema=None)
        assert res2 == '{"plain": 1}'
        kwargs2 = mock_client.chat.completions.create.call_args.kwargs
        assert kwargs2["stream"] is False
        assert "response_format" not in kwargs2

        # 3. Invalid response structure retries then succeeds
        bad_empty_choices = SimpleNamespace(choices=[])
        bad_no_message = SimpleNamespace(choices=[SimpleNamespace()])
        empty_text = _make_completion("   ")
        mock_client.chat.completions.create.side_effect = [
            bad_empty_choices,
            bad_no_message,
            empty_text,
            _make_completion('{"recovered": true}'),
        ]
        assert helper._send_request("sys", "user", stream=False, retries=4) == '{"recovered": true}'

        # 4. Exhausted retries re-raises
        mock_client.chat.completions.create.side_effect = RuntimeError("api 503")
        with pytest.raises(RuntimeError, match="api 503"):
            helper._send_request("sys", "user", stream=False, retries=2)

        # 5. retries=0 falls through loop to RuntimeError
        with pytest.raises(RuntimeError, match="Failed to get a valid response"):
            helper._send_request("sys", "user", stream=False, retries=0)

    def test_execute_financial_news_query_and_post_process(self, monkeypatch):
        monkeypatch.setattr(pplx_mod, "_openai_client_class", lambda: MagicMock())
        helper = PerplexityHelper(api_key="key")

        raw_payload = json.dumps(
            {
                "query": "NVDA news",
                "analysis_summary": "Bullish momentum",
                "items": [
                    {
                        "symbol": "NVDA",
                        "asset_type": "stock",
                        "headline": "Beats estimates",
                        "confidence": "9",
                        "sentiment_score": "8",
                        "popularity_metric": "bad-int",
                        "volume_of_messages": "120",
                        "magnitude": "7",
                        "price_targets": {"low": "100.5", "high": "not-a-float", "average": 140},
                    },
                    {
                        "symbol": "AAPL",
                        "asset_type": "stock",
                        "headline": "Quiet day",
                        "volume_of_messages": None,
                        "price_targets": None,
                    },
                ],
            }
        )
        with patch.object(helper, "_send_request", return_value=f"```json\n{raw_payload}\n```") as mock_send:
            result = helper.execute_financial_news_query("NVDA news")
            assert mock_send.call_args.kwargs["schema"] is FINANCIAL_NEWS_JSON_SCHEMA

        item0, item1 = result["items"]
        assert item0["confidence"] == 9
        assert item0["sentiment_score"] == 8
        assert item0["popularity_metric"] == 0
        assert item0["volume_of_messages"] == 120
        assert item0["magnitude"] == 7
        assert item0["price_targets"] == {"low": 100.5, "high": None, "average": 140.0}
        assert item1["volume_of_messages"] == 0
        assert item1["price_targets"] is None

        # Price targets missing optional subkeys
        partial = {"items": [{"price_targets": {"low": "50.0"}}]}
        helper._post_process_data(partial)
        assert partial["items"][0]["price_targets"] == {"low": 50.0}

        # API error returns structured error payload
        with patch.object(helper, "_send_request", side_effect=RuntimeError("timeout")):
            err = helper.execute_financial_news_query("NVDA news")
            assert err["query"] == "NVDA news"
            assert "Error calling Perplexity API: timeout" in err["analysis_summary"]
            assert err["items"] == []

        # Non-JSON output returns structured JSON decode error payload
        with patch.object(helper, "_send_request", return_value="{not valid json"):
            bad = helper.execute_financial_news_query("NVDA news")
            assert "not valid JSON" in bad["analysis_summary"]
            assert bad["items"] == []

    def test_execute_general_query_default_custom_and_errors(self, monkeypatch):
        monkeypatch.setattr(pplx_mod, "_openai_client_class", lambda: MagicMock())
        helper = PerplexityHelper(api_key="key")

        with patch.object(
            helper,
            "_send_request",
            return_value='{"query": "q", "response_summary": "ok", "detailed_response": "more", "symbols": ["SPY"]}',
        ) as mock_send:
            out = helper.execute_general_query("q")
            assert out["symbols"] == ["SPY"]
            assert mock_send.call_args.kwargs["schema"] is DEFAULT_GENERAL_JSON_SCHEMA

        with patch.object(helper, "_send_request", return_value='{"query": "q", "custom": 1}') as mock_send:
            out_custom = helper.execute_general_query("q", custom_schema={"query": "s", "custom": "int"}, model="sonar-pro")
            assert out_custom["custom"] == 1
            assert mock_send.call_args.kwargs["schema"] is None
            assert mock_send.call_args.kwargs["model"] == "sonar-pro"

        with patch.object(helper, "_send_request", side_effect=RuntimeError("down")):
            err = helper.execute_general_query("q")
            assert "Error calling Perplexity API: down" in err["response_summary"]
            assert err["symbols"] == []

        with patch.object(helper, "_send_request", return_value="{broken"):
            bad = helper.execute_general_query("q")
            assert "not valid JSON" in bad["response_summary"]
            assert bad["detailed_response"] == ""

    def test_main_entrypoint_with_and_without_env_key(self, monkeypatch, capsys):
        import dotenv
        import openai

        fake_client = MagicMock()
        fake_client.chat.completions.create.side_effect = (
            lambda **kw: _make_chunks(['{"query": "q", "analysis_summary": "ok", "items": [], "response_summary": "ok", "symbols": []}'])
            if kw.get("stream")
            else _make_completion('{"query": "q", "response_summary": "ok", "symbols": []}')
        )
        monkeypatch.setattr(dotenv, "load_dotenv", lambda *a, **kw: False)
        monkeypatch.setattr(openai, "OpenAI", MagicMock(return_value=fake_client))

        # Branch 1: no env key -> prints warning and uses fallback placeholder key
        monkeypatch.delenv("PERPLEXITY_API_KEY", raising=False)
        runpy.run_path(pplx_mod.__file__, run_name="__main__")
        out_missing = capsys.readouterr().out
        assert "WARNING: No valid PERPLEXITY_API_KEY" in out_missing
        assert "Financial News Query Result:" in out_missing

        # Branch 2: valid env key -> skips warning
        monkeypatch.setenv("PERPLEXITY_API_KEY", "pplx-real-test-key")
        runpy.run_path(pplx_mod.__file__, run_name="__main__")
        out_present = capsys.readouterr().out
        assert "WARNING: No valid PERPLEXITY_API_KEY" not in out_present
        assert "General Query Result (Custom Schema):" in out_present


# ===========================================================================
# 2. GrokHelper
# ===========================================================================


class TestGrokHelper:
    def test_init_env_fallbacks_and_client_factory(self, monkeypatch):
        assert grok_mod._openai_client_class().__name__ == "OpenAI"

        mock_client_cls = MagicMock()
        monkeypatch.setattr(grok_mod, "_openai_client_class", lambda: mock_client_cls)

        helper = GrokHelper(api_key="grok-direct")
        assert helper.api_key == "grok-direct"
        mock_client_cls.assert_called_once_with(
            api_key="grok-direct",
            base_url="https://api.x.ai/v1",
        )

        monkeypatch.setenv("GROK_API_KEY", "from-grok-env")
        monkeypatch.delenv("XAI_API_KEY", raising=False)
        assert GrokHelper(api_key="").api_key == "from-grok-env"

        monkeypatch.delenv("GROK_API_KEY", raising=False)
        monkeypatch.setenv("XAI_API_KEY", "from-xai-env")
        assert GrokHelper(api_key=None).api_key == "from-xai-env"

        monkeypatch.delenv("XAI_API_KEY", raising=False)
        with pytest.raises(ValueError, match="GROK_API_KEY"):
            GrokHelper(api_key="")

    def test_clean_response_and_prompt_builder(self, monkeypatch):
        monkeypatch.setattr(grok_mod, "_openai_client_class", lambda: MagicMock())
        helper = GrokHelper(api_key="key")

        assert helper._clean_response('```json\n{"x": 1}\n```') == '{"x": 1}'
        assert helper._clean_response('Prefix text {"x": 2}') == '{"x": 2}'
        assert helper._clean_response("plain no json") == "plain no json"

        assert '"response_summary"' in helper._build_general_prompt("tech stocks")
        assert '"sector"' in helper._build_general_prompt("tech stocks", {"sector": "str"})
        assert '{"raw": "schema"}' in helper._build_general_prompt("tech stocks", '{"raw": "schema"}')

    def test_send_request_and_execute_general_query(self, monkeypatch):
        mock_client = MagicMock()
        monkeypatch.setattr(grok_mod, "_openai_client_class", lambda: MagicMock(return_value=mock_client))
        monkeypatch.setattr(grok_mod.time, "sleep", lambda _: None)

        helper = GrokHelper(api_key="key")

        # Retries past bad structure & empty response before succeeding
        mock_client.chat.completions.create.side_effect = [
            SimpleNamespace(choices=[]),
            _make_completion("   "),
            _make_completion('```json\n{"query": "etfs", "response_summary": "TQQQ", "detailed_response": "", "symbols": ["TQQQ"]}\n```'),
        ]
        result = helper.execute_general_query("etfs")
        assert result["symbols"] == ["TQQQ"]

        # Exhausted retries returns structured error dict
        mock_client.chat.completions.create.side_effect = RuntimeError("rate limited")
        err = helper.execute_general_query("etfs")
        assert "Error calling Grok/xAI API: rate limited" in err["response_summary"]
        assert err["symbols"] == []

        # Invalid JSON returns structured decode error dict
        mock_client.chat.completions.create.side_effect = None
        mock_client.chat.completions.create.return_value = _make_completion("{invalid json")
        bad = helper.execute_general_query("etfs")
        assert "Output was not valid JSON" in bad["response_summary"]
        assert bad["detailed_response"] == ""

        # retries=0 raises RuntimeError
        with pytest.raises(RuntimeError, match="Failed to get a valid response"):
            helper._send_request("sys", "q", retries=0)

    def test_main_entrypoint_with_and_without_env_key(self, monkeypatch, capsys):
        import dotenv
        import openai

        fake_client = MagicMock()
        fake_client.chat.completions.create.return_value = _make_completion(
            '{"query": "q", "response_summary": "ok", "detailed_response": "", "symbols": ["IBM"]}'
        )
        monkeypatch.setattr(dotenv, "load_dotenv", lambda *a, **kw: False)
        monkeypatch.setattr(openai, "OpenAI", MagicMock(return_value=fake_client))

        # Branch 1: missing env key -> warning + fallback
        monkeypatch.delenv("GROK_API_KEY", raising=False)
        monkeypatch.delenv("XAI_API_KEY", raising=False)
        runpy.run_path(grok_mod.__file__, run_name="__main__")
        out_missing = capsys.readouterr().out
        assert "WARNING: No valid GROK_API_KEY" in out_missing
        assert "General Query Result (Custom Schema):" in out_missing

        # Branch 2: valid env key -> no warning
        monkeypatch.setenv("GROK_API_KEY", "grok-real-test-key")
        runpy.run_path(grok_mod.__file__, run_name="__main__")
        out_present = capsys.readouterr().out
        assert "WARNING: No valid GROK_API_KEY" not in out_present
        assert "General Query Result (Default Schema):" in out_present


# ===========================================================================
# 3. QuiverHelper
# ===========================================================================


class TestQuiverHelper:
    def test_init_loads_existing_or_creates_empty_cache(self, tmp_path, monkeypatch):
        strategy = MagicMock()
        cache_file = tmp_path / "congress.csv"
        monkeypatch.setenv("QUIVER_API_KEY", "env-token")

        helper = QuiverHelper(strategy, cache_path=cache_file)
        assert helper.api_token == "env-token"
        assert list(helper.bulk_congress_trading_df.columns) == [
            "bioguide_id",
            "download_datetime",
            "data",
        ]
        assert helper.bulk_congress_trading_df.empty

        # Write a CSV and verify load_bulk_congress_trading_data parses timestamps
        df_seed = pd.DataFrame(
            [
                {
                    "bioguide_id": "P000197",
                    "download_datetime": datetime.datetime.now(),
                    "data": pd.Series([{"Ticker": "NVDA", "ReportDate": "2026-01-10"}]).to_json(),
                }
            ]
        )
        df_seed.to_csv(cache_file, index=False)

        helper2 = QuiverHelper(strategy, api_token="direct-token", cache_path=cache_file)
        assert helper2.api_token == "direct-token"
        assert len(helper2.bulk_congress_trading_df) == 1
        assert pd.api.types.is_datetime64_any_dtype(helper2.bulk_congress_trading_df["download_datetime"])

    def test_fetch_congress_trading_data_all_statuses_and_exceptions(self, tmp_path, monkeypatch):
        strategy = MagicMock()
        monkeypatch.setattr(quiver_mod.time, "sleep", lambda _: None)

        # Missing API token raises ValueError before issuing any HTTP call
        monkeypatch.delenv("QUIVER_API_KEY", raising=False)
        helper_no_token = QuiverHelper(strategy, api_token=None, cache_path=tmp_path / "no_tok.csv")
        with pytest.raises(ValueError, match="QUIVER_API_KEY"):
            helper_no_token.fetch_congress_trading_data("P000197")

        helper = QuiverHelper(strategy, api_token="tok-123", cache_path=tmp_path / "q.csv")

        # 200 OK
        resp_200 = MagicMock(status_code=200)
        resp_200.json.return_value = [{"Ticker": "NVDA"}]
        with patch("lumibot.components.quiver_helper.requests.get", return_value=resp_200) as mock_get:
            assert helper.fetch_congress_trading_data("P000197", page=2, page_size=25) == [{"Ticker": "NVDA"}]
            assert mock_get.call_args.kwargs["headers"]["Authorization"] == "Bearer tok-123"
            assert mock_get.call_args.kwargs["params"]["page"] == 2
            assert mock_get.call_args.kwargs["params"]["page_size"] == 25

        # 429 rate limit followed by 200
        resp_429 = MagicMock(status_code=429)
        with patch("lumibot.components.quiver_helper.requests.get", side_effect=[resp_429, resp_200]):
            assert helper.fetch_congress_trading_data("P000197", max_retries=2) == [{"Ticker": "NVDA"}]

        # 429 all attempts -> falls through loop and returns []
        with patch("lumibot.components.quiver_helper.requests.get", return_value=resp_429):
            assert helper.fetch_congress_trading_data("P000197", max_retries=2) == []

        # 500 server error -> retries and skips on last attempt
        resp_500 = MagicMock(status_code=500)
        with patch("lumibot.components.quiver_helper.requests.get", return_value=resp_500):
            assert helper.fetch_congress_trading_data("P000197", max_retries=2) == []

        # Other HTTP status (403) -> raise_for_status -> RequestException handled
        resp_403 = MagicMock(status_code=403)
        resp_403.raise_for_status.side_effect = requests.exceptions.HTTPError("403 forbidden")
        with patch("lumibot.components.quiver_helper.requests.get", return_value=resp_403):
            assert helper.fetch_congress_trading_data("P000197", max_retries=2) == []

        # Timeout exception retries and returns []
        with patch("lumibot.components.quiver_helper.requests.get", side_effect=requests.exceptions.Timeout("slow")):
            assert helper.fetch_congress_trading_data("P000197", max_retries=2) == []

        # Unexpected generic exception retries and returns []
        resp_bad_json = MagicMock(status_code=200)
        resp_bad_json.json.side_effect = ValueError("corrupt json")
        with patch("lumibot.components.quiver_helper.requests.get", return_value=resp_bad_json):
            assert helper.fetch_congress_trading_data("P000197", max_retries=2) == []

        # max_retries=0 returns []
        assert helper.fetch_congress_trading_data("P000197", max_retries=0) == []

    def test_get_trading_data_for_bioguide_pagination_cache_hit_and_stale_refresh(self, tmp_path, monkeypatch):
        strategy = MagicMock()
        monkeypatch.setattr(quiver_mod.time, "sleep", lambda _: None)
        cache_file = tmp_path / "quiver_cache.csv"
        helper = QuiverHelper(strategy, api_token="tok", cache_path=cache_file)

        page1 = [
            {"Ticker": "NVDA", "ReportDate": "2026-01-10", "TransactionDate": "2026-01-05", "Transaction": "Purchase", "Amount": "1000"},
        ]
        page2 = [
            {"Ticker": "AAPL", "ReportDate": "2026-02-20", "TransactionDate": "2026-02-01", "Transaction": "Purchase", "Amount": "2000"},
        ]

        # 1. Cold fetch paginates across 2 pages and writes cache CSV
        with patch.object(helper, "fetch_congress_trading_data", side_effect=[page1, page2, []]) as mock_fetch:
            visible = helper.get_trading_data_for_bioguide("P000197", datetime.date(2026, 2, 1))
            assert len(visible) == 1
            assert visible[0]["Ticker"] == "NVDA"
            assert mock_fetch.call_count == 3
            assert cache_file.exists()

        # 2. Warm cache (<24h) serves from DataFrame without API calls
        with patch.object(helper, "fetch_congress_trading_data", side_effect=AssertionError("should not fetch")):
            visible_cached = helper.get_trading_data_for_bioguide("P000197", datetime.date(2026, 3, 1))
            assert [r["Ticker"] for r in visible_cached] == ["NVDA", "AAPL"]

        # 3. Stale cache (>=24h old) refetches and updates existing row in place
        helper.bulk_congress_trading_df.loc[0, "download_datetime"] = (
            datetime.datetime.now() - datetime.timedelta(days=2)
        )
        fresh_page = [
            {"Ticker": "MSFT", "DisclosureDate": "2026-01-15T12:00:00Z", "TransactionDate": "2026-01-10", "Transaction": "Purchase", "Amount": "500"},
        ]
        with patch.object(helper, "fetch_congress_trading_data", side_effect=[fresh_page, []]):
            refreshed = helper.get_trading_data_for_bioguide("P000197", datetime.date(2026, 1, 20))
            assert len(refreshed) == 1
            assert refreshed[0]["Ticker"] == "MSFT"
            assert len(helper.bulk_congress_trading_df) == 1

    def test_filter_disclosures_and_calculate_portfolio(self, tmp_path):
        helper = QuiverHelper(MagicMock(), api_token="tok", cache_path=tmp_path / "p.csv")

        with pytest.raises(ValueError, match="datetime.date"):
            helper.filter_disclosures_as_of([], "2026-01-01")
        with pytest.raises(ValueError, match="datetime.date"):
            helper.calculate_portfolio([], "2026-01-01")

        txns = [
            # Valid purchase disclosed before as_of
            {"Ticker": "NVDA", "ReportDate": "2026-01-10", "TransactionDate": "2026-01-05", "Transaction": "Purchase", "Amount": "1000"},
            # Partial sale on NVDA
            {"Ticker": "NVDA", "DisclosureDate": "2026-01-15Z", "TransactionDate": "2026-01-12", "Transaction": "Sale", "Amount": "300"},
            # Exact-zero net ticker (filtered out)
            {"Ticker": "AMD", "ReportDate": "2026-01-10", "TransactionDate": "2026-01-05", "Transaction": "Purchase", "Amount": "500"},
            {"Ticker": "AMD", "ReportDate": "2026-01-12", "TransactionDate": "2026-01-06", "Transaction": "Sale", "Amount": "500"},
            # Unknown action type (neither Purchase nor Sale)
            {"Ticker": "INTC", "ReportDate": "2026-01-10", "TransactionDate": "2026-01-05", "Transaction": "Exchange", "Amount": "200"},
            # Missing report date -> skipped
            {"Ticker": "META", "TransactionDate": "2026-01-05", "Transaction": "Purchase", "Amount": "500"},
            # Invalid report date string -> skipped
            {"Ticker": "GOOG", "ReportDate": "not-a-date", "TransactionDate": "2026-01-05", "Transaction": "Purchase", "Amount": "500"},
            # Disclosed after as_of_date -> excluded
            {"Ticker": "TSLA", "ReportDate": "2026-02-01", "TransactionDate": "2026-01-05", "Transaction": "Purchase", "Amount": "900"},
            # Disclosed on time but TransactionDate after as_of_date -> excluded
            {"Ticker": "AMZN", "ReportDate": "2026-01-10", "TransactionDate": "2026-02-01", "Transaction": "Purchase", "Amount": "900"},
        ]
        # Note: DisclosureDate with bare "2026-01-15Z" is not valid ISO without time on 3.11 if Z lacks T,
        # so let's also include a proper ISO timestamp with Z
        txns[1]["DisclosureDate"] = "2026-01-15T00:00:00Z"

        portfolio = helper.calculate_portfolio(txns, datetime.date(2026, 1, 20))
        assert portfolio == {"NVDA": 700.0}


# ===========================================================================
# 4. CommunityClient
# ===========================================================================


class TestCommunityClient:
    def test_init_validation_and_url_rules(self):
        with pytest.raises(ValueError, match="API key"):
            CommunityClient(api_key="")
        with pytest.raises(ValueError, match="API key"):
            CommunityClient(api_key=123)  # type: ignore[arg-type]

        with pytest.raises(ValueError, match="HTTPS"):
            CommunityClient(api_key="k", api_url="http://api.botspot.trade")
        with pytest.raises(ValueError, match="HTTPS"):
            CommunityClient(api_key="k", api_url="ftp://api.botspot.trade")

        c_https = CommunityClient(api_key="k", api_url="https://api.botspot.trade/")
        assert c_https._api_url == "https://api.botspot.trade"
        assert CommunityClient(api_key="k", api_url="http://localhost:3000/")._api_url == "http://localhost:3000"
        assert CommunityClient(api_key="k", api_url="http://127.0.0.1:8000")._api_url == "http://127.0.0.1:8000"

    def test_post_payload_optional_fields_request_id_and_errors(self):
        client = CommunityClient(api_key="scoped-key", api_url="https://api.botspot.trade/")

        # Invalid bodies
        with pytest.raises(ValueError, match="body"):
            client.post("   ")
        with pytest.raises(ValueError, match="body"):
            client.post(None)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="body"):
            client.post("a" * 100_001)

        # Invalid request_id forms: non-string, malformed, and non-canonical UUID (no dashes)
        with pytest.raises(ValueError, match="request_id"):
            client.post("valid", request_id=123)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="request_id"):
            client.post("valid", request_id=uuid4())  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="request_id"):
            client.post("valid", request_id=uuid4().hex)

        # Uppercase canonical UUID is accepted and normalized to lowercase, with all optional fields
        req_id_upper = str(uuid4()).upper()
        resp = MagicMock()
        resp.json.return_value = {"post": {"id": "p-99", "body": "hello"}}
        with patch("lumibot.components.community.requests.post", return_value=resp) as mock_post:
            out = client.post(
                "hello",
                marketplace_listing_id="ml-1",
                publication_id="pub-2",
                parent_post_id="par-3",
                verified_trade_source={"deploymentId": "dep-4"},
                request_id=req_id_upper,
            )
            assert out == {"id": "p-99", "body": "hello"}
            assert mock_post.call_args.args[0] == "https://api.botspot.trade/community/agent/posts"
            sent = mock_post.call_args.kwargs["json"]
            assert sent == {
                "body": "hello",
                "requestId": req_id_upper.lower(),
                "marketplaceListingId": "ml-1",
                "publicationId": "pub-2",
                "parentPostId": "par-3",
                "verifiedTradeSource": {"deploymentId": "dep-4"},
            }

        # HTTP status error propagates via raise_for_status
        bad_resp = MagicMock()
        bad_resp.raise_for_status.side_effect = requests.exceptions.HTTPError("401")
        with patch("lumibot.components.community.requests.post", return_value=bad_resp):
            with pytest.raises(requests.exceptions.HTTPError, match="401"):
                client.post("hello")


# ===========================================================================
# 5. ConfigsHelper
# ===========================================================================


class TestConfigsHelper:
    def test_init_from_argv_dir_cwd_fallback_and_not_found(self, tmp_path, monkeypatch):
        # 1. Found relative to sys.argv[0]
        script_dir = tmp_path / "proj_a"
        cfg_dir = script_dir / "nested" / "my_cfgs"
        cfg_dir.mkdir(parents=True)
        script_path = script_dir / "runner.py"
        script_path.write_text("# runner\n")

        monkeypatch.setattr(sys, "argv", [str(script_path)])
        helper = ConfigsHelper(configs_folder="my_cfgs")
        assert os.path.realpath(helper.configs_dir) == os.path.realpath(str(cfg_dir))

        # 2. Not under sys.argv[0], falls back to os.getcwd()
        empty_script_dir = tmp_path / "empty_script"
        empty_script_dir.mkdir()
        empty_script = empty_script_dir / "runner.py"
        empty_script.write_text("# empty\n")

        cwd_root = tmp_path / "cwd_root"
        cwd_cfg_dir = cwd_root / "my_cfgs"
        cwd_cfg_dir.mkdir(parents=True)

        monkeypatch.setattr(sys, "argv", [str(empty_script)])
        monkeypatch.chdir(cwd_root)
        helper_cwd = ConfigsHelper(configs_folder="my_cfgs")
        assert os.path.realpath(helper_cwd.configs_dir) == os.path.realpath(str(cwd_cfg_dir))

        # 3. Not found anywhere -> FileNotFoundError
        with pytest.raises(FileNotFoundError, match="nonexistent_folder_xyz"):
            ConfigsHelper(configs_folder="nonexistent_folder_xyz")

    def test_load_config_valid_missing_broken_and_no_parameters(self, tmp_path, monkeypatch):
        root = tmp_path / "cfg_proj"
        cfg_dir = root / "configurations"
        cfg_dir.mkdir(parents=True)
        script_file = root / "run.py"
        script_file.write_text("")

        (cfg_dir / "good_cfg.py").write_text("parameters = {'alpha': 1, 'beta': 'two'}\n")
        (cfg_dir / "broken_cfg.py").write_text("raise RuntimeError('broken config')\n")
        (cfg_dir / "no_params_cfg.py").write_text("other = 123\n")

        monkeypatch.setattr(sys, "argv", [str(script_file)])
        helper = ConfigsHelper(configs_folder="configurations")

        assert helper.load_config("good_cfg") == {"alpha": 1, "beta": "two"}

        with pytest.raises(FileNotFoundError, match="does not exist"):
            helper.load_config("does_not_exist")

        with pytest.raises(ImportError, match="Error loading configuration file"):
            helper.load_config("broken_cfg")

        with pytest.raises(AttributeError, match="does not have a parameters attribute"):
            helper.load_config("no_params_cfg")


# ===========================================================================
# 6. DriftRebalancerLogic, DriftCalculationLogic, DriftOrderLogic
# ===========================================================================


def _make_drift_strategy(
    positions=None,
    prices=None,
    portfolio_value=10000.0,
    cash=5000.0,
    is_backtesting=True,
    buy_trading_fees=None,
    quote_asset=None,
):
    strategy = MagicMock()
    strategy.logger = MagicMock()
    strategy.quote_asset = quote_asset if quote_asset is not None else Asset(symbol="USD", asset_type="forex")
    strategy.is_backtesting = is_backtesting
    strategy.cash = cash
    strategy.buy_trading_fees = buy_trading_fees if buy_trading_fees is not None else []
    strategy.get_positions.return_value = positions or []
    strategy.get_portfolio_value.return_value = portfolio_value
    strategy.update_broker_balances = MagicMock()

    price_map = prices or {}

    def _get_last_price(asset, quote=None):
        key = asset.symbol if isinstance(asset, Asset) else asset
        return price_map.get(key, 100.0)

    strategy.get_last_price.side_effect = _get_last_price
    strategy.submitted_orders = []

    def _create_order(**kwargs):
        return SimpleNamespace(**kwargs)

    def _submit_order(order):
        strategy.submitted_orders.append(order)
        return order

    strategy.create_order.side_effect = _create_order
    strategy.submit_order.side_effect = _submit_order
    return strategy


class TestDriftRebalancerLogic:
    def test_lazy_module_and_prettify_cache_and_get_last_price_or_raise(self, monkeypatch):
        lazy = drift_mod._LazyModule("math")
        assert lazy.sqrt(9) == 3.0
        assert lazy._load().__name__ == "math"

        monkeypatch.setattr(drift_mod, "_PRETTIFY_DATAFRAME_WITH_DECIMALS", None)
        sample_df = pd.DataFrame({"a": [Decimal("1.23")]})
        out1 = drift_mod._prettify_dataframe_with_decimals(df=sample_df)
        out2 = drift_mod._prettify_dataframe_with_decimals(df=sample_df)
        assert isinstance(out1, str) and out1 == out2

        strat = _make_drift_strategy(prices={"AAPL": 150.25})
        aapl = Asset(symbol="AAPL", asset_type="stock")
        assert get_last_price_or_raise(strat, aapl, strat.quote_asset) == Decimal("150.25")

        strat.get_last_price.side_effect = lambda a, q: None
        with pytest.raises(ValueError, match="could not get_last_price"):
            get_last_price_or_raise(strat, aapl, strat.quote_asset)

        strat.get_last_price.side_effect = RuntimeError("feed offline")
        with pytest.raises(RuntimeError, match="feed offline"):
            get_last_price_or_raise(strat, aapl, strat.quote_asset)

    def test_calculation_logic_positions_options_quote_and_all_drift_branches(self):
        aapl = Asset(symbol="AAPL", asset_type="stock")
        msft = Asset(symbol="MSFT", asset_type="stock")
        tsla = Asset(symbol="TSLA", asset_type="stock")
        spy_opt = Asset(
            symbol="SPY",
            asset_type=Asset.AssetType.OPTION,
            expiration=datetime.date(2026, 6, 19),
            strike=500.0,
            right="call",
            multiplier=50,
        )
        usd = Asset(symbol="USD", asset_type="forex")
        extra_short = Asset(symbol="NVDA", asset_type="stock")

        positions = [
            SimpleNamespace(symbol="USD", asset=usd, quantity=2000),
            SimpleNamespace(symbol="AAPL", asset=aapl, quantity=30),       # 30 * 100 = 3000
            SimpleNamespace(symbol="SPY", asset=spy_opt, quantity=2),       # 2 * 10 * 50 = 1000
            SimpleNamespace(symbol="NVDA", asset=extra_short, quantity=-10), # -10 * 100 = -1000 (not in weights -> cover)
        ]
        strat = _make_drift_strategy(
            positions=positions,
            prices={"AAPL": 100.0, "SPY": 10.0, "NVDA": 100.0},
            portfolio_value=10000.0,
        )

        # 1. Absolute drift with all weights < threshold logs info
        calc_small = DriftCalculationLogic(strategy=strat, drift_type=DriftType.ABSOLUTE, drift_threshold=Decimal("0.5"))
        df_small = calc_small.calculate([{"base_asset": aapl, "weight": Decimal("0.1")}])
        assert any("All target weights are less than the drift_threshold" in str(c) for c in strat.logger.info.call_args_list)
        # Verify option contract notional scaled by adjusted multiplier (2 * 10 * 50 = 1000)
        spy_row = df_small[df_small["symbol"] == "SPY"].iloc[0]
        assert spy_row["current_value"] == Decimal("1000.0")
        assert spy_row["drift"] == Decimal("-1")
        # Short position not in target weights -> cover (+1)
        nvda_row = df_small[df_small["symbol"] == "NVDA"].iloc[0]
        assert nvda_row["drift"] == Decimal("1")
        # Quote asset -> drift 0
        usd_row = df_small[df_small["symbol"] == "USD"].iloc[0]
        assert usd_row["drift"] == Decimal("0")

        # 2. All zero-quantity target branches (+1, -1 exact, -0.3 partial short, 0/0)
        strat_empty = _make_drift_strategy(positions=[], portfolio_value=10000.0)
        calc = DriftCalculationLogic(strategy=strat_empty, drift_type=DriftType.ABSOLUTE, drift_threshold=Decimal("0.05"))
        df_zero = calc.calculate(
            [
                {"base_asset": aapl, "weight": Decimal("0")},
                {"base_asset": msft, "weight": Decimal("0.5")},
                {"base_asset": tsla, "weight": Decimal("-1")},
                {"base_asset": extra_short, "weight": Decimal("-0.25")},
            ]
        )
        drifts = dict(zip(df_zero["symbol"], df_zero["drift"]))
        assert drifts == {
            "AAPL": Decimal("0"),
            "MSFT": Decimal("1"),
            "TSLA": Decimal("-1"),
            "NVDA": Decimal("-1"),
        }

        # 3. Relative drift (positive & negative target weights) + zero portfolio_value guard
        strat_rel = _make_drift_strategy(
            positions=[
                SimpleNamespace(symbol="AAPL", asset=aapl, quantity=25),
                SimpleNamespace(symbol="TSLA", asset=tsla, quantity=-15),
            ],
            prices={"AAPL": 100.0, "TSLA": 100.0},
            portfolio_value=10000.0,
        )
        calc_rel = DriftCalculationLogic(strategy=strat_rel, drift_type=DriftType.RELATIVE, drift_threshold=Decimal("0.05"))
        df_rel = calc_rel.calculate(
            [
                {"base_asset": aapl, "weight": Decimal("0.20")},
                {"base_asset": tsla, "weight": Decimal("-0.20")},
            ]
        )
        rel_drifts = dict(zip(df_rel["symbol"], df_rel["drift"]))
        assert rel_drifts["AAPL"] == Decimal("-0.25")
        assert rel_drifts["TSLA"] == Decimal("-0.25")

        # Zero portfolio value -> current_weight = 0
        strat_rel.get_portfolio_value.return_value = 0.0
        df_zero_val = calc_rel.calculate([{"base_asset": aapl, "weight": Decimal("0.20")}])
        assert (df_zero_val["current_weight"] == Decimal("0")).all()

        # Invalid drift_type raises ValueError
        calc_bad = DriftCalculationLogic(strategy=strat_rel, drift_type="bogus")  # type: ignore[arg-type]
        strat_rel.get_portfolio_value.return_value = 10000.0
        with pytest.raises(ValueError, match="Invalid drift_type"):
            calc_bad.calculate([{"base_asset": aapl, "weight": Decimal("0.20")}])

    def test_order_logic_init_validation_and_none_df_errors(self):
        strat = _make_drift_strategy()

        with pytest.raises(ValueError, match="acceptable_slippage"):
            DriftOrderLogic(strategy=strat, drift_threshold=Decimal("0.05"), acceptable_slippage=Decimal("0.05"))

        with pytest.raises(ValueError, match="drift_threshold"):
            DriftOrderLogic(strategy=strat, drift_threshold=Decimal("1.0"), acceptable_slippage=Decimal("0.005"))

        with pytest.raises(ValueError, match="Invalid order_type"):
            DriftOrderLogic(strategy=strat, order_type=Order.OrderType.STOP)

        logic = DriftOrderLogic(strategy=strat)
        with pytest.raises(ValueError, match="DataFrame"):
            logic.rebalance(None)
        with pytest.raises(ValueError, match="DataFrame"):
            logic._rebalance(None)

    def test_limit_price_cash_place_order_and_fee_adjustments(self):
        strat = _make_drift_strategy(cash=1234.567)
        strat.quote_asset = None  # Tests fallback to USD forex asset

        logic_limit = DriftOrderLogic(
            strategy=strat,
            acceptable_slippage=Decimal("0.005"),
            order_type=Order.OrderType.LIMIT,
        )
        logic_market = DriftOrderLogic(
            strategy=strat,
            acceptable_slippage=Decimal("0.005"),
            order_type=Order.OrderType.MARKET,
        )

        stock = Asset(symbol="AAPL", asset_type="stock")
        crypto = Asset(symbol="BTC", asset_type=Asset.AssetType.CRYPTO)
        option = Asset(
            symbol="SPY",
            asset_type=Asset.AssetType.OPTION,
            expiration=datetime.date(2026, 6, 19),
            strike=500.0,
            right="call",
        )

        # Crypto keeps full precision
        assert logic_limit.calculate_limit_price(last_price=Decimal("100.1234"), side="buy", asset=crypto) == Decimal("100.1234") * Decimal("1.005")
        assert logic_limit.calculate_limit_price(last_price=Decimal("100.1234"), side="sell", asset=crypto) == Decimal("100.1234") * Decimal("0.995")
        # Option rounds buy down / sell up to cent
        assert logic_limit.calculate_limit_price(last_price=Decimal("3.333"), side="buy", asset=option) == Decimal("3.34")
        assert logic_limit.calculate_limit_price(last_price=Decimal("3.333"), side="sell", asset=option) == Decimal("3.32")
        # Stock rounds buy down / sell up to cent
        assert logic_limit.calculate_limit_price(last_price=Decimal("10.005"), side="buy", asset=stock) == Decimal("10.05")
        assert logic_limit.calculate_limit_price(last_price=Decimal("10.005"), side="sell", asset=stock) == Decimal("9.96")

        # Cash position quantized down to cents
        assert logic_limit.get_current_cash_position() == Decimal("1234.56")
        strat.update_broker_balances.assert_called_once_with(force_update=True)

        # LIMIT order includes limit_price; MARKET omits limit_price
        o_lim = logic_limit.place_order(stock, Decimal("5"), Decimal("100.50"), "buy")
        assert o_lim.limit_price == 100.5
        assert o_lim.quote.symbol == "USD"

        o_mkt = logic_market.place_order(stock, Decimal("5"), Decimal("100.50"), "sell")
        assert not hasattr(o_mkt, "limit_price")

        # Trading fees & adjust_quantity_for_fees (single TradingFee, list, affordable, reduced, clamped to 0, sell)
        fee = TradingFee(flat_fee=Decimal("5.00"), percent_fee=Decimal("0.01"))
        assert logic_limit.calculate_trading_costs(Decimal("10"), Decimal("100"), fee) == Decimal("15.00")
        assert logic_limit.calculate_trading_costs(Decimal("10"), Decimal("100"), [fee, fee]) == Decimal("30.00")

        # Affordable
        assert logic_limit.adjust_quantity_for_fees(Decimal("5"), Decimal("100"), "buy", fee, Decimal("1000")) == Decimal("5")
        # Needs reduction
        reduced = logic_limit.adjust_quantity_for_fees(Decimal("10"), Decimal("100"), "buy", fee, Decimal("500"))
        assert reduced == (Decimal("500") - Decimal("15.00")) / Decimal("100")
        # Buying power smaller than fees -> clamped to 0
        assert logic_limit.adjust_quantity_for_fees(Decimal("10"), Decimal("100"), "buy", fee, Decimal("5")) == Decimal("0")
        # Sell side unchanged
        assert logic_limit.adjust_quantity_for_fees(Decimal("10"), Decimal("100"), "sell", [fee], Decimal("10")) == Decimal("10")

    def test_rebalance_full_workflow_stocks_options_shorting_fractional_and_guards(self, monkeypatch):
        sleep_calls = []
        monkeypatch.setattr(drift_mod.time, "sleep", lambda s: sleep_calls.append(s))

        aapl = Asset(symbol="AAPL", asset_type="stock")
        msft = Asset(symbol="MSFT", asset_type="stock")
        tsla = Asset(symbol="TSLA", asset_type="stock")
        nvda = Asset(symbol="NVDA", asset_type="stock")
        amd = Asset(symbol="AMD", asset_type="stock")
        opt_sell = Asset(
            symbol="SPYC",
            asset_type=Asset.AssetType.OPTION,
            expiration=datetime.date(2026, 6, 19),
            strike=500.0,
            right="call",
        )
        opt_buy = Asset(
            symbol="QQQC",
            asset_type=Asset.AssetType.OPTION,
            expiration=datetime.date(2026, 6, 19),
            strike=400.0,
            right="call",
        )

        # 1. Rebalance NOT needed when all drifts <= threshold (also exercise facade.calculate)
        strat_idle = _make_drift_strategy(
            positions=[SimpleNamespace(symbol="AAPL", asset=aapl, quantity=50)],
            prices={"AAPL": 100.0},
            portfolio_value=10000.0,
            is_backtesting=True,
        )
        facade_idle = DriftRebalancerLogic(strategy=strat_idle, drift_threshold=Decimal("0.10"))
        df_idle = facade_idle.calculate([{"base_asset": aapl, "weight": Decimal("0.55")}])
        assert df_idle.loc[df_idle["symbol"] == "AAPL", "drift"].iloc[0] == Decimal("0.05")
        assert facade_idle.rebalance(df_idle) is False
        assert strat_idle.submitted_orders == []

        # 2. Live mode (is_backtesting=False) exercises sleep + sells + shorting + cover + options + only_rebalance_drifted_assets
        strat = _make_drift_strategy(
            prices={
                "AAPL": 100.0,
                "MSFT": 100.0,
                "TSLA": 100.0,
                "NVDA": 100.0,
                "AMD": 100.0,
                "SPYC": 2.0,
                "QQQC": 2.0,
            },
            cash=5000.0,
            is_backtesting=False,
        )
        facade = DriftRebalancerLogic(
            strategy=strat,
            drift_threshold=Decimal("0.05"),
            fill_sleeptime=3,
            acceptable_slippage=Decimal("0.005"),
            shorting=True,
            fractional_shares=False,
            only_rebalance_drifted_assets=True,
        )
        df = pd.DataFrame(
            [
                # drift == -1, long exit
                {"symbol": "AAPL", "base_asset": aapl, "is_quote_asset": False, "current_quantity": Decimal("5"), "current_value": Decimal("500"), "current_weight": Decimal("0.10"), "target_weight": Decimal("0"), "target_value": Decimal("0"), "drift": Decimal("-1")},
                # drift == -1, create new whole-share short
                {"symbol": "TSLA", "base_asset": tsla, "is_quote_asset": False, "current_quantity": Decimal("0"), "current_value": Decimal("0"), "current_weight": Decimal("0"), "target_weight": Decimal("-0.20"), "target_value": Decimal("-500"), "drift": Decimal("-1")},
                # drift < 0 below threshold -> skipped by only_rebalance_drifted_assets
                {"symbol": "AMD", "base_asset": amd, "is_quote_asset": False, "current_quantity": Decimal("10"), "current_value": Decimal("1000"), "current_weight": Decimal("0.20"), "target_weight": Decimal("0.18"), "target_value": Decimal("900"), "drift": Decimal("-0.02")},
                # drift < 0 option trim (sell 2 contracts)
                {"symbol": "SPYC", "base_asset": opt_sell, "is_quote_asset": False, "current_quantity": Decimal("5"), "current_value": Decimal("1000"), "current_weight": Decimal("0.20"), "target_weight": Decimal("0.10"), "target_value": Decimal("500"), "drift": Decimal("-0.10")},
                # drift == 1, cover short
                {"symbol": "NVDA", "base_asset": nvda, "is_quote_asset": False, "current_quantity": Decimal("-4"), "current_value": Decimal("-400"), "current_weight": Decimal("-0.08"), "target_weight": Decimal("0"), "target_value": Decimal("0"), "drift": Decimal("1")},
                # drift > 0 below threshold -> skipped by only_rebalance_drifted_assets
                {"symbol": "MSFT", "base_asset": msft, "is_quote_asset": False, "current_quantity": Decimal("10"), "current_value": Decimal("1000"), "current_weight": Decimal("0.20"), "target_weight": Decimal("0.22"), "target_value": Decimal("1100"), "drift": Decimal("0.02")},
                # drift > 0 option buy
                {"symbol": "QQQC", "base_asset": opt_buy, "is_quote_asset": False, "current_quantity": Decimal("0"), "current_value": Decimal("0"), "current_weight": Decimal("0"), "target_weight": Decimal("0.20"), "target_value": Decimal("1000"), "drift": Decimal("0.20")},
            ]
        )
        assert facade.rebalance(df) is True
        assert sleep_calls == [3]
        submitted_by_sym = {(o.asset.symbol, o.side): o.quantity for o in strat.submitted_orders}
        assert submitted_by_sym[("AAPL", "sell")] == Decimal("5")
        assert submitted_by_sym[("TSLA", "sell")] == Decimal("5")
        assert submitted_by_sym[("SPYC", "sell")] == Decimal("2")
        assert submitted_by_sym[("NVDA", "buy")] == Decimal("4")
        assert submitted_by_sym[("QQQC", "buy")] == Decimal("4")
        assert ("AMD", "sell") not in submitted_by_sym
        assert ("MSFT", "buy") not in submitted_by_sym

        # 3. Fractional shares mode: new short + partial stock sell + fractional stock buy
        strat_frac = _make_drift_strategy(
            prices={"AAPL": 100.0, "MSFT": 100.0, "TSLA": 100.0},
            cash=1000.0,
            is_backtesting=True,
        )
        logic_frac = DriftOrderLogic(
            strategy=strat_frac,
            drift_threshold=Decimal("0.05"),
            shorting=True,
            fractional_shares=True,
        )
        df_frac = pd.DataFrame(
            [
                {"symbol": "TSLA", "base_asset": tsla, "is_quote_asset": False, "current_quantity": Decimal("0"), "current_value": Decimal("0"), "current_weight": Decimal("0"), "target_weight": Decimal("-0.10"), "target_value": Decimal("-250"), "drift": Decimal("-1")},
                {"symbol": "AAPL", "base_asset": aapl, "is_quote_asset": False, "current_quantity": Decimal("10"), "current_value": Decimal("1000"), "current_weight": Decimal("0.50"), "target_weight": Decimal("0.35"), "target_value": Decimal("700"), "drift": Decimal("-0.15")},
                {"symbol": "MSFT", "base_asset": msft, "is_quote_asset": False, "current_quantity": Decimal("0"), "current_value": Decimal("0"), "current_weight": Decimal("0"), "target_weight": Decimal("0.20"), "target_value": Decimal("400"), "drift": Decimal("0.20")},
            ]
        )
        assert logic_frac.rebalance(df_frac) is True
        frac_orders = {(o.asset.symbol, o.side): o.quantity for o in strat_frac.submitted_orders}
        assert frac_orders[("TSLA", "sell")] > Decimal("2")
        assert frac_orders[("AAPL", "sell")] > Decimal("3")
        assert frac_orders[("MSFT", "buy")] > Decimal("3")

        # 4. Non-shorting edge cases: drift=-1 with qty=0 skips; drift<0 whole share trim;
        #    drift>0 with cash=0 skips; actual_cost > cash_position guard skips & logs error
        strat_guard = _make_drift_strategy(
            prices={"AAPL": 100.0, "MSFT": 100.0, "TSLA": 100.0, "QQQC": 5.0},
            cash=50.0,
            is_backtesting=True,
        )
        logic_guard = DriftOrderLogic(
            strategy=strat_guard,
            drift_threshold=Decimal("0.05"),
            shorting=False,
            fractional_shares=False,
        )
        df_guard = pd.DataFrame(
            [
                # drift == -1, qty == 0, shorting=False -> no sell
                {"symbol": "TSLA", "base_asset": tsla, "is_quote_asset": False, "current_quantity": Decimal("0"), "current_value": Decimal("0"), "current_weight": Decimal("0"), "target_weight": Decimal("-0.20"), "target_value": Decimal("-200"), "drift": Decimal("-1")},
                # drift < 0, whole share trim where qty >= current_quantity and shorting=False -> skipped
                {"symbol": "AAPL", "base_asset": aapl, "is_quote_asset": False, "current_quantity": Decimal("1"), "current_value": Decimal("100"), "current_weight": Decimal("0.20"), "target_weight": Decimal("-0.10"), "target_value": Decimal("-50"), "drift": Decimal("-0.30")},
                # drift > 0, whole stock buy with only $50 cash for $100 stock -> qty == 0 -> skipped
                {"symbol": "MSFT", "base_asset": msft, "is_quote_asset": False, "current_quantity": Decimal("0"), "current_value": Decimal("0"), "current_weight": Decimal("0"), "target_weight": Decimal("0.30"), "target_value": Decimal("300"), "drift": Decimal("0.30")},
            ]
        )
        assert logic_guard.rebalance(df_guard) is True
        assert strat_guard.submitted_orders == []

        # Defensive actual_cost > cash_position guard for both stock and option
        strat_over = _make_drift_strategy(prices={"MSFT": 100.0, "QQQC": 5.0}, cash=50.0, is_backtesting=True)
        logic_over = DriftOrderLogic(strategy=strat_over, drift_threshold=Decimal("0.05"), shorting=False)
        df_over = pd.DataFrame(
            [
                {"symbol": "MSFT", "base_asset": msft, "is_quote_asset": False, "current_quantity": Decimal("0"), "current_value": Decimal("0"), "current_weight": Decimal("0"), "target_weight": Decimal("0.50"), "target_value": Decimal("500"), "drift": Decimal("0.50")},
                {"symbol": "QQQC", "base_asset": opt_buy, "is_quote_asset": False, "current_quantity": Decimal("0"), "current_value": Decimal("0"), "current_weight": Decimal("0"), "target_weight": Decimal("0.50"), "target_value": Decimal("500"), "drift": Decimal("0.50")},
            ]
        )
        with patch.object(logic_over, "adjust_quantity_for_fees", return_value=Decimal("5")):
            assert logic_over.rebalance(df_over) is True
        assert strat_over.submitted_orders == []
        assert strat_over.logger.error.call_count == 2
