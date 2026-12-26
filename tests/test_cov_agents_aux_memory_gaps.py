"""Offline regression cases for agent helpers and memory persistence."""

import io
import json
import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from enum import Enum
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock
from uuid import UUID

import httpx
import pandas as pd
import pytest

from lumibot.components.agents import (
    asset_resolution,
    attention,
    botspot_hint,
    duckdb_tools,
    model_aliases,
    rules,
    schemas,
    skills,
    tools,
)
from lumibot.components.agents import chatgpt_auth as auth
from lumibot.components.agents import pit_tool_cache as pit
from lumibot.components.agents import replay_cache as replay
from lumibot.components.agents import structured_output as output
from lumibot.components.agents import tool_executor as executor
from lumibot.components.memory import store


@pytest.mark.parametrize("schema,error", [(None, ValueError), ({}, ValueError), ([], TypeError)])
def test_invalid_output_schema(schema, error):
    with pytest.raises(error):
        output.normalize_output_schema(schema)


@pytest.mark.parametrize(
    "text,reason",
    [
        ("", "no final answer"),
        ("nothing [broken", "no JSON value"),
        ("{}", "missing required"),
        ('{"prices":[true]}', "prices[0] should be number"),
        ('{"prices":[2],"size":true}', "should be integer"),
        ('{"prices":[],"label":1}', "should be one of"),
        ('{"prices":[],"mode":"bad"}', "must be one of"),
        ('prefix {broken} then {"prices":[2.5],"size":1,"label":null} trailing text', None),
    ],
)
def test_structured_output_without_jsonschema(monkeypatch, text, reason):
    monkeypatch.setitem(sys.modules, "jsonschema", None)
    schema = {
        "type": "object",
        "required": ["prices"],
        "properties": {
            "prices": {"type": "array", "items": {"type": "number"}},
            "size": {"type": "integer"},
            "label": {"type": ["string", "null"]},
            "mode": {"enum": ["good"]},
        },
    }
    parsed, error = output.parse_structured_output(text, schema, None)
    if reason:
        assert parsed is None and reason in error
    else:
        assert error is None and parsed == {"prices": [2.5], "size": 1, "label": None}


def test_invalid_model_answer_is_bounded():
    class Answer:
        @staticmethod
        def model_validate(value):
            raise ValueError("x" * 1000)

    parsed, error = output.parse_structured_output("{}", {}, Answer)
    assert parsed is None and "Answer" in error and len(error) == 800


RULE = {"id": "risk", "status": "active", "interpretation": "Limit exposure."}


@pytest.mark.parametrize(
    "document,reason",
    [
        ([], "JSON object"),
        ({"version": True}, "number"),
        ({"version": 1, "audit": {}}, "audit"),
        ({"version": 1, "rules": {}}, "array"),
    ],
)
def test_invalid_ledger_shape(document, reason):
    with pytest.raises(rules.StrategyRulesError, match=reason):
        rules.validate_rules_document(document)


@pytest.mark.parametrize(
    "entries,reason",
    [
        ([None], "must be an object"),
        ([{}], "id must"),
        ([RULE, RULE], "duplicates"),
        ([dict(RULE, status="open")], "status"),
        ([dict(RULE, interpretation=" ")], "interpretation"),
        ([dict(RULE, title="")], "title"),
        ([dict(RULE, raw_quote=42)], "raw_quote"),
        ([dict(RULE, notes=[{"tags": ["ok"]}, {"Check": True}])], "Check"),
    ],
)
def test_invalid_rule_fields(entries, reason):
    with pytest.raises(rules.StrategyRulesError, match=reason):
        rules.validate_rules_document({"version": 1, "rules": entries})


def test_missing_unreadable_and_malformed_rules(tmp_path, monkeypatch):
    assert rules.load_strategy_rules(object()).source == "missing"
    with pytest.raises(rules.StrategyRulesError, match="expected a file"):
        rules.load_strategy_rules(None, tmp_path)
    path = tmp_path / "rules.json"
    path.write_bytes(b"\xff")
    with pytest.raises(rules.StrategyRulesError, match="UTF-8"):
        rules.load_strategy_rules(None, path)
    monkeypatch.setattr(Path, "read_bytes", Mock(side_effect=PermissionError))
    with pytest.raises(rules.StrategyRulesError, match="Could not read"):
        rules.load_strategy_rules(None, path)


@pytest.mark.parametrize(
    "params,reason",
    [
        ({}, "expose"),
        ({"allowed_tools": ["read"], "transport": "stdio"}, "command"),
        ({"allowed_tools": ["read"]}, "url"),
        ({"allowed_tools": ["read"], "transport": "file"}, "Unsupported"),
        (
            {
                "allowed_tools": ["read"],
                "url": "https://example.test",
                "auth_token_refresh_url": "https://example.test/token",
            },
            "authenticated",
        ),
    ],
)
def test_mcp_configuration_errors(params, reason):
    with pytest.raises(ValueError, match=reason):
        schemas.MCPServer(name="demo", **params)


def test_result_text_and_warning_filtering():
    events = [
        schemas.AgentTraceEvent(kind, text)
        for kind, text in [
            ("text", " first"),
            ("tool_call", "ignored"),
            ("text", ""),
            ("text", "last "),
        ]
    ]
    result = schemas.AgentRunResult(None, "demo", events, warnings=[None, {}, {"message": " note "}])
    assert result.text == "first\nlast"
    assert result.warning_messages == ["note"]


def test_callable_source_fallback(monkeypatch):
    def report(self, symbol: str, limit=2):
        return symbol

    monkeypatch.setattr(tools.inspect, "getsource", Mock(side_effect=OSError))
    decorated = tools.agent_tool(name="demo")(report)
    assert tools.is_agent_tool(decorated)
    description = tools.bind_callable_tool(decorated).description
    assert "symbol (str)" in description and "default=2" in description and "self" not in description
    assert tools._build_description(lambda: None, "empty") == "empty"
    monkeypatch.setattr(tools.inspect, "signature", Mock(side_effect=ValueError))
    assert tools._build_description(report, "fallback") == "fallback"


def test_stripped_source_and_warning(monkeypatch):
    monkeypatch.setattr(tools, "_SOURCE_WARNING_THRESHOLD", 1)
    logger = Mock()
    monkeypatch.setattr(tools, "logger", logger)
    monkeypatch.setattr(
        tools.inspect,
        "getsource",
        Mock(
            side_effect=[
                "@agent_tool(\n)\ndef report(self):\n    return 1",
                "@decorator",
            ]
        ),
    )
    assert tools._get_clean_source(len) == "def report():\n    return 1"
    logger.warning.assert_called_once()
    assert tools._get_clean_source(len) is None


def test_scoped_skills_and_custom_loader(monkeypatch, tmp_path):
    names = skills.relevant_builtin_skill_names(
        bound_tool_names={"prediction_quote", "options_chain"},
        exclude_tool_groups={"indicators"},
        allow_network=True,
    )
    assert {"options-trading", "prediction-markets", "web-documents"} <= set(names)
    assert "indicators-and-signals" not in names
    assert skills.scoped_skill_loading_instruction() == skills.BUILTIN_SKILL_LOADING_INSTRUCTION
    monkeypatch.setitem(sys.modules, "google.adk.skills", SimpleNamespace(load_skill_from_dir=lambda path: path.name))
    monkeypatch.setitem(sys.modules, "google.adk.tools.skill_toolset", SimpleNamespace(SkillToolset=SimpleNamespace))
    monkeypatch.setattr(skills, "builtin_skill_directories", lambda: (tmp_path,))
    with pytest.raises(RuntimeError, match="missing SKILL"):
        skills.load_builtin_skills.__wrapped__()
    with pytest.raises(RuntimeError, match="missing SKILL"):
        skills.load_skills_from_dirs((tmp_path,))
    (tmp_path / "SKILL.md").write_text("sample")
    loaded = skills.build_skill_toolset(skill_dirs=[tmp_path], include_builtin=False)
    assert loaded.skills == [tmp_path.name]


def test_missing_adk_dependencies(monkeypatch):
    monkeypatch.setitem(sys.modules, "google.adk.skills", None)
    monkeypatch.setitem(sys.modules, "google.adk.tools.skill_toolset", None)
    for loader in [
        skills.load_builtin_skills.__wrapped__,
        skills.build_builtin_skill_toolset,
        skills.build_skill_toolset,
        lambda: skills.load_skills_from_dirs(()),
    ]:
        with pytest.raises(RuntimeError, match="google-adk"):
            loader()


def test_serial_execution_and_disabled_parallelism(monkeypatch):
    monkeypatch.setenv("LUMIBOT_AGENT_TOOL_MAX_WORKERS", "bad")
    assert executor.resolve_tool_max_workers() == executor.DEFAULT_TOOL_MAX_WORKERS
    assert not executor.is_tool_concurrent_safe("market_last_price", metadata={"concurrent_safe": False})
    pool = executor.ParallelToolExecutor(max_workers=1)
    assert pool.execute_batch([]) == pool._run_parallel_wave([]) == pool.map_readonly(int, []) == []
    assert pool.map_readonly(int, ["2", "1"]) == [2, 1]
    assert pool.execute_batch([executor.ToolBatchCall("read", str, (3,), concurrent_safe=True)]) == ["3"]


def test_replay_normalizes_non_json_types():
    class State(Enum):
        READY = "ready"

    payload = SimpleNamespace(
        key=UUID(int=1), days={date(2025, 1, 2), date(2025, 1, 1)}, price=Decimal("3.50"), state=State.READY
    )
    assert replay._normalize_json(payload) == {
        "key": str(UUID(int=1)),
        "days": ["2025-01-01", "2025-01-02"],
        "price": 3.5,
        "state": "ready",
    }
    assert replay._normalize_json(Path("report")) == "report"


@pytest.mark.parametrize("method", ["to_minimal_dict", "to_dict"])
def test_replay_handles_slotted_objects_and_conversion_errors(method):
    class Item:
        __slots__ = ()

        def __str__(self):
            return "fallback"

    setattr(Item, method, Mock(side_effect=[{"prices": {2, 1}}, ValueError]))
    assert replay._normalize_json(Item()) == {"prices": [1, 2]}
    assert replay._normalize_json(Item()) == "fallback"


def test_historical_cache_request_and_date_guards():
    for kwargs in [{"credential_profile": "demo"}, {"method": "POST"}, {"method": "GET", "headers_json": "{}"}]:
        assert not pit.can_pit_cache_call("http_request", kwargs)
    assert pit.sim_date_bucket_for_tool("query_data", date(2025, 1, 1)) == "2025-01-01"
    assert pit.sim_date_bucket_for_tool("query_data", None) == "unknown"
    assert not pit.can_pit_cache_call("unlisted_tool", {})
    assert pit._parse_iso_datetime(datetime(2025, 1, 1)).tzinfo == timezone.utc
    for invalid in [False, "bad", "not an ISO date"]:
        assert pit._parse_iso_datetime(invalid) is None


def test_pit_rejects_future_rows_and_recovers_from_storage_errors(monkeypatch, tmp_path):
    cache = pit.PITToolCache(db_path=tmp_path / "pit.sqlite")
    key = dict(tool_name="query_data", args=(), kwargs={}, sim_date_bucket="2025-01-01")
    assert not cache.put(**key, result=[{"published_at": "2025-02-01"}], as_of=datetime(2025, 1, 1))
    assert cache.put(**key, result=[1])
    assert cache.get(**key) == [1]
    monkeypatch.setattr(cache, "_connect", Mock(side_effect=OSError))
    assert cache.get(**key) is None
    assert not cache.put(**key, result=[2])
    assert cache.stats() == {"hits": 1, "misses": 1, "stores": 1}
    # A set with incomparable members cannot be normalized for storage.
    assert not cache.put(**key, result={"mixed": {1, "two"}})


def test_pit_malformed_document_entries(monkeypatch, tmp_path):
    cache = pit.PITToolCache(db_path=tmp_path / "pit.sqlite")
    key = dict(url="https://example.test", sim_date_bucket="2025-01-01")
    monkeypatch.setattr(
        cache,
        "get",
        Mock(
            side_effect=[
                {},
                {
                    "content_b64": "a",
                    "fetched_meta": {},
                    "content_sha256": "digest",
                },
            ]
        ),
    )
    assert cache.get_document_bytes(**key) is None
    assert cache.get_document_bytes(**key) is None
    assert not cache.put_document_bytes(**key, fetched_meta={"ok": False}, content=b"", content_sha256="")


@pytest.mark.parametrize(
    "command,expected",
    [
        ("login", "login"),
        ("logout", "Revocation confirmed"),
        ("models", "demo"),
        ("status", "connected"),
    ],
)
def test_auth_cli_routes_without_real_credentials(monkeypatch, capsys, tmp_path, command, expected):
    monkeypatch.setattr(sys, "argv", ["auth", command, "--no-browser", "--new-profile"])
    monkeypatch.setattr(auth, "login", Mock())
    monkeypatch.setattr(auth, "logout", Mock(return_value=True))
    monkeypatch.setattr(auth, "available_models", Mock(return_value=[{"name": "demo"}]))
    monkeypatch.setattr(auth, "profile_path", lambda: tmp_path / "test.json")
    monkeypatch.setattr(auth, "read_private", Mock(return_value={"status": "connected", "scopes": []}))
    assert auth.main() == 0
    if command == "login":
        auth.login.assert_called_once_with(profile_id=None, new_profile=True, open_browser=False)
    else:
        assert expected in capsys.readouterr().out


def test_auth_cli_hides_provider_details(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["auth", "models"])
    monkeypatch.setattr(auth, "available_models", Mock(side_effect=ValueError("private detail")))
    assert auth.main() == 1
    text = capsys.readouterr().out
    assert "ValueError" in text and "private detail" not in text


def test_profile_discovery_and_invalid_catalog(tmp_path, monkeypatch):
    monkeypatch.setenv("LUMIBOT_CHATGPT_HOME", str(tmp_path))
    monkeypatch.delenv("LUMIBOT_CHATGPT_PROFILE_PATH", raising=False)
    monkeypatch.delenv("LUMIBOT_CHATGPT_PROFILE", raising=False)
    with pytest.raises(auth.ChatGPTAuthorizationError, match="no API fallback"):
        auth.profile_path()
    folder = tmp_path / "profiles"
    auth.save_private(folder / "a.json", {"status": "disconnected"})
    auth.save_private(folder / "b.json", {})
    (folder / "b.json").write_text("[]")
    assert auth.next_connected_profile(folder / "missing.json") is None
    monkeypatch.setattr(auth, "access_token", Mock(return_value="synthetic"))
    monkeypatch.setattr(httpx, "get", Mock(side_effect=[httpx.Response(503), httpx.Response(200, json={"models": {}})]))
    for reason in ["503", "catalog"]:
        with pytest.raises(RuntimeError, match=reason):
            auth.available_models(folder / "a.json")


def test_refresh_failure_incomplete_or_withdrawn_plan(tmp_path, monkeypatch):
    path = tmp_path / "profile.json"
    record = {
        "status": "connected",
        "scopes": [auth.PLAN_SCOPE],
        "saved_at": 0,
        "expires_in": 1,
        "client_id": "client",
        "refresh_token": "fake",
    }
    auth.save_private(path, record)
    monkeypatch.setattr(
        httpx,
        "post",
        Mock(
            side_effect=[
                httpx.Response(403),
                httpx.Response(200, json={}),
                httpx.Response(
                    200, json={"access_token": "fake", "refresh_token": "new", "expires_in": 300, "scope": ""}
                ),
            ]
        ),
    )
    with pytest.raises(auth.ChatGPTRefreshError) as error:
        auth.access_token(path)
    assert error.value.status_code == 403
    with pytest.raises(RuntimeError, match="Incomplete"):
        auth.access_token(path)
    assert auth.read_private(path) == record
    with pytest.raises(auth.ChatGPTAuthorizationError, match="withdrawn"):
        auth.access_token(path)
    assert auth.read_private(path)["scopes"] == []


def test_untrusted_revocation_endpoint_clears_local_tokens(tmp_path, monkeypatch):
    path = tmp_path / "profile.json"
    auth.save_private(path, {"client_id": "demo", "refresh_token": "synthetic"})
    factory = MagicMock()
    client = factory.return_value.__enter__.return_value
    client.get.return_value.json.return_value = {"revocation_endpoint": "https://other.test/logout"}
    monkeypatch.setattr(httpx, "Client", factory)
    assert not auth.logout(path)
    client.post.assert_not_called()
    assert auth.read_private(path) == {"client_id": "demo", "status": "disconnected"}
    for bad in [{"error": ["denied"]}, {"code": ["one", "two"]}]:
        with pytest.raises(ValueError, match="not granted|ambiguous"):
            auth.validate_callback(dict(bad, state=["demo"]), "demo")


@pytest.fixture
def synthetic_run(tmp_path, monkeypatch):
    from lumibot.components.agents import chatgpt_run

    monkeypatch.setattr(chatgpt_run, "time", SimpleNamespace(time=lambda: 100))
    path = tmp_path / "run.json"
    profile = {
        "credential_kind": "run",
        "scopes": [auth.PLAN_SCOPE],
        "status": "connected",
        "access_token": "demo",
        "expires_at": 200,
        "run_id": "test",
        "model": "demo",
        "limits": {"calls": 1, "input_tokens": 40, "output_tokens": 20},
    }
    auth.save_private(path, profile)
    return chatgpt_run, path, profile


@pytest.mark.parametrize(
    "changes,reason",
    [
        ({"credential_kind": "unknown"}, "Not a ChatGPT"),
        ({"access_token": "sk-test"}, "OAuth"),
        ({"expires_at": 4000}, "one hour"),
        ({"expires_at": float("inf")}, "finite expiry"),
        ({"run_id": ""}, "identity"),
        ({"model": "provider/model"}, "slug"),
    ],
)
def test_run_credential_validation(synthetic_run, changes, reason):
    module, path, profile = synthetic_run
    auth.save_private(path, dict(profile, **changes))
    with pytest.raises(ValueError, match=reason):
        module.run_profile(path)


def test_run_settlement_retries_and_contract_changes(synthetic_run):
    module, path, profile = synthetic_run
    budget = module.RunBudget(path)
    ticket = budget.reserve("demo", input_bound=20, output_bound=10)
    usage = {"input_tokens": 10, "output_tokens": 3}
    with pytest.raises(ValueError, match="Unknown run"):
        budget.settle("missing", usage)
    with pytest.raises(ValueError, match="Missing authoritative"):
        budget.settle(ticket, None)
    budget.settle(ticket, usage)
    budget.settle(ticket, usage)
    assert budget.snapshot()["calls"] == 1
    with pytest.raises(ValueError, match="conflicts"):
        budget.settle(ticket, dict(usage, output_tokens=4))
    for row in [{"kind": "reserve", "ticket": "bad"}, {"kind": "unknown"}]:
        with pytest.raises(ValueError, match="preserve"):
            budget._calls([row])
    auth.save_private(path, dict(profile, run_id="changed"))
    with pytest.raises(ValueError, match="contract changed"):
        budget.snapshot()


@pytest.fixture
def plan_llm(monkeypatch):
    monkeypatch.setenv("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    from lumibot.components.agents import chatgpt_llm

    return chatgpt_llm


def test_subscription_history_and_model_guards(plan_llm, tmp_path):
    history = plan_llm._ResponsesReplay()
    history.remember(None)
    assert not history.by_call
    assert history._text({"content": "plain"}) == "plain"
    with pytest.raises(plan_llm.SubscriptionModelResponseError, match="call_id_missing"):
        history.remember([{"type": "function_call"}])
    for model, tier in [("demo", None), ("openai/responses/demo", "priority")]:
        with pytest.raises(ValueError, match="Responses|priority"):
            plan_llm.ChatGPTPlanLlm(model=model, profile=tmp_path / "unused", service_tier=tier)


def test_subscription_stream_rejects_unknown_http_error_and_failed_receipt(plan_llm):
    import asyncio

    async def fail_receipt(payload):
        raise ValueError("receipt failed")

    async def exercise():
        with pytest.raises(plan_llm.SubscriptionModelResponseError, match="unknown"):
            await plan_llm.check_response_stream(httpx.Response(500, text="not JSON"))
        with pytest.raises(RuntimeError, match="asynchronous"):
            await plan_llm.check_response_stream(httpx.Response(200, stream=Mock(spec=httpx.SyncByteStream)))
        event = b'data: {"type":"response.completed","response":{"status":"completed"}}\n'
        stream = plan_llm.CompletionCheckedStream(httpx.ByteStream(event), on_completed=fail_receipt)
        with pytest.raises(ValueError, match="receipt failed") as failure:
            await stream.__aiter__().__anext__()
        assert stream.failure is failure.value

    asyncio.run(exercise())


def test_model_alias_invalid_types_and_overrides(monkeypatch):
    monkeypatch.setattr(model_aliases, "_code_overrides", {})
    monkeypatch.setenv("LUMIBOT_MODEL_ALIASES", '{"desk":"vendor/exact"}')
    assert model_aliases.managed_model_name("desk") == "vendor/exact"
    assert model_aliases.managed_model_name("unlisted") == "unlisted"
    assert not model_aliases.is_model_alias(" ")
    assert model_aliases.alias_provider(None) is None
    assert model_aliases.resolve_model_alias(None) is None
    assert model_aliases.managed_model_name(None) is None
    monkeypatch.setenv("LUMIBOT_MODEL_ALIASES", '{"desk":false}')
    with pytest.raises(ValueError, match="JSON object"):
        model_aliases.resolve_model_alias("desk")


def test_asset_aliases_and_single_asset_keys():
    asset = asset_resolution.Asset("DEMO")
    strategy = SimpleNamespace(data_source=SimpleNamespace(_data_store={asset: object()}))
    assert list(asset_resolution._iter_data_store_assets(strategy)) == [(asset, None)]
    assert asset_resolution._normalize_expiration(datetime(2025, 1, 1)) == date(2025, 1, 1)
    assert not asset_resolution._assets_match(asset, symbol="demo", asset_type="us_equity", right="CALL")


@pytest.mark.parametrize(
    "changes,reason",
    [
        ({"owner": ""}, "Owner"),
        ({"review_scope": "unknown"}, "Review scope"),
        ({"metric": "unknown"}, "Use price"),
        ({"comparison": "bad"}, "Use gte"),
        ({"asset": None}, "exact asset"),
        ({"value": float("nan")}, "finite numeric"),
        ({"metric": "basket_value"}, "exact legs"),
        ({"metric": "basket_pnl", "legs": [{}]}, "Basket legs"),
        ({"metric": "time", "comparison": "eq"}, "Time comparison"),
        ({"metric": "order_status"}, "Order-status"),
    ],
)
def test_attention_invalid_watches_do_not_persist(changes, reason):
    strategy = SimpleNamespace(vars=Mock())
    monitor = attention.AttentionMonitor(strategy)
    watch = dict(
        owner="desk",
        watch_id="price",
        operation_id="op",
        reason="Review",
        metric="price",
        comparison="gte",
        asset={"symbol": "DEMO"},
        value=5,
    )
    with pytest.raises(ValueError, match=reason):
        monitor.watch(**{**watch, **changes})
    strategy.vars.set.assert_not_called()


def test_device_login_recovers_from_failed_browser_and_poll(monkeypatch):
    start = Mock(
        side_effect=[
            {"error": "unavailable"},
            {
                "device_code": "device",
                "user_code": "code",
                "verification_uri": "https://example.test",
                "interval": 1,
            },
        ]
    )
    poll = Mock(side_effect=[TimeoutError, {}])
    monkeypatch.setattr(botspot_hint, "start_device_login", start)
    monkeypatch.setattr(botspot_hint, "poll_device_login", poll)
    monkeypatch.setattr(botspot_hint, "_sleep", Mock())
    out, err = io.StringIO(), io.StringIO()
    assert botspot_hint.run_device_login("https://example.test", out, err) is None
    assert "unavailable" in err.getvalue()
    browser = Mock(side_effect=OSError)
    assert botspot_hint.run_device_login("https://example.test", out, err, open_browser=browser, timeout=3) is None
    browser.assert_called_once_with("https://example.test")
    assert poll.call_count == 2 and "did not return a key" in err.getvalue()


def test_duckdb_history_cache_fallback_and_query_limits(monkeypatch):
    connection = Mock()
    monkeypatch.setattr(duckdb_tools, "duckdb", SimpleNamespace(connect=Mock(return_value=connection)))
    strategy = SimpleNamespace(get_historical_prices=Mock(side_effect=[None, SimpleNamespace(pandas_df=None)]))
    layer = duckdb_tools.DuckDBQueryLayer(strategy)
    assert layer._timestamp_literal(None) == "NULL"
    assert layer._current_datetime() is None
    empty = layer.load_history_table(symbol="DEMO", length=2)
    assert "datetime_index" in layer._frames[empty["table_name"]].columns
    assert layer.load_history_table(symbol="DEMO", length=2) == empty
    assert strategy.get_historical_prices.call_count == 2
    assert layer.get_metrics()["history_cache_hits"] == 1
    with pytest.raises(ValueError, match="read-only"):
        layer.query(sql="DELETE FROM demo")
    connection.execute.return_value.fetch_df.return_value = pd.DataFrame({"value": [1, 2]})
    result = layer.query(sql="SELECT value FROM demo", limit=1)
    assert result["truncated"] and result["row_count"] == 2 and result["rows"] == [{"value": 1}]
    layer.close()
    connection.close.assert_called_once()


def test_duckdb_missing_source_and_timestep_fallback(monkeypatch):
    monkeypatch.setattr(duckdb_tools, "duckdb", Mock())
    source = SimpleNamespace(_data_store={}, find_asset_in_data_store=lambda *args: "key")
    layer = duckdb_tools.DuckDBQueryLayer(SimpleNamespace(broker=SimpleNamespace(data_source=source)))
    for data in [None, SimpleNamespace(timestep="day", df=[])]:
        assert layer._lookup_source_frame(asset="DEMO", quote=None, timestep="day") is None
        source._data_store["key"] = data
    assert layer._lookup_source_frame(asset="DEMO", quote=None, timestep="day") is None
    monkeypatch.setattr(duckdb_tools, "parse_timestep_qty_and_unit", Mock(side_effect=ValueError))
    assert layer._timestep_key("DAYS") == (1, "day")
    assert layer._timestep_key("custom") == (1, "custom")
    layer.close()


def test_memory_position_snapshot_handles_missing_quotes_and_old_signatures(tmp_path):
    strategy = SimpleNamespace(get_positions=Mock(side_effect=RuntimeError))
    memory = store.MemoryStore(strategy, root_dir=tmp_path)
    assert memory._held_positions_by_symbol() == {}
    strategy.get_positions = lambda: [
        SimpleNamespace(),
        SimpleNamespace(symbol="BAD", quantity="?"),
        SimpleNamespace(symbol="ZERO", quantity=0),
        SimpleNamespace(asset=SimpleNamespace(symbol="demo", asset_type="stock"), quantity="3"),
    ]
    strategy.get_last_price = Mock(side_effect=LookupError)
    assert memory._held_positions_by_symbol() == {
        "DEMO": {"symbol": "DEMO", "quantity": 3.0, "asset_type": "stock", "last_price": None, "market_value": None},
    }
    del strategy.get_last_price
    assert memory._held_positions_by_symbol()["DEMO"]["market_value"] is None


def test_memory_serialization_and_audit_guards(tmp_path, monkeypatch):
    assert store._json_loads(None, []) == store._json_loads("bad", []) == []
    circular = []
    circular.append(circular)
    assert json.loads(store._json_dumps(circular)) == {"repr": "[[...]]"}
    assert store._compact_text("x" * 100, limit=20) == "xxxxx... [truncated]"
    with pytest.raises(ValueError, match="UTF-8"):
        store._agent_audit_name("\ud800", field="agent", max_bytes=32)
    memory = store.MemoryStore(SimpleNamespace(get_datetime=Mock(side_effect=RuntimeError)), root_dir=tmp_path)
    monkeypatch.setattr(memory, "_wall_time", lambda: "2025-01-01T00:00:00Z")
    assert memory._timestamp() == "2025-01-01T00:00:00Z"
    with pytest.raises(ValueError, match="JSON object"):
        memory.record_order_action(operation="submit", reason="Review", orders=[], evidence=[])
    monkeypatch.setenv("LUMIBOT_MEMORY_EXPORT_PARQUET", "1")
    monkeypatch.setattr(memory, "export_artifacts", Mock(side_effect=OSError))
    memory._export_artifacts_best_effort()
    memory.export_artifacts.assert_called_once()


@pytest.fixture
def gateway(monkeypatch):
    monkeypatch.setenv("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    from lumibot.components.agents import managed_gateway

    return managed_gateway


@pytest.mark.parametrize(
    "part",
    [
        SimpleNamespace(),
        SimpleNamespace(text="abc", thought_signature="invalid"),
        SimpleNamespace(function_call=SimpleNamespace(args=[])),
        SimpleNamespace(function_response=SimpleNamespace(response=1)),
    ],
)
def test_gateway_rejects_malformed_content(gateway, part):
    with pytest.raises(gateway.ManagedAiGatewayError) as error:
        gateway._structured_part(part)
    assert error.value.code == "protocol_integrity_error"


def test_gateway_default_arguments_and_message_roles(gateway):
    system = SimpleNamespace(parts=[SimpleNamespace(text="rules")])
    call = SimpleNamespace(function_call=SimpleNamespace(name="read"))
    reply = SimpleNamespace(function_response=SimpleNamespace(name="read"))
    request = SimpleNamespace(
        config=SimpleNamespace(system_instruction=system),
        contents=[SimpleNamespace(role="model", parts=[call]), SimpleNamespace(parts=[reply])],
    )
    messages = gateway._messages(request)
    assert [message["role"] for message in messages] == ["system", "assistant", "tool"]
    assert messages[1]["parts"][0]["arguments"] == messages[2]["parts"][0]["response"] == {}
    request.contents = [SimpleNamespace(parts=[])]
    with pytest.raises(gateway.ManagedAiGatewayError, match="empty"):
        gateway._messages(request)
    assert gateway._response_part({"type": "function_call", "name": "read"}).function_call.args == {}
    for part in [None, {"type": "text", "text": "report", "thoughtSignature": 1}]:
        with pytest.raises(gateway.ManagedAiGatewayError):
            gateway._response_part(part)


def test_gateway_http_error_and_failed_renewal(gateway, monkeypatch):
    url = "https://example.test"
    errors = [
        gateway.urllib.error.HTTPError(url, 429, "limit", {}, io.BytesIO(data))
        for data in [b'{"error":"busy"}', b"invalid"]
    ]
    monkeypatch.setattr(gateway.urllib.request, "urlopen", Mock(side_effect=errors))
    assert gateway._post_json(url, "demo", {}) == (429, {"error": "busy"})
    assert gateway._post_json(url, "demo", {}) == (429, {})
    post = Mock(side_effect=[(401, {}), (403, {}), (503, {})])
    kwargs = dict(model="demo", gateway_url=url, access_token="demo", post=post)
    with pytest.raises(ValueError, match="reasoning"):
        gateway.BotSpotManagedLlm(**kwargs, reasoning_effort="invalid")
    model = gateway.BotSpotManagedLlm(**kwargs, model_request_timeout_seconds=0)
    for status in [403, 503]:
        with pytest.raises(gateway.ManagedAiGatewayError) as exc:
            model._inference({})
        assert exc.value.status_code == status


@pytest.mark.parametrize(
    "failure,reason",
    [
        ("exchange", "exchange failed"),
        ("discovery", "identity key host"),
        ("scope", "plan permission"),
    ],
)
def test_failed_reconnect_keeps_previous_profile(monkeypatch, tmp_path, failure, reason):
    profile_id = str(UUID(int=1))
    path = tmp_path / "profiles" / (profile_id + ".json")
    record = {"client_id": "registered", "subject": "demo", "status": "connected", "id_token": "old"}
    auth.save_private(path, record)
    auth.save_private(tmp_path / "active.json", {"profile_id": profile_id})
    monkeypatch.setattr(
        auth,
        "secrets",
        SimpleNamespace(
            token_urlsafe=Mock(side_effect=["state", "nonce", "verifier"]), token_hex=Mock(return_value="temporary")
        ),
    )
    browser = Mock()
    monkeypatch.setattr(auth, "webbrowser", SimpleNamespace(open=browser))
    server = MagicMock()
    server.server_port = 1234
    server.__enter__.return_value = server

    def fake_server(address, callback):
        invalid = Mock(path="/invalid")
        valid = Mock(path="/auth/callback?state=state&code=code")

        def serve():
            callback.do_GET(invalid)
            invalid.send_error.assert_called_once_with(400, "Invalid callback")
            callback.do_GET(valid)

        server.handle_request.side_effect = serve
        return server

    monkeypatch.setattr(auth, "HTTPServer", fake_server)
    jwt = Mock()
    jwt.decode.return_value = {"nonce": "nonce", "sub": "demo"}
    monkeypatch.setitem(sys.modules, "jwt", jwt)
    factory = MagicMock()
    client = factory.return_value.__enter__.return_value
    monkeypatch.setattr(httpx, "Client", factory)
    client.post.return_value = httpx.Response(403 if failure == "exchange" else 200, json={"id_token": "new"})
    host = "https://other.test" if failure == "discovery" else auth.AUTH
    client.get.return_value.json.return_value = {"jwks_uri": host + "/keys"}
    with pytest.raises((RuntimeError, ValueError), match=reason):
        auth.login(root=tmp_path)
    assert "id_token_hint=old" in browser.call_args.args[0]
    assert not (tmp_path / "pending-browser.json").exists()
    assert auth.read_private(path) == record
