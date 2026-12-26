"""Offline tests for the browser adapters, benchmark, web client and document search."""

import hashlib
import io
import json
import sys
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import httpx
import pytest

from lumibot.components.agents import browser_benchmark as benchmark
from lumibot.components.agents import browser_tools as browser
from lumibot.components.agents import docs_tools as docs
from lumibot.components.agents import documents
from lumibot.components.agents import web_tools as web

URL = "https://news.example.test/latest"


def fake_context():
    context = Mock(pages=[])

    def new_page():
        page = MagicMock(url=URL)
        page.title.return_value = "Reports"
        page.locator.return_value.inner_text.return_value = "Revenue"
        page.screenshot.return_value = b"abc"
        page.close.side_effect = lambda: context.pages.remove(page)
        context.pages.append(page)
        return page

    context.new_page.side_effect = new_page
    return context


@pytest.fixture
def engine(monkeypatch, tmp_path):
    api = Mock()
    monkeypatch.setitem(sys.modules, "patchright.sync_api", api)
    runtime = api.sync_playwright.return_value.start.return_value
    context = fake_context()
    runtime.chromium.launch_persistent_context.side_effect = [context, fake_context()]
    adapter = browser.PatchrightEngine(channel="chrome")
    adapter.open(session_id="one", profile_dir=tmp_path, headless=True)
    try:
        yield adapter, context, runtime
    finally:
        for session in list(adapter._sessions):
            adapter.close(session)
        adapter._shutdown_worker()


def test_profile_restore_and_runtime_lifetime(engine, tmp_path):
    adapter, context, runtime = engine
    cookies = [{"name": "theme", "value": "dark"}]
    state = {"cookies": cookies, "origins": [{"origin": URL}]}
    (tmp_path / "storage-state.json").write_text(json.dumps(state))
    adapter.open(session_id="two", profile_dir=tmp_path, headless=False)
    runtime.chromium.launch_persistent_context.assert_called_with(str(tmp_path), headless=False, channel="chrome")
    restored = adapter._session("two")["context"]
    restored.add_cookies.assert_called_once_with(cookies)
    assert URL in restored.add_init_script.call_args.args[0]
    adapter.close("two")
    runtime.stop.assert_not_called()
    with pytest.raises(ValueError, match="Unknown Patchright"):
        adapter.observe("two", False)
    path = tmp_path / "out" / "session.json"
    assert adapter.save_storage_state("one", path) == str(path)
    context.storage_state.assert_called_once_with(path=str(path))
    adapter.close("one")
    runtime.stop.assert_called_once()
    assert adapter._worker is None


@pytest.mark.parametrize(
    "module,engine_type",
    [
        ("patchright.sync_api", browser.PatchrightEngine),
        ("camoufox.sync_api", browser.CamoufoxEngine),
    ],
)
def test_optional_browser_missing_stops_worker(monkeypatch, tmp_path, module, engine_type):
    monkeypatch.setitem(sys.modules, module, None)
    adapter = engine_type()
    with pytest.raises(RuntimeError, match="optional"):
        adapter.open(session_id="one", profile_dir=tmp_path, headless=True)
    assert adapter._worker is None


def test_camoufox_session(monkeypatch, tmp_path):
    api = MagicMock()
    monkeypatch.setitem(sys.modules, "camoufox.sync_api", api)
    launcher = api.Camoufox.return_value
    launcher.__enter__.return_value = fake_context()
    adapter = browser.CamoufoxEngine()
    adapter.open(session_id="one", profile_dir=tmp_path, headless=True)
    try:
        assert adapter.observe("one", False)["text"] == "Revenue"
        api.Camoufox.assert_called_once_with(headless=True, persistent_context=True, user_data_dir=str(tmp_path))
    finally:
        adapter.close("one")
    launcher.__exit__.assert_called_once_with(None, None, None)
    assert adapter._worker is None


def test_navigation_observation_and_extraction(engine, tmp_path):
    adapter, context, _ = engine
    page = context.pages[0]
    page.goto.return_value.status = 201
    assert adapter.navigate("one", URL, "load") == {"status_code": 201, "title": "Reports", "url": URL}
    assert adapter.observe("one", True)["screenshot_base64"] == "YWJj"
    assert "screenshot_base64" not in adapter.observe("one", False)
    loc = page.locator.return_value
    loc.count.return_value = 2
    loc.nth.return_value.get_attribute.side_effect = ["one", "two"]
    loc.nth.return_value.inner_text.side_effect = ["First", "Second"]
    assert adapter.extract("one", "a", "href")["values"] == ["one", "two"]
    assert adapter.extract("one", "a", None)["values"] == ["First", "Second"]
    path = tmp_path / "sub" / "image.png"
    assert adapter.screenshot("one", path, False) == str(path)
    page.screenshot.assert_called_with(path=str(path), full_page=False)


@pytest.mark.parametrize(
    "action,method,args",
    [
        ("click", "click", ()),
        ("fill", "fill", ("abc",)),
        ("type", "press_sequentially", ("abc",)),
        ("press", "press", ("abc",)),
        ("select", "select_option", ("abc",)),
        ("check", "check", ()),
        ("uncheck", "uncheck", ()),
        ("upload", "set_input_files", ("abc",)),
    ],
)
def test_locator_actions_enforce_minimum_timeout(engine, action, method, args):
    adapter, context, _ = engine
    assert adapter.act("one", action, "#input", "abc", 0)["action"] == action
    page = context.pages[0]
    page.locator.assert_called_with("#input")
    getattr(page.locator.return_value, method).assert_called_once_with(*args, timeout=100)


def test_keyboard_scroll_and_waits(engine):
    adapter, context, _ = engine
    page = context.pages[0]
    adapter.act("one", "press", None, "Enter", 1)
    page.keyboard.press.assert_called_once_with("Enter")
    adapter.act("one", "scroll", None, None, 1)
    page.mouse.wheel.assert_called_once_with(0, 600)
    adapter.act("one", "wait", None, None, 2)
    page.wait_for_timeout.assert_called_once_with(2000)
    adapter.act("one", "wait", "p", "HIDDEN", 1)
    loc = page.locator.return_value
    loc.wait_for.assert_called_once_with(state="hidden", timeout=1000)
    adapter.act("one", "wait_text", "p", "Ready", 1)
    loc.filter.assert_called_once_with(has_text="Ready")
    loc.filter.return_value.wait_for.assert_called_once_with(state="visible", timeout=1000)
    for action, value, error in [
        ("wait", "bogus", "state"),
        ("wait_text", "", "non-empty"),
        ("bad", "", "Unsupported"),
    ]:
        with pytest.raises(ValueError, match=error):
            adapter.act("one", action, "p", value, 1)


def test_download_receipt(engine, tmp_path):
    adapter, context, _ = engine
    download = context.pages[0].expect_download.return_value.__enter__.return_value.value
    download.save_as.side_effect = lambda path: Path(path).write_bytes(b"report")
    destination = tmp_path / "out" / "report.txt"
    receipt = adapter.act("one", "download", "a", destination, 1)
    assert receipt["download_path"] == str(destination)
    assert receipt["download_sha256"] == hashlib.sha256(b"report").hexdigest()


def test_tab_state_and_recovery_after_last_close(engine):
    adapter, context, _ = engine
    assert adapter.tabs("one", "open", url=URL)["active_tab_id"] == "tab-2"
    context.pages[1].goto.assert_called_once_with(URL, wait_until="domcontentloaded")
    assert adapter.tabs("one", "switch", "tab-1")["active_tab_id"] == "tab-1"
    context.pages[0].bring_to_front.assert_called_once()
    for operation, tab_id in [("switch", None), ("close", "tab-9"), ("invalid", None)]:
        with pytest.raises(ValueError, match="tab"):
            adapter.tabs("one", operation, tab_id)
    assert len(adapter.tabs("one", "list")["tabs"]) == 2
    adapter.tabs("one", "close", "tab-2")
    assert adapter.tabs("one", "close", "tab-1")["active_tab_id"] is None
    assert adapter.observe("one", False)["title"] == "Reports"


def test_manager_rejects_invalid_session_profile_and_upload(tmp_path):
    profile = browser.BrowserCredentialProfile.from_mapping("demo", {"allowed_hosts": ["*.example.test"]})
    profile.ensure_host_allowed("News.Example.Test.")
    with pytest.raises(ValueError, match="not allowed"):
        profile.ensure_host_allowed("example.test")
    manager = browser.BrowserSessionManager(engine=Mock(), state_root=tmp_path)
    session = manager.open()["session_id"]
    with pytest.raises(ValueError, match="already open"):
        manager.open()
    with pytest.raises(ValueError, match="does not exist"):
        manager.act(session, action="upload", value="missing")
    with pytest.raises(ValueError, match="Unknown browser credential"):
        manager.login(session, credential_profile="missing", username_selector="u", password_selector="p")
    with pytest.raises(ValueError, match="Unknown browser session"):
        manager.observe("missing")


def test_benchmark_offline_metrics(monkeypatch, tmp_path, capsys):
    assert benchmark._percentile([], 0.95) == 0
    assert benchmark._percentile([2], 0.95) == 2
    with pytest.raises(ValueError, match="Unsupported browser"):
        benchmark.create_engine("missing")
    assert isinstance(benchmark.create_engine("camoufox"), browser.CamoufoxEngine)
    assert "no browser plugins" in benchmark.anti_detection_verdict(None)["failures"]
    process = Mock()
    process.children.return_value = []
    process.memory_info.return_value.rss = 41
    monkeypatch.setitem(sys.modules, "psutil", SimpleNamespace(Process=lambda: process))
    assert benchmark._process_tree_rss_bytes() == 41
    process.children.side_effect = OSError
    assert benchmark._process_tree_rss_bytes() == 0
    version = Mock(side_effect=["1", benchmark.importlib.metadata.PackageNotFoundError(), "2"])
    metadata = SimpleNamespace(version=version, PackageNotFoundError=benchmark.importlib.metadata.PackageNotFoundError)
    monkeypatch.setattr(benchmark, "importlib", SimpleNamespace(metadata=metadata))
    manager = Mock()
    manager.open.side_effect = [OSError("open"), {"session_id": "a"}, {"session_id": "b"}]
    manager.extract.side_effect = [{"values": []}, {"values": ['{"plugins": 1}']}]
    manager.close.side_effect = [OSError("close"), None]
    monkeypatch.setattr(benchmark, "BrowserSessionManager", Mock(return_value=manager))
    monkeypatch.setattr(benchmark, "time", SimpleNamespace(perf_counter=lambda: 1.0))
    result = benchmark.run_patchright_benchmark(iterations=3, state_root=tmp_path)
    assert result["candidates"]["camoufox"]["installed_version"] is None
    assert result["summary"]["errors"] == ["OSError: close", "OSError: open"]
    assert result["summary"]["passed"] == 1
    assert result["fingerprint_probe"] == {"plugins": 1}
    output = tmp_path / "results" / "benchmark.json"
    monkeypatch.setattr(benchmark, "run_browser_benchmark", Mock(return_value=result))
    monkeypatch.setattr(sys, "argv", ["bench", "--state-root", str(tmp_path), "--output", str(output)])
    assert benchmark.main() == 1
    assert json.loads(output.read_text())["summary"] == json.loads(capsys.readouterr().out)


def test_docs_index_filters_and_deduplicates(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    root = Path("manual")
    root.mkdir()
    for name in ("intro.md", "empty.txt", "big.md", "_build/index.rst", ".hidden.md", "bad.md"):
        path = root / name
        path.parent.mkdir(exist_ok=True)
        path.write_bytes({"empty.txt": b"\n", "bad.md": b"\xff", "big.md": b"x" * 50}.get(name, b"# Order\nlimit"))
    monkeypatch.setattr(docs, "_REPO_ROOT", tmp_path)
    monkeypatch.setattr(docs, "_DOC_SEARCH_ROOTS", (root, root / "intro.md", root / "missing"))
    monkeypatch.setattr(docs, "_MAX_FILE_BYTES", 30)
    docs._docs_corpus.cache_clear()
    try:
        result = docs.search_lumibot_docs(query="limit trade")
        assert result["searched_documents"] == 2
        assert [row["path"] for row in result["results"]] == ["manual/intro.md"]
        assert docs._docs_corpus()[0]["title"] == "empty.txt"
    finally:
        docs._docs_corpus.cache_clear()
    for query, limit in [("!", 1), ("order", 0)]:
        with pytest.raises(ValueError):
            docs.search_lumibot_docs(query=query, max_results=limit)


@pytest.mark.parametrize("cert", ["client.pem", ("cert.pem", "key.pem"), None])
def test_transport_pool_eviction_and_tls(monkeypatch, cert):
    context = Mock()
    monkeypatch.setattr(httpx, "create_ssl_context", Mock(return_value=context))
    monkeypatch.setattr(httpx, "HTTPTransport", Mock(side_effect=lambda **kwargs: Mock()))
    monkeypatch.setattr(web, "_MAX_PINNED_HOST_POOLS", 2)
    transport = web._PinnedAddressTransport(cert=cert)
    with pytest.raises(RuntimeError, match="validated address"):
        transport.handle_request(httpx.Request("GET", URL))
    first = transport._transport_for("first")
    second = transport._transport_for("second")
    assert transport._transport_for("first") is first
    third = transport._transport_for("third")
    second.close.assert_called_once()
    first.close.assert_not_called()
    if cert:
        context.load_cert_chain.assert_called_once_with(*(cert if isinstance(cert, tuple) else (cert,)))
    else:
        context.load_cert_chain.assert_not_called()
    transport.close()
    first.close.assert_called_once()
    third.close.assert_called_once()


def test_profile_parsing_and_resolver(monkeypatch):
    entry = (None, None, None, None, ("8.8.8.8", 0))
    monkeypatch.setattr(web.socket, "getaddrinfo", Mock(return_value=[entry, entry]))
    assert web._default_resolver("example.test") == ["8.8.8.8"]
    for name, hosts in [("", ("example.test",)), ("empty", ())]:
        with pytest.raises(ValueError):
            web.CredentialProfile(name, hosts)
    defaults = {"allowed_hosts": ["*.example.test"]}
    for kind, fields in [("bearer", {"token": "token"}), ("basic", {"username": "u"}), ("api_key", {"key": "k"})]:
        profile = web.CredentialProfile.from_mapping(kind, dict(defaults, type=kind, **fields))
        profile.ensure_host_allowed("news.example.test")
        with pytest.raises(ValueError, match="not allowed"):
            profile.ensure_host_allowed("example.test")
        assert profile.basic_username == "u" or profile.headers in (
            {"Authorization": "Bearer token"},
            {"X-API-Key": "k"},
        )
    with pytest.raises(ValueError, match="Unsupported"):
        web.CredentialProfile.from_mapping("unknown", dict(defaults, type="bad"))


@pytest.fixture
def offline_web():
    handler = Mock()
    client = web.WebClient(
        transport=httpx.MockTransport(handler),
        resolver=lambda host: [] if host == "missing.test" else ["8.8.8.8"],
        clock=lambda: datetime(2025, 1, 1, tzinfo=timezone.utc),
        trusted_private_hosts=["internal.test"],
        max_redirects=1,
    )
    try:
        yield client, handler
    finally:
        client.close()


@pytest.mark.parametrize(
    "url,kwargs,reason",
    [
        ("ftp://news.test", {}, "http and https"),
        ("http:///x", {}, "hostname"),
        ("https://user@news.test", {}, "Credentials"),
        ("https://missing.test", {}, "resolve"),
        (URL, {"credential_profile": "absent"}, "Unknown credential"),
        (URL, {"headers": "["}, "JSON object"),
        (URL, {"form_body": "[]"}, "JSON object"),
        (URL, {"files": {"field": "bad"}}, "filename"),
        (URL, {"raw_body": "a", "json_body": {}}, "only one"),
    ],
)
def test_bad_requests_never_sent(offline_web, url, kwargs, reason):
    client, handler = offline_web
    with pytest.raises(ValueError, match=reason):
        client.request("POST", url, **kwargs)
    handler.assert_not_called()


def test_certificate_client_reuse_and_redirect_body_reset(offline_web):
    client, handler = offline_web
    with pytest.raises(ValueError, match="Unsupported HTTP"):
        client.request("BOGUS", URL)
    assert client._validate_url("https://internal.test") == "internal.test"
    profile = web.CredentialProfile.from_mapping(
        "demo",
        {
            "client_cert": ["cert", "key"],
            "allowed_hosts": ["*.example.test"],
        },
    )
    client.credential_profiles["demo"] = profile
    handler.side_effect = [
        httpx.Response(303, headers={"Location": "/new"}),
        httpx.Response(200, content=b"invalid", headers={"Content-Type": "application/json"}),
    ]
    result = client.request(
        "POST", URL, headers='{"X-Label":"demo"}', credential_profile="demo", files={"data": {"content_base64": "YWJj"}}
    )
    assert result["text"] == "invalid"
    first, second = [call.args[0] for call in handler.call_args_list]
    assert b"abc" in first.content
    assert second.method == "GET" and second.content == b""
    assert second.headers["X-Label"] == "demo"
    assert len(client._certificate_clients) == 1
    cert_client = client._request_client(profile)
    client.close()
    assert cert_client.is_closed


def test_redirect_limit_read_errors_and_pdf(offline_web, monkeypatch):
    client, handler = offline_web
    handler.side_effect = [httpx.Response(302, headers={"Location": "/loop"}) for _ in range(2)]
    with pytest.raises(ValueError, match="redirects"):
        client.request("GET", URL)
    handler.side_effect = [httpx.Response(200, content=b"%PDF"), httpx.Response(200)]
    monkeypatch.setattr(web, "read_document_bytes", Mock(return_value={"text": " report "}))
    assert client.request("GET", URL)["text"] == "report"
    monkeypatch.setattr(client, "_read_limited", Mock(side_effect=httpx.ReadError("private detail")))
    failed = client.request("GET", URL)
    assert failed["error"] == {"type": "ReadError", "message": "HTTP transport failed."}


def test_atom_conditional_fetch(offline_web):
    client, handler = offline_web
    stamp = "Thu, 02 Jan 2025 01:00:00"
    assert web._parse_http_date(stamp).tzinfo == timezone.utc
    xml = '<feed><entry><link href="/a"/><updated>unknown</updated></entry><entry/></feed>'
    handler.side_effect = [
        httpx.Response(200, text=xml, headers={"Last-Modified": stamp}),
        httpx.Response(304),
        httpx.Response(200, content=b"binary"),
    ]
    entries = client.fetch_feed(URL, max_entries=1)["entries"]
    assert len(entries) == 1 and entries[0]["link"] == "/a" and entries[0]["published_at"] == "unknown"
    assert client.fetch_feed(URL)["not_modified"]
    assert handler.call_args.args[0].headers["If-Modified-Since"] == stamp
    with pytest.raises(ValueError, match="not text"):
        client.fetch_feed(URL)


def test_document_table_detection_and_binary_fallback():
    rows = documents.read_document_bytes(b'[{"sales":4}]', name="sales.json")
    label, table = rows["tables"][0]
    assert label == "sales.json" and table.to_dict("records") == [{"sales": 4}]
    assert not documents.read_document_bytes(b'{"value":1}', content_type="application/json")["tables"]
    tsv = documents.read_document_bytes(b"name\tprice\nabc\t3", name="prices.tsv")
    assert tsv["tables"][0][1].iloc[0].price == 3
    for raw in [b"PK\x03\x04broken", b"\xff"]:
        unreadable = documents.read_document_bytes(raw)
        assert unreadable["kind"] == "binary" and "Cannot read" in unreadable["unsupported"]


def test_archive_depth_and_member_limits(monkeypatch):
    def archive(**entries):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as output:
            for name, data in entries.items():
                output.writestr(name, data)
        return buf.getvalue()

    monkeypatch.setattr(documents, "MAX_ZIP_DEPTH", 1)
    monkeypatch.setattr(documents, "MAX_ZIP_FILES", 2)
    nested = archive(inner=archive(secret=b"not extracted"), binary=b"\xff")
    report = documents.read_document_bytes(archive(outer=nested, readme=b"hello", extra=b"hidden"))
    assert report["files_truncated"] is True
    assert report["files"][1]["name"] == "outer/inner"
    assert report["files"][1]["skipped"] == "nested too deep"
    assert report["text"] == "--- readme ---\nhello"


def test_html_link_limit_preserves_table_text(monkeypatch):
    monkeypatch.setattr(documents, "MAX_LINKS", 1)
    page = documents.read_document_bytes(b'<html><td><a href="/a">one</a></td><td><a href="/b">two</a></td>', url=URL)
    assert page["links"] == [{"text": "one", "url": "https://news.example.test/a"}]
    assert page["text"] == "one | two |"
