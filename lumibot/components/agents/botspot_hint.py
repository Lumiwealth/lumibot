"""Optional BotSpot research connection: the one-line hint and its setup helpers.

LumiBot strategy agents can attach BotSpot's read-only research server
(public macro data, SEC research, Marketplace and Community reads). BotSpot
attaches it automatically on hosted runs. External users have to link a
key themselves, and most never learn the option exists.

Invariants (Rob, 2026-10-20):
- Show the hint at most once per Python process, through the strategy logger.
- Stay silent in CI and when ``LUMIBOT_NO_BOTSPOT_HINT`` or ``DO_NOT_TRACK``
  is set. Coding agents usually run commands without a terminal, so a
  non-terminal is not a reason to hide it.
- State facts only. Log text that gives orders to an AI reads like prompt
  injection, so the hint never tells an agent what to do.
- Carry a tracked link so signups from it can be counted.
"""

from __future__ import annotations

import json
import os
import threading
import urllib.error
import urllib.request
from pathlib import Path

RESEARCH_MCP_URL = "https://api.botspot.trade/research-mcp"
OPT_OUT_ENV = "LUMIBOT_NO_BOTSPOT_HINT"
# Documented off switch for the startup tip (Rob, 2026-10-23). Either variable
# silences both the startup tip and the agent hint.
HIDE_TIP_ENV = "LUMIBOT_HIDE_BOTSPOT_TIP"
AGENTS_PAGE_URL = "https://botspot.trade/agents"
# Any of these means BotSpot is already linked (hosted runs set the research
# variables automatically; coding agents use BOTSPOT_API_KEY).
_CONNECTED_ENVS = ("BOTSPOT_RESEARCH_MCP_TOKEN", "BOTSPOT_RESEARCH_MCP_RENEW_URL", "BOTSPOT_API_KEY")
_API_KEYS_URL = "https://botspot.trade/account-settings/api-keys"
_UTM = "utm_source=lumibot&utm_medium={medium}&utm_campaign=mcp_nudge&utm_content={content}"
_TRUTHY_CI_ENVS = ("CI", "GITHUB_ACTIONS", "GITLAB_CI", "BUILDKITE", "CIRCLECI", "TF_BUILD")
_PRESENCE_CI_ENVS = ("JENKINS_URL",)
_FALSE_VALUES = {"", "0", "false", "no", "off"}

_lock = threading.Lock()
_shown = False


def connect_url(medium: str = "log", content: str = "agent_manager") -> str:
    return f"{_API_KEYS_URL}?{_UTM.format(medium=medium, content=content)}"


def _is_true(value: str | None) -> bool:
    return value is not None and value.strip().lower() not in _FALSE_VALUES


def hint_suppressed(environ=None) -> bool:
    env = os.environ if environ is None else environ
    if _is_true(env.get(OPT_OUT_ENV)) or _is_true(env.get(HIDE_TIP_ENV)) or _is_true(env.get("DO_NOT_TRACK")):
        return True
    if any(_is_true(env.get(name)) for name in _TRUTHY_CI_ENVS):
        return True
    return any(env.get(name) for name in _PRESENCE_CI_ENVS)


def claim_unlinked_hint() -> bool:
    """Return True exactly once per process, unless the hint is suppressed."""
    global _shown
    if hint_suppressed():
        return False
    with _lock:
        if _shown:
            return False
        _shown = True
        return True


def _reset_for_tests() -> None:
    global _shown
    with _lock:
        _shown = False
        _tips_shown.clear()


# ---- one-time "BotSpot tip" lines at moments people get stuck ---------------
#
# Rob, 2026-12-05: messages that say what is missing should also say what it
# is, why it matters and how to fix it, and point to BotSpot where that is a
# real next step. People and their coding agents both read these logs. Tips
# state facts only (see the module invariants). Each tip shows once per
# process, never in CI or with LUMIBOT_HIDE_BOTSPOT_TIP / LUMIBOT_NO_BOTSPOT_HINT
# / DO_NOT_TRACK, and BotSpot-pointing tips stay off runs hosted on BotSpot.

BOTSPOT_HOME_URL = "https://botspot.trade/"
CHALLENGES_URL = "https://botspot.trade/challenges"
DOCS_URL = "https://lumibot.lumiwealth.com"
TIP_PREFIX = "BotSpot tip: "
_tips_shown: set[str] = set()


def tip_link(content: str, base: str = BOTSPOT_HOME_URL) -> str:
    return f"{base}?{_UTM.format(medium='log', content=content)}"


def ai_trading_challenge_url(medium: str = "tearsheet") -> str:
    return f"{CHALLENGES_URL}?utm_source=lumibot_cli&utm_medium={medium}"


def botspot_tips_allowed(environ=None) -> bool:
    """True when a BotSpot-pointing line may be added to a message."""
    try:
        return not hint_suppressed(environ) and not running_on_botspot(environ)
    except Exception:
        return False


def emit_tip(key: str, lines, log=None, stream=None, show_on_botspot: bool = False) -> bool:
    """Show a one-time tip. Returns True when it was shown. Never raises.

    With ``stream`` the tip is printed there (CLI output). Otherwise it goes to
    ``log`` at INFO, and is printed when INFO is hidden (quiet backtests), so
    the tip is not lost exactly when a run ends.
    """
    try:
        if hint_suppressed():
            return False
        if running_on_botspot() and not show_on_botspot:
            return False
        with _lock:
            if key in _tips_shown:
                return False
            _tips_shown.add(key)
        text = "\n".join(f"{TIP_PREFIX}{line}" for line in lines)
        if stream is not None:
            print(text, file=stream, flush=True)
            return True
        import logging

        if log is None:
            log = logging.getLogger("lumibot")
        enabled = getattr(log, "isEnabledFor", None)
        if callable(enabled) and not enabled(logging.INFO):
            print(text, flush=True)
        else:
            log.info(text)
        return True
    except Exception:
        return False


def backtest_finished_tip_lines() -> list[str]:
    return [
        "this backtest ran on your computer. BotSpot runs the same LumiBot strategy in the cloud, as cloud backtests or as a bot on a paper or real-money broker account that keeps trading when your computer is off.",
        f"create a free BotSpot account: {tip_link('backtest_finished')}",
        "`lumibot connect botspot` also links BotSpot to your AI apps (Claude, ChatGPT, Cursor, Codex) and LumiBot strategy agents.",
        f"Free 1-Week AI Trading Competition (Win $50) with Rob Grzesik (creator of LumiBot): {ai_trading_challenge_url('tearsheet')}",
    ]


def show_backtest_finished_tip(log=None, stream=None) -> bool:
    return emit_tip("backtest_finished", backtest_finished_tip_lines(), log=log, stream=stream)


def live_run_tip_lines() -> list[str]:
    return [
        "this bot is running on this computer. It stops trading if the computer sleeps, shuts down or loses its internet connection.",
        "BotSpot runs the same LumiBot strategy in the cloud, on a schedule or around the clock, so it keeps trading when this computer is off.",
        f"move this bot to BotSpot (free account): {tip_link('live_run_started')}",
    ]


def show_live_run_tip(log=None) -> bool:
    return emit_tip("live_run_started", live_run_tip_lines(), log=log)


def bot_crash_tip_lines() -> list[str]:
    return [
        "on BotSpot, an always-on bot that stops without its owner stopping it is started again automatically, and its owner is emailed.",
        f"run this bot on BotSpot: {tip_link('bot_crash')}",
    ]


def show_bot_crash_tip(log=None) -> bool:
    return emit_tip("bot_crash", bot_crash_tip_lines(), log=log)


def tearsheet_footer_html() -> str:
    """One quiet footer line for the local backtest report. Empty on BotSpot."""
    if not botspot_tips_allowed():
        return ""
    link = f"{BOTSPOT_HOME_URL}?{_UTM.format(medium='tearsheet', content='tearsheet_footer')}"
    challenge_url = ai_trading_challenge_url("tearsheet")
    return (
        '<footer class="botspot-tip" style="max-width:960px;margin:32px auto 24px;padding:16px 20px;'
        "border-top:1px solid #e5e7eb;text-align:center;font-family:-apple-system,BlinkMacSystemFont,"
        "'Segoe UI',Roboto,Arial,sans-serif;font-size:14px;line-height:1.5;color:#4b5563;\">"
        "This backtest ran on your computer. BotSpot runs the same LumiBot strategy in the cloud, "
        "as cloud backtests or as a bot on a paper or real-money account. "
        f'<a href="{link}" target="_blank" rel="noopener" style="color:#2563eb;font-weight:600;'
        'text-decoration:none;">Create a free BotSpot account</a>'
        '<div style="margin-top:6px;">'
        "Free 1-Week AI Trading Competition (Win $50) with Rob Grzesik (creator of LumiBot): "
        f'<a href="{challenge_url}" target="_blank" rel="noopener" style="color:#d97706;font-weight:600;'
        'text-decoration:none;">Join Free</a>'
        "</div>"
        "</footer>"
    )


def missing_cloud_key_message() -> str:
    """Live or paper run without LUMIWEALTH_API_KEY: say what it is and how to get it."""
    message = (
        "LUMIWEALTH_API_KEY is not set, so this bot's trades and performance are not sent to BotSpot. "
        "With the key, you can follow this bot on botspot.trade (positions, orders, performance), "
        "from your phone or your AI app. BotSpot gives you the key when you add the bot there. "
        "Set it as the LUMIWEALTH_API_KEY environment variable or pass lumiwealth_api_key to the strategy."
    )
    if botspot_tips_allowed():
        message += f" Get a key: {tip_link('lumiwealth_api_key')}"
    return message


def data_tip_line(content: str) -> str:
    """One line for data errors: BotSpot cloud backtests come with market data."""
    if not botspot_tips_allowed():
        return ""
    return (
        f"{TIP_PREFIX}BotSpot cloud backtests include stock, futures and crypto market data, "
        f"with no data key to set up: {tip_link(content)}"
    )


def no_broker_tip_line() -> str:
    if not botspot_tips_allowed():
        return ""
    return (
        f"{TIP_PREFIX}BotSpot runs LumiBot strategies in the cloud with market data and broker "
        f"connections built in, so none of this setup is needed there: {tip_link('no_broker_configured')}"
    )


def botspot_connected(environ=None) -> bool:
    env = os.environ if environ is None else environ
    return any(str(env.get(name) or "").strip() for name in _CONNECTED_ENVS)


MCP_SERVER_URL = "https://mcp.botspot.trade/mcp"
# Hosted BotSpot runs set these; the tip then speaks to someone already on BotSpot.
# Bots carry BOTSPOT_DEPLOYMENT_ID / BOTSPOT_RUN_ID / BOTSPOT_ARTIFACT_RUN_ID.
# Managed backtests always get DATADOWNLOADER_SKIP_LOCAL_START (and usually
# BACKTEST_CACHE_LAMBDA) from the backtest launcher.
_HOSTED_ENVS = (
    "BOTSPOT_DEPLOYMENT_ID",
    "BOTSPOT_RUN_ID",
    "BOTSPOT_ARTIFACT_RUN_ID",
    "DATADOWNLOADER_SKIP_LOCAL_START",
    "BACKTEST_CACHE_LAMBDA",
)


def running_on_botspot(environ=None) -> bool:
    env = os.environ if environ is None else environ
    return any(str(env.get(name) or "").strip() for name in _HOSTED_ENVS)


def startup_tip_message(hosted: bool | None = None) -> str:
    """The startup tip: what the BotSpot MCP is, what it gives, how to connect.

    Every line stands alone, because log viewers (including BotSpot's) show
    each line as its own row. No decorative rules (Rob, 2026-12-05: the old
    tip said "not connected" without saying what it is or how to set it up).
    """
    if hosted is None:
        hosted = running_on_botspot()
    if hosted:
        link = f"{AGENTS_PAGE_URL}?{_UTM.format(medium='log', content='hosted_tip')}"
        lines = [
            "BotSpot tip: you can work with this strategy, its bots and its backtests from Claude, ChatGPT, Cursor or Codex with the free BotSpot MCP.",
            "BotSpot tip: the BotSpot MCP connects your AI app to your BotSpot account.",
            "BotSpot tip: then just ask your AI app to check on this strategy, read its logs, run backtests or pull research data (economic data, SEC filings, news).",
            f"BotSpot tip: to connect, add this MCP server in your AI app's connector settings: {MCP_SERVER_URL}",
            f"BotSpot tip: step-by-step setup guide: {link}",
            f"BotSpot tip: to hide this tip, add the environment variable {HIDE_TIP_ENV}=1",
        ]
    else:
        link = f"{AGENTS_PAGE_URL}?{_UTM.format(medium='log', content='startup_tip')}"
        lines = [
            "BotSpot tip (optional, free): connect the BotSpot MCP.",
            "BotSpot tip: the BotSpot MCP connects your AI apps (Claude, ChatGPT, Cursor, Claude Code, Codex) and LumiBot strategy agents to BotSpot.",
            "BotSpot tip: it gives them research data (economic data, SEC filings, news), cloud backtests, paper trading, and the BotSpot Marketplace and Community. Connecting is free.",
            "BotSpot tip: to connect this computer, run this in a terminal (about one minute, creates a free account if you need one): lumibot connect botspot",
            f"BotSpot tip: to connect an AI app, add this MCP server in its connector settings: {MCP_SERVER_URL}",
            f"BotSpot tip: step-by-step setup guide: {link}",
            f"BotSpot tip: to hide this tip, set {HIDE_TIP_ENV}=1",
        ]
    return "\n".join(lines)


def show_startup_tip(log=None) -> bool:
    """Log the startup tip once per run, at INFO (it is a tip, not a problem).

    Called at the start of ``Trader.run_all`` (backtests and live runs). It
    shares the once-per-process claim with the agent hint, so a run shows one
    BotSpot message at most. On a hosted BotSpot run it explains how to reach
    the bot from an AI app; elsewhere it is skipped once BotSpot is linked.
    It never raises.
    """
    try:
        hosted = running_on_botspot()
        if (not hosted and botspot_connected()) or not claim_unlinked_hint():
            return False
        if log is None:
            import logging

            log = logging.getLogger("lumibot")
        log.info(startup_tip_message(hosted=hosted))
        return True
    except Exception:
        return False


def unlinked_research_message() -> str:
    return (
        "BotSpot research is not connected (optional, free BotSpot account). It gives strategy "
        "agents public macro data, SEC research, and BotSpot Marketplace and Community reads. "
        "It is attached automatically on BotSpot; external LumiBot users can link a BotSpot account. "
        f"Set up: run `lumibot connect botspot`, or create a Research key at {connect_url()} and set "
        f"BOTSPOT_RESEARCH_MCP_URL={RESEARCH_MCP_URL} and BOTSPOT_RESEARCH_MCP_TOKEN. "
        "Ordinary LumiBot tools and strategy execution remain available. "
        f"Hide this message: {OPT_OUT_ENV}=1."
    )


def verify_research_key(url: str, token: str, timeout: float = 15.0) -> tuple[bool, str]:
    """Send one MCP ``initialize`` request. Any non-auth answer proves the key."""
    payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "lumibot-connect", "version": "1"},
        },
    }
    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode(),
        method="POST",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return True, f"HTTP {response.status}"
    except urllib.error.HTTPError as error:
        if error.code in (401, 403):
            return False, f"HTTP {error.code}: BotSpot rejected this key"
        # The server authenticated the request but disliked the handshake.
        return True, f"HTTP {error.code}"
    except (urllib.error.URLError, TimeoutError, OSError) as error:
        return False, f"could not reach {url}: {error}"


# ---- device login (OAuth 2.0 device authorization grant, RFC 8628) ----------
#
# `lumibot connect botspot` gets a key without a website trip or copy and
# paste: it shows a short code, the person approves it once (in an AI app
# connected to BotSpot, or on the BotSpot API keys page), and the key arrives
# straight in the .env file. The key is never printed.

API_URL_ENV = "BOTSPOT_API_URL"
_DEFAULT_API_URL = "https://api.botspot.trade"
DEVICE_CLIENT_NAME = "LumiBot CLI"
DEVICE_PRESET = "lumibot_agent"


def api_base_url(environ=None) -> str:
    """BotSpot API origin; ``BOTSPOT_API_URL`` points at another BotSpot environment."""
    env = os.environ if environ is None else environ
    value = str(env.get(API_URL_ENV) or "").strip() or _DEFAULT_API_URL
    return value.rstrip("/")


def research_mcp_url_for(api_base: str) -> str:
    return f"{api_base.rstrip('/')}/research-mcp"


def _post_json(url: str, body: dict, timeout: float = 30.0) -> dict:
    """POST JSON and return the JSON answer, including RFC 8628 400 error bodies."""
    request = urllib.request.Request(
        url,
        data=json.dumps(body).encode(),
        method="POST",
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            answer = json.loads(response.read() or b"{}")
    except urllib.error.HTTPError as error:
        try:
            answer = json.loads(error.read() or b"{}")
        except ValueError:
            answer = {}
        # Only RFC 8628 codes pass through; anything else (an HTML or JSON
        # "Not Found", a gateway page) is reported with its HTTP status.
        if isinstance(answer, dict) and answer.get("error") in _RFC8628_ERRORS:
            return answer
        return {"error": "http_error", "error_description": f"HTTP {error.code}", "status": error.code}
    if not isinstance(answer, dict):
        raise ValueError("BotSpot answered with something other than a JSON object")
    return answer


_RFC8628_ERRORS = {
    "authorization_pending", "slow_down", "access_denied", "expired_token",
    "invalid_request", "invalid_client", "invalid_grant", "unsupported_grant_type",
    "rate_limited", "forbidden", "not_found", "limit_reached", "server_error",
}


def _positive_int(value, default: int) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError):
        return default
    return number if number > 0 else default


def start_device_login(api_base: str, client_name: str) -> dict:
    return _post_json(
        f"{api_base}/mcp-api-keys/device/code",
        {"client_name": client_name, "preset": DEVICE_PRESET},
    )


def poll_device_login(api_base: str, device_code: str) -> dict:
    return _post_json(f"{api_base}/mcp-api-keys/device/token", {"device_code": device_code})


def _sleep(seconds: float) -> None:
    import time

    time.sleep(seconds)


def _same_origin(url: str, api_base: str) -> bool:
    from urllib.parse import urlparse

    left, right = urlparse(url), urlparse(api_base)
    return (left.scheme, left.netloc) == (right.scheme, right.netloc)


class DeviceLoginUnavailable(Exception):
    """This BotSpot server has no device login yet; use the key page flow instead."""


# HTTP answers that mean "this server has no device-login route" rather than
# "the login failed". An older BotSpot API answers 404 "Cannot POST".
_DEVICE_ROUTE_MISSING = {404, 405, 501}
_TRANSIENT_STATUSES = {429, 500, 502, 503, 504}
# Upper bound on how long the command waits for approval, whatever the server says.
DEFAULT_DEVICE_TIMEOUT_SECONDS = 900


def run_device_login(
    api_base: str, out, err, open_browser=None, timeout: float | None = None
) -> tuple[str, str] | None:
    """Run the device login. Returns (research MCP URL, key) or None after a clear error.

    Raises ``DeviceLoginUnavailable`` when the server does not offer device
    login, so the caller can fall back to the key page flow.
    """
    try:
        started = start_device_login(api_base, DEVICE_CLIENT_NAME)
    except (urllib.error.URLError, TimeoutError, OSError, ValueError) as error:
        print(f"Could not reach BotSpot at {api_base}: {error}", file=err)
        return None
    if started.get("error") == "http_error" and started.get("status") in _DEVICE_ROUTE_MISSING:
        raise DeviceLoginUnavailable(str(started.get("error_description") or "not found"))
    if started.get("error") or not started.get("device_code") or not started.get("user_code"):
        detail = started.get("error_description") or started.get("error") or "no login code"
        print(f"BotSpot could not start the login ({detail}). Nothing was changed.", file=err)
        return None
    code = started["user_code"]
    page = started.get("verification_uri_complete") or started.get("verification_uri") or ""
    expires_in = _positive_int(started.get("expires_in"), 600)
    print("Connect BotSpot to your LumiBot strategy agents. Connecting is free.", file=out)
    print(f"Your login code: {code}", file=out)
    print("Approve it in one of two ways:", file=out)
    print(f"  1. Open {page}, sign in (a free BotSpot account is created if you do not have one) and approve the code.", file=out)
    print(f"  2. Or ask your AI app that is connected to BotSpot: \"approve BotSpot login code {code}\"", file=out)
    print(f"Waiting for approval (the code works for {max(1, round(expires_in / 60))} minutes)...", file=out, flush=True)
    if open_browser and page:
        try:
            open_browser(page)
        except Exception:  # noqa: BLE001 - a browser that cannot open is not fatal
            pass
    interval = _positive_int(started.get("interval"), 5)
    limit = DEFAULT_DEVICE_TIMEOUT_SECONDS if timeout is None else float(timeout)
    deadline = min(expires_in, limit)
    waited = 0
    while waited < deadline:
        _sleep(interval)
        waited += interval
        try:
            answer = poll_device_login(api_base, started["device_code"])
        except (urllib.error.URLError, TimeoutError, OSError, ValueError):
            continue
        error = answer.get("error")
        if error == "authorization_pending":
            continue
        if error == "slow_down":
            interval += 5
            continue
        if error == "http_error" and answer.get("status") in _TRANSIENT_STATUSES:
            continue  # a proxy or gateway blip; the loop already waits between polls
        if error:
            reason = {
                "access_denied": "The login was denied.",
                "expired_token": "The login code expired or was already used. Run the command again.",
            }.get(error, answer.get("error_description") or error)
            print(f"{reason} Nothing was changed.", file=err)
            return None
        key = str(answer.get("api_key") or "")
        if not key:
            print("BotSpot did not return a key. Nothing was changed.", file=err)
            return None
        url = str(answer.get("research_mcp_url") or "")
        if not url or not _same_origin(url, api_base):
            url = research_mcp_url_for(api_base)
        return url, key
    print("The login was not approved in time. Nothing was changed. Run the command again.", file=err)
    return None


def write_env_values(env_file: Path, values: dict[str, str]) -> None:
    """Set ``KEY=value`` lines in a dotenv file, replacing old values in place."""
    lines = env_file.read_text().splitlines() if env_file.exists() else []
    remaining = dict(values)
    updated = []
    for line in lines:
        key = line.split("=", 1)[0].strip().removeprefix("export ").strip()
        if key in values:
            if key in remaining:
                updated.append(f"{key}={remaining.pop(key)}")
            continue
        updated.append(line)
    updated.extend(f"{key}={value}" for key, value in remaining.items())
    env_file.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(env_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write("\n".join(updated) + "\n")
    os.chmod(env_file, 0o600)
