"""Unit tests covering lumibot.cli, lumibot.credentials, lumibot._lazy_imports, and lumibot._lazy_timezone."""

from __future__ import annotations

import builtins
import inspect
import os
import sys
import types
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import pytz

from lumibot import _lazy_imports, cli, credentials
from lumibot._lazy_imports import (
    LazyClassMeta,
    LazyLogger,
    LazyModule,
    LazyPytzTimezoneRef,
    LazyStrategyLogger,
    _configured_log_level,
    lazy_class,
    lazy_typing,
)
from lumibot._lazy_timezone import LazyPytzTimezone


# ===========================================================================
# 1. lumibot/_lazy_timezone.py
# ===========================================================================


class TestLazyPytzTimezone:
    def test_properties_utcoffset_dst_tzname_fromutc_localize_normalize(self):
        tz = LazyPytzTimezone("America/New_York")
        real_tz = pytz.timezone("America/New_York")

        assert tz.zone == "America/New_York"
        assert tz.key == "America/New_York"
        assert tz._timezone is None

        # None dt paths
        assert tz.utcoffset(None) == real_tz.utcoffset(None)
        assert tz._timezone is not None
        assert tz.dst(None) == real_tz.dst(None)
        assert tz.tzname(None) == real_tz.tzname(None)

        # dt with tzinfo is self
        dt_self = datetime(2025, 7, 1, 12, 0, tzinfo=tz)
        assert tz.utcoffset(dt_self) == real_tz.utcoffset(datetime(2025, 7, 1, 12, 0, tzinfo=real_tz))
        assert tz.dst(dt_self) == real_tz.dst(datetime(2025, 7, 1, 12, 0, tzinfo=real_tz))
        assert tz.tzname(dt_self) == real_tz.tzname(datetime(2025, 7, 1, 12, 0, tzinfo=real_tz))

        # dt with naive / other tzinfo
        dt_naive = datetime(2025, 1, 15, 12, 0)
        assert tz.utcoffset(dt_naive) == real_tz.utcoffset(dt_naive)
        assert tz.dst(dt_naive) == real_tz.dst(dt_naive)
        assert tz.tzname(dt_naive) == real_tz.tzname(dt_naive)

        # fromutc with tzinfo is self and with tzinfo is real_tz
        utc_self = datetime(2025, 7, 1, 16, 0, tzinfo=tz)
        utc_real = datetime(2025, 7, 1, 16, 0, tzinfo=real_tz)
        assert tz.fromutc(utc_self) == real_tz.fromutc(utc_real)
        assert tz.fromutc(utc_real) == real_tz.fromutc(utc_real)

        # localize and normalize
        localized = tz.localize(datetime(2025, 7, 1, 9, 30))
        assert localized == real_tz.localize(datetime(2025, 7, 1, 9, 30))
        assert tz.normalize(localized) == real_tz.normalize(localized)

    def test_dunder_methods_and_getattr(self):
        tz1 = LazyPytzTimezone("America/New_York")
        tz2 = LazyPytzTimezone("America/New_York")
        tz_utc = LazyPytzTimezone("UTC")
        real_ny = pytz.timezone("America/New_York")

        assert tz1.__class__ is real_ny.__class__
        assert str(tz1) == str(real_ny)
        assert repr(tz1) == repr(real_ny)
        assert tz1 == tz2
        assert tz1 == real_ny
        assert tz1 != tz_utc
        assert hash(tz1) == hash(real_ny)
        # __getattr__ forwards to underlying pytz timezone
        assert tz1._transition_info == real_ny._transition_info


# ===========================================================================
# 2. lumibot/_lazy_imports.py
# ===========================================================================


class TestLazyImports:
    def test_lazy_module_lifecycle(self, monkeypatch):
        dummy_mod = types.ModuleType("_dummy_lazy_target")
        dummy_mod.VALUE = 42
        dummy_mod.TEMP = "remove-me"
        monkeypatch.setitem(sys.modules, "_dummy_lazy_target", dummy_mod)

        lm = LazyModule("_dummy_lazy_target")
        assert super(LazyModule, lm).__getattribute__("_module") is None
        assert lm.VALUE == 42
        assert "VALUE" in dir(lm)

        # __setattr__ forwarded to target module
        lm.ADDED = 99
        assert dummy_mod.ADDED == 99

        # __setattr__ internal attr
        lm._module = dummy_mod
        assert super(LazyModule, lm).__getattribute__("_module") is dummy_mod

        # __delattr__ forwarded to target module
        del lm.TEMP
        assert not hasattr(dummy_mod, "TEMP")

        # __delattr__ internal attr
        del lm._module
        with pytest.raises(AttributeError):
            super(LazyModule, lm).__getattribute__("_module")

    def test_lazy_class_meta_and_subclassing(self, monkeypatch):
        dummy_mod = types.ModuleType("_dummy_lazy_cls_mod")

        class TargetThing:
            CLASS_ATTR = "hello"

            def __init__(self, x: int, y: str = "a"):
                self.x = x
                self.y = y

        class SubOfTarget(TargetThing):
            pass

        dummy_mod.TargetThing = TargetThing
        monkeypatch.setitem(sys.modules, "_dummy_lazy_cls_mod", dummy_mod)

        # Fresh proxy for repr before load, getattr, signature, dir, call
        proxy = lazy_class("_dummy_lazy_cls_mod", "TargetThing")
        assert repr(proxy) == "<lazy class _dummy_lazy_cls_mod.TargetThing>"
        assert proxy.CLASS_ATTR == "hello"
        assert repr(proxy) == repr(TargetThing)
        assert "CLASS_ATTR" in dir(proxy)
        assert list(inspect.signature(proxy).parameters.keys()) == ["x", "y"]

        inst = proxy(7, y="z")
        assert isinstance(inst, TargetThing)
        assert inst.x == 7 and inst.y == "z"

        # Fresh proxy for __instancecheck__ before and after load
        proxy_inst = lazy_class("_dummy_lazy_cls_mod", "TargetThing")
        assert isinstance(inst, proxy_inst)
        assert isinstance(inst, proxy_inst)  # already loaded branch
        assert not isinstance("nope", proxy_inst)

        # Fresh proxy for __subclasscheck__ before and after load
        proxy_sub = lazy_class("_dummy_lazy_cls_mod", "TargetThing")
        assert issubclass(SubOfTarget, proxy_sub)
        assert issubclass(SubOfTarget, proxy_sub)  # already loaded branch
        assert not issubclass(int, proxy_sub)

        # Subclassing a lazy class proxy with an extra mixin base
        class Mixin:
            tag = "mix"

        proxy_base = lazy_class("_dummy_lazy_cls_mod", "TargetThing")

        class Derived(proxy_base, Mixin):
            pass

        d = Derived(5)
        assert isinstance(d, TargetThing)
        assert d.tag == "mix"
        assert not isinstance(Derived, LazyClassMeta)

    def test_lazy_typing(self):
        lazy_list = lazy_typing("List")
        assert repr(lazy_list) == "<lazy typing.List>"
        assert lazy_list[int] == list[int] or str(lazy_list[int]).endswith("[int]")
        assert lazy_list.__origin__ is list

        lazy_tv = lazy_typing("TypeVar")
        t_var = lazy_tv("T")
        assert t_var.__name__ == "T"

        lazy_any = lazy_typing("Any")
        u1 = lazy_any | int
        u2 = int | lazy_any
        assert u1 == u2

    def test_configured_log_level_and_lazy_loggers(self, monkeypatch):
        monkeypatch.delenv("LUMIBOT_LOG_LEVEL", raising=False)
        assert _configured_log_level() == 20
        monkeypatch.setenv("LUMIBOT_LOG_LEVEL", "debug")
        assert _configured_log_level() == 10
        monkeypatch.setenv("LUMIBOT_LOG_LEVEL", "BOGUS")
        assert _configured_log_level() == 20

        # Prepare fake lumibot_logger module and hide real one first
        fake_logger_obj = MagicMock()
        fake_logger_obj.isEnabledFor.return_value = True
        fake_logger_obj.custom_prop = "ok"

        fake_strat_logger_obj = MagicMock()
        fake_strat_logger_obj.isEnabledFor.return_value = True
        fake_strat_logger_obj.custom_prop = "strat-ok"

        fake_mod = types.ModuleType("lumibot.tools.lumibot_logger")
        fake_mod.get_logger = MagicMock(return_value=fake_logger_obj)
        fake_mod.get_strategy_logger = MagicMock(return_value=fake_strat_logger_obj)

        # Temporarily remove lumibot.tools.lumibot_logger from sys.modules
        saved = sys.modules.pop("lumibot.tools.lumibot_logger", None)
        monkeypatch.setenv("LUMIBOT_LOG_LEVEL", "INFO")
        try:
            ll = LazyLogger("test.mod")
            assert ll.isEnabledFor(10) is False
            assert ll.isEnabledFor(20) is True
            # Debug below INFO should not load logger
            ll.debug("ignored")
            assert ll._logger is None

            sl = LazyStrategyLogger("test.strat", "S1")
            assert sl.isEnabledFor(10) is False
            assert sl.isEnabledFor(30) is True
            sl.debug("ignored")
            assert sl._logger is None
            sl.update_strategy_name("S2")
            assert sl._strategy_name == "S2"
            assert sl._logger is None

            # Now install fake module and trigger loads
            sys.modules["lumibot.tools.lumibot_logger"] = fake_mod
            ll.info("hello")
            ll.debug("now loaded")
            ll.warning("warn")
            ll.error("err")
            ll.exception("boom")
            assert ll.isEnabledFor(10) is True
            assert ll.custom_prop == "ok"
            fake_logger_obj.info.assert_called_once_with("hello")
            fake_logger_obj.debug.assert_called_once_with("now loaded")
            fake_logger_obj.warning.assert_called_once_with("warn")
            assert fake_logger_obj.error.call_count == 2

            sl.info("s-info")
            sl.debug("s-debug")
            sl.warning("s-warn")
            sl.error("s-err")
            sl.exception("s-exc")
            assert sl.isEnabledFor(10) is True
            sl.update_strategy_name("S3")
            fake_strat_logger_obj.update_strategy_name.assert_called_once_with("S3")
            assert sl.custom_prop == "strat-ok"
        finally:
            sys.modules.pop("lumibot.tools.lumibot_logger", None)
            if saved is not None:
                sys.modules["lumibot.tools.lumibot_logger"] = saved

    def test_lazy_pytz_timezone_ref_and_module_getattr(self):
        ref1 = LazyPytzTimezoneRef("America/New_York")
        ref2 = LazyPytzTimezoneRef("America/New_York")
        real_ny = pytz.timezone("America/New_York")

        assert repr(ref1) == "<lazy timezone America/New_York>"
        assert ref1.zone == "America/New_York"
        assert ref1.__class__ is real_ny.__class__
        assert str(ref1) == str(real_ny)
        assert ref1 == ref2
        assert ref1 == real_ny
        assert hash(ref1) == hash(real_ny)

        class Holder:
            tz = LazyPytzTimezoneRef("UTC")

        assert Holder.tz == pytz.timezone("UTC")
        assert Holder().tz == pytz.timezone("UTC")

        # Module __getattr__
        assert _lazy_imports.__getattr__("LazyPytzTimezone") is LazyPytzTimezone
        with pytest.raises(AttributeError):
            _lazy_imports.__getattr__("DoesNotExist")


# ===========================================================================
# 3. lumibot/cli.py
# ===========================================================================


class TestCLI:
    def test_helpers_class_name_version_percent_tearsheet(self, tmp_path, monkeypatch):
        assert cli._class_name(Path("my-great_bot")) == "MyGreatBot"
        assert cli._class_name(Path("123bot")) == "Strategy123bot"
        assert cli._class_name(Path("---")) == "Strategy"

        # _package_version normal, empty, and exception
        assert cli._package_version() != ""
        import lumibot

        monkeypatch.setattr(lumibot, "__version__", "")
        assert cli._package_version() == "unknown"

        real_import = builtins.__import__

        def fail_lumibot(name, *args, **kwargs):
            if name == "lumibot":
                raise RuntimeError("boom")
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", fail_lumibot)
        assert cli._package_version() == "unknown"
        monkeypatch.setattr(builtins, "__import__", real_import)

        # _percent
        assert cli._percent(0.1234) == "12.34%"
        assert cli._percent("bad") is None
        assert cli._percent(None) is None

        # _latest_tearsheet: missing dir, present files, OSError
        monkeypatch.chdir(tmp_path)
        assert cli._latest_tearsheet() is None
        logs = tmp_path / "logs"
        logs.mkdir()
        f1 = logs / "a_tearsheet.html"
        f2 = logs / "b_tearsheet.html"
        f1.write_text("1")
        f2.write_text("2")
        os.utime(f1, (1000, 1000))
        os.utime(f2, (2000, 2000))
        assert cli._latest_tearsheet() == Path("logs/b_tearsheet.html")

        monkeypatch.setattr(Path, "glob", lambda self, pattern: (_ for _ in ()).throw(OSError("perm")))
        assert cli._latest_tearsheet() is None

    def test_cmd_init_all_branches(self, tmp_path, capsys, monkeypatch):
        # Unknown template
        rc = cli.main(["init", str(tmp_path / "bad"), "--template", "rust"])
        assert rc == 2
        assert "Unknown template" in capsys.readouterr().err

        # Python template creation
        proj = tmp_path / "my-bot"
        rc = cli.main(["init", str(proj)])
        assert rc == 0
        assert (proj / "strategy.py").exists()
        assert (proj / "README.md").exists()
        assert (proj / "AGENTS.md").exists()
        assert "class MyBot(Strategy)" in (proj / "strategy.py").read_text()

        # Existing without --force fails
        rc = cli.main(["init", str(proj)])
        assert rc == 1
        assert "already exists" in capsys.readouterr().err

        # Existing with --force overwrites strategy.py (AI template) but preserves AGENTS.md
        (proj / "AGENTS.md").write_text("CUSTOM AGENTS")
        rc = cli.main(["init", str(proj), "--template", "ai", "--force"])
        assert rc == 0
        assert "self.agents.create" in (proj / "strategy.py").read_text()
        assert (proj / "AGENTS.md").read_text() == "CUSTOM AGENTS"

        # OSError during write returns 1
        monkeypatch.setattr(Path, "mkdir", lambda *a, **kw: (_ for _ in ()).throw(OSError("disk full")))
        rc = cli.main(["init", str(tmp_path / "fail-bot")])
        assert rc == 1
        assert "Could not write to" in capsys.readouterr().err

    def test_load_strategy_class_all_branches(self, tmp_path):
        # Syntax error
        syn = tmp_path / "syn.py"
        syn.write_text("def broken(:\n    pass\n")
        with pytest.raises(cli.StrategyFileError, match="syntax error"):
            cli._load_strategy_class(syn)

        # Runtime import error
        rt = tmp_path / "rt.py"
        rt.write_text("raise RuntimeError('kaboom')\n")
        with pytest.raises(cli.StrategyFileError, match="RuntimeError: kaboom"):
            cli._load_strategy_class(rt)

        # No Strategy subclass
        empty = tmp_path / "empty.py"
        empty.write_text("X = 1\n")
        with pytest.raises(cli.StrategyFileError, match="No Strategy subclass"):
            cli._load_strategy_class(empty)

        # Multiple subclasses -> deterministic alphabetical first
        valid = tmp_path / "valid.py"
        valid.write_text(
            "from lumibot.strategies.strategy import Strategy\n"
            "class ZetaStrat(Strategy):\n    pass\n"
            "class AlphaStrat(Strategy):\n    pass\n"
        )
        cls = cli._load_strategy_class(valid)
        assert cls.__name__ == "AlphaStrat"

    def test_cmd_backtest_and_report_backtest(self, tmp_path, capsys, monkeypatch):
        # Missing project
        assert cli.main(["backtest", str(tmp_path / "missing")]) == 1

        proj = tmp_path / "bt-bot"
        cli.main(["init", str(proj)])

        # Invalid days / budget
        assert cli.main(["backtest", str(proj), "--days", "0"]) == 2
        assert cli.main(["backtest", str(proj), "--budget", "-10"]) == 2

        # StrategyFileError
        (proj / "strategy.py").write_text("X = 1\n")
        assert cli.main(["backtest", str(proj)]) == 1

        # Happy path with full metrics & tearsheet
        monkeypatch.chdir(tmp_path)
        (tmp_path / "logs").mkdir()
        (tmp_path / "logs" / "r_tearsheet.html").write_text("<html/>")

        fake_cls = MagicMock()
        fake_cls.__name__ = "FakeStrat"
        fake_cls.backtest.return_value = {
            "total_return": 0.25,
            "cagr": 0.12,
            "max_drawdown": {"drawdown": -0.05},
        }
        monkeypatch.setattr(cli, "_load_strategy_class", lambda path: fake_cls)
        tip_mock = MagicMock()
        monkeypatch.setattr("lumibot.components.agents.botspot_hint.show_backtest_finished_tip", tip_mock)

        capsys.readouterr()
        rc = cli.main(["backtest", str(proj), "--days", "30", "--budget", "5000"])
        assert rc == 0
        out = capsys.readouterr().out
        assert "25.00%" in out
        assert "12.00%" in out
        assert "-5.00%" in out
        assert "Open the report:" in out
        tip_mock.assert_called_once()

        # _report_backtest with non-dict / empty metrics and no tearsheet
        monkeypatch.setattr(cli, "_latest_tearsheet", lambda: None)
        cli._report_backtest(None)
        assert "No metrics were returned" in capsys.readouterr().out

    def test_cmd_run_all_branches(self, tmp_path, capsys, monkeypatch):
        assert cli.main(["run", str(tmp_path / "nope"), "--paper"]) == 1

        proj = tmp_path / "run-bot"
        cli.main(["init", str(proj)])

        assert cli.main(["run", str(proj), "--paper", "--live"]) == 2
        assert cli.main(["run", str(proj)]) == 2
        assert cli.main(["run", str(proj), "--live"]) == 2

        # Missing Alpaca keys
        monkeypatch.delenv("ALPACA_API_KEY", raising=False)
        monkeypatch.delenv("ALPACA_API_SECRET", raising=False)
        assert cli.main(["run", str(proj), "--paper"]) == 1
        assert "ALPACA_API_KEY" in capsys.readouterr().err

        # StrategyFileError
        monkeypatch.setenv("ALPACA_API_KEY", "k")
        monkeypatch.setenv("ALPACA_API_SECRET", "s")
        (proj / "strategy.py").write_text("X = 1\n")
        assert cli.main(["run", str(proj), "--paper"]) == 1

        # Happy path --paper and --live --yes
        fake_broker = MagicMock()
        fake_alpaca_cls = MagicMock(return_value=fake_broker)
        fake_trader = MagicMock()
        fake_trader_cls = MagicMock(return_value=fake_trader)
        fake_strat_instance = MagicMock()
        fake_strat_cls = MagicMock(return_value=fake_strat_instance)

        monkeypatch.setattr(cli, "_load_strategy_class", lambda path: fake_strat_cls)
        monkeypatch.setattr("lumibot.brokers.Alpaca", fake_alpaca_cls)
        monkeypatch.setattr("lumibot.traders.Trader", fake_trader_cls)

        assert cli.main(["run", str(proj), "--paper"]) == 0
        assert fake_alpaca_cls.call_args[0][0]["PAPER"] is True
        fake_trader.add_strategy.assert_called_once_with(fake_strat_instance)
        fake_trader.run_all.assert_called_once()

        assert cli.main(["run", str(proj), "--live", "--yes"]) == 0
        assert fake_alpaca_cls.call_args[0][0]["PAPER"] is False

    def test_cmd_demo_and_version_and_no_command(self, capsys, monkeypatch):
        # No command prints help and returns 2
        assert cli.main([]) == 2
        assert "Get started:" in capsys.readouterr().out

        # version
        assert cli.main(["version"]) == 0
        assert capsys.readouterr().out.startswith("lumibot ")

        # demo invalid args
        assert cli.main(["demo", "--days", "0"]) == 2
        assert cli.main(["demo", "--budget", "0"]) == 2

        # demo happy path
        fake_cls = MagicMock()
        fake_cls.__name__ = "LumibotDemo"
        fake_cls.backtest.return_value = {"total_return": 0.1}
        monkeypatch.setattr(cli, "_load_strategy_class", lambda path: fake_cls)
        monkeypatch.setattr(cli, "_latest_tearsheet", lambda: None)
        monkeypatch.setattr("lumibot.components.agents.botspot_hint.show_backtest_finished_tip", MagicMock())

        rc = cli.main(["demo", "--days", "15", "--budget", "2500"])
        assert rc == 0
        out = capsys.readouterr().out
        assert "Now make it yours:" in out

    def test_cmd_connect_all_flows(self, tmp_path, capsys, monkeypatch):
        from lumibot.components.agents import botspot_hint

        env_file = tmp_path / ".env"
        saved_writes = []
        monkeypatch.setattr(
            botspot_hint,
            "write_env_values",
            lambda path, vals: saved_writes.append((path, vals)),
        )
        opened_urls = []
        monkeypatch.setattr("webbrowser.open", lambda url: opened_urls.append(url) or True)

        # 1. Device login happy path with TTY browser open + verify ok
        monkeypatch.setattr(sys.stdin, "isatty", lambda: True)
        monkeypatch.setattr(
            botspot_hint,
            "run_device_login",
            lambda api_base, out, err, opener, timeout=None: ("https://api.botspot.trade/research-mcp", "key-issued"),
        )
        monkeypatch.setattr(botspot_hint, "verify_research_key", lambda url, key: (True, "ok"))

        rc = cli.main(["connect", "botspot", "--env-file", str(env_file)])
        assert rc == 0
        assert saved_writes[-1][1]["BOTSPOT_RESEARCH_MCP_TOKEN"] == "key-issued"

        # 2. Device login returns issued key that fails verification
        monkeypatch.setattr(botspot_hint, "verify_research_key", lambda url, key: (False, "401"))
        rc = cli.main(["connect", "botspot", "--env-file", str(env_file), "--no-browser"])
        assert rc == 1
        assert "revoke that key" in capsys.readouterr().err

        # 3. Device login returns None (cancelled/timed out)
        monkeypatch.setattr(botspot_hint, "run_device_login", lambda *a, **kw: None)
        assert cli.main(["connect", "botspot", "--env-file", str(env_file), "--no-browser"]) == 1

        # 4. DeviceLoginUnavailable -> non-TTY falls back and asks for --token (exit 2)
        def raise_unavail(*a, **kw):
            raise botspot_hint.DeviceLoginUnavailable("no endpoint")

        monkeypatch.setattr(botspot_hint, "run_device_login", raise_unavail)
        monkeypatch.setattr(sys.stdin, "isatty", lambda: False)
        assert cli.main(["connect", "botspot", "--env-file", str(env_file)]) == 2
        assert "--token" in capsys.readouterr().err

        # 5. --paste with TTY + browser open + empty getpass -> exit 2
        monkeypatch.setattr(sys.stdin, "isatty", lambda: True)
        monkeypatch.setattr("getpass.getpass", lambda prompt: "   ")
        opened_urls.clear()
        assert cli.main(["connect", "botspot", "--paste", "--env-file", str(env_file)]) == 2
        assert len(opened_urls) == 1
        assert "No key entered" in capsys.readouterr().err

        # 6. --paste with TTY + getpass returns key -> verified ok -> exit 0
        monkeypatch.setattr("getpass.getpass", lambda prompt: "pasted-key")
        monkeypatch.setattr(botspot_hint, "verify_research_key", lambda url, key: (True, "ok"))
        assert cli.main(["connect", "botspot", "--paste", "--no-browser", "--env-file", str(env_file)]) == 0
        assert saved_writes[-1][1]["BOTSPOT_RESEARCH_MCP_TOKEN"] == "pasted-key"

        # 7. --token directly with custom --api-url and verify failure -> exit 1
        monkeypatch.setattr(botspot_hint, "verify_research_key", lambda url, key: (False, "bad key"))
        rc = cli.main(
            [
                "connect",
                "botspot",
                "--token",
                "manual-key",
                "--api-url",
                "https://custom.botspot.trade/",
                "--env-file",
                str(env_file),
            ]
        )
        assert rc == 1
        assert "key check failed" in capsys.readouterr().err


# ===========================================================================
# 4. lumibot/credentials.py
# ===========================================================================


_CRED_CODE = compile(Path(credentials.__file__).read_text(encoding="utf-8"), credentials.__file__, "exec")

_CRED_ENV_PREFIXES = (
    "IS_BACKTESTING",
    "BACKTESTING_",
    "LUMIBOT_",
    "HIDE_",
    "STRATEGY_",
    "MARKET",
    "LIVE_CONFIG",
    "DISCORD_",
    "SHOW_",
    "ACCOUNT_HISTORY_",
    "DB_CONNECTION_",
    "LOG_BACKTEST_",
    "POLYGON_",
    "THETADATA_",
    "DATABENTO_",
    "ALPACA_",
    "KALSHI_",
    "POLYMARKET_",
    "TRADIER_",
    "KRAKEN_",
    "COINBASE_",
    "WEEX_",
    "INTERACTIVE_BROKERS_",
    "IB_",
    "RUNNING_ON_SERVER",
    "IBEAM_",
    "TRADOVATE_",
    "SCHWAB_",
    "BITUNIX_",
    "PROJECTX_",
    "LUMIWEALTH_",
    "TRADING_BROKER",
    "DATA_SOURCE",
    "TASTYTRADE_",
    "WEBULL_",
    "PUBLIC_",
    "METAMASK_",
)


def _exec_credentials_module(monkeypatch, env_overrides: dict[str, str | None], *, fake_brokers=None, fake_data_sources=None):
    """Execute pre-compiled lumibot/credentials.py in an isolated module object so
    sys.modules['lumibot.credentials'] is never mutated, while coverage tracks
    every module-level line and branch of lumibot/credentials.py."""
    for k in list(os.environ.keys()):
        if any(k == p or k.startswith(p) for p in _CRED_ENV_PREFIXES):
            monkeypatch.delenv(k, raising=False)

    monkeypatch.setenv("LUMIBOT_DISABLE_DOTENV", "1")
    for k, v in env_overrides.items():
        if v is None:
            monkeypatch.delenv(k, raising=False)
        else:
            monkeypatch.setenv(k, v)

    if fake_brokers is not None:
        for attr, val in fake_brokers.items():
            monkeypatch.setattr("lumibot.brokers." + attr, val, raising=False)
    if fake_data_sources is not None:
        for attr, val in fake_data_sources.items():
            monkeypatch.setattr("lumibot.data_sources." + attr, val, raising=False)

    mod_name = "lumibot._cov_credentials_sandbox"
    mod = types.ModuleType(mod_name)
    mod.__file__ = credentials.__file__
    mod.__package__ = "lumibot"
    sys.modules[mod_name] = mod
    try:
        exec(_CRED_CODE, mod.__dict__)
        return mod
    finally:
        sys.modules.pop(mod_name, None)


def _make_stub_brokers_and_ds():
    """Return mock broker and data source factories that never hit the network."""
    brokers = {}
    for bname in (
        "Alpaca",
        "Tastytrade",
        "Webull",
        "Public",
        "Tradier",
        "Ccxt",
        "InteractiveBrokers",
        "InteractiveBrokersREST",
        "Tradovate",
        "Schwab",
        "Bitunix",
        "MetaMask",
        "Kalshi",
        "Polymarket",
        "ProjectX",
    ):
        def _make_broker(name_capture=bname):
            def _factory(*args, **kwargs):
                inst = SimpleNamespace(
                    name=name_capture,
                    args=args,
                    kwargs=kwargs,
                    data_source=SimpleNamespace(kind=f"{name_capture}DS"),
                    client=f"{name_capture}_client",
                    _client=f"{name_capture}_priv_client",
                    api=f"{name_capture}_api",
                )
                return inst

            return _factory

        brokers[bname] = _make_broker()

    data_sources = {}
    for dsname in (
        "AlpacaData",
        "TastytradeData",
        "WebullData",
        "PublicData",
        "TradierData",
        "CcxtData",
        "InteractiveBrokersData",
        "InteractiveBrokersRESTData",
        "PolygonData",
        "YahooData",
        "SchwabData",
        "MetaMaskData",
        "KalshiData",
        "PolymarketData",
        "ThetaData",
        "DataBentoData",
        "BitunixData",
        "ProjectXData",
    ):
        def _make_ds(name_capture=dsname):
            def _factory(*args, **kwargs):
                inst = SimpleNamespace(
                    ds_name=name_capture,
                    args=args,
                    kwargs=kwargs,
                    client=None,
                    limits=None,
                )
                inst.set_client = lambda c: setattr(inst, "client", c)
                inst._update_datetime_limits = lambda s, e: setattr(inst, "limits", (s, e))
                return inst

            return _factory

        data_sources[dsname] = _make_ds()

    return brokers, data_sources


class TestCredentialsHelpers:
    def test_flag_and_config_helpers(self, monkeypatch):
        monkeypatch.setenv("LUMIBOT_SCHEDULED_EXECUTION", "true")
        monkeypatch.delenv("LUMIBOT_CONNECT_STREAM", raising=False)
        monkeypatch.delenv("LUMIBOT_START_ORDERS_THREAD", raising=False)
        monkeypatch.delenv("LUMIBOT_LAZY_CREDENTIALS", raising=False)

        assert credentials._scheduled_execution_requested() is True
        assert credentials._connect_stream_on_init() is False
        assert credentials._start_orders_thread_on_init() is False
        assert credentials._defer_default_credentials() is True

        monkeypatch.setenv("LUMIBOT_CONNECT_STREAM", "yes")
        monkeypatch.setenv("LUMIBOT_START_ORDERS_THREAD", "1")
        monkeypatch.setenv("LUMIBOT_LAZY_CREDENTIALS", "false")
        assert credentials._connect_stream_on_init() is True
        assert credentials._start_orders_thread_on_init() is True
        assert credentials._defer_default_credentials() is False

        monkeypatch.setenv("BACKTESTING_QUIET_LOGS", "1")
        monkeypatch.setenv("LUMIBOT_DISABLE_DOTENV_LOCAL", "on")
        assert credentials._quiet_backtest_logs_requested() is True
        assert credentials._disable_dotenv_local_requested() is True

        assert credentials._parse_datetime("2025-01-15").year == 2025
        assert "hello" in credentials._colored("hello", "green")

        # Config builders
        monkeypatch.setenv("METAMASK_MODE", "spot")
        assert credentials._metamask_config()["MODE"] == "spot"
        monkeypatch.setenv("TASTYTRADE_ACCOUNT_NUMBER", "TT1")
        assert credentials._tastytrade_config()["ACCOUNT_NUMBER"] == "TT1"
        monkeypatch.setenv("WEBULL_APP_KEY", "WK1")
        assert credentials._webull_config()["APP_KEY"] == "WK1"
        monkeypatch.setenv("PUBLIC_API_SECRET", "PS1")
        assert credentials._public_config()["API_SECRET"] == "PS1"

        # *_data_for_broker reuse vs create new
        _, ds = _make_stub_brokers_and_ds()
        for attr, val in ds.items():
            monkeypatch.setattr("lumibot.data_sources." + attr, val, raising=False)

        tt_broker = SimpleNamespace(name="Tastytrade", data_source="reused-tt")
        assert credentials._tastytrade_data_for_broker(tt_broker) == "reused-tt"
        assert credentials._tastytrade_data_for_broker(None).ds_name == "TastytradeData"

        wb_broker = SimpleNamespace(name="Webull", data_source="reused-wb")
        assert credentials._webull_data_for_broker(wb_broker) == "reused-wb"
        assert credentials._webull_data_for_broker(None).ds_name == "WebullData"

        pub_broker = SimpleNamespace(name="Public", data_source="reused-pub")
        assert credentials._public_data_for_broker(pub_broker) == "reused-pub"
        assert credentials._public_data_for_broker(None).ds_name == "PublicData"

    def test_find_and_load_dotenv(self, tmp_path, monkeypatch):
        # Clear any pre-set test env keys
        monkeypatch.delenv("TEST_COV_DOTENV_A", raising=False)
        monkeypatch.delenv("TEST_COV_DOTENV_B", raising=False)
        monkeypatch.delenv("LUMIBOT_DISABLE_DOTENV_LOCAL", raising=False)
        monkeypatch.delenv("BACKTESTING_QUIET_LOGS", raising=False)

        sub = tmp_path / "a" / "b"
        sub.mkdir(parents=True)
        script_file = sub / "run.py"
        script_file.write_text("# test")

        (tmp_path / ".env").write_text("TEST_COV_DOTENV_A=from_env\nTEST_COV_DOTENV_B=from_env\n")
        (tmp_path / ".env.local").write_text("TEST_COV_DOTENV_B=from_local\n")

        # Passing a file path walks up to tmp_path and loads both .env and .env.local
        assert credentials.find_and_load_dotenv(str(script_file)) is True
        assert os.environ.get("TEST_COV_DOTENV_A") == "from_env"
        assert os.environ.get("TEST_COV_DOTENV_B") == "from_local"

        # Clean up loaded vars and test quiet logs + disabled .env.local
        monkeypatch.delenv("TEST_COV_DOTENV_A", raising=False)
        monkeypatch.delenv("TEST_COV_DOTENV_B", raising=False)
        monkeypatch.setenv("BACKTESTING_QUIET_LOGS", "true")
        monkeypatch.setenv("LUMIBOT_DISABLE_DOTENV_LOCAL", "true")
        assert credentials.find_and_load_dotenv(str(sub)) is True
        assert os.environ.get("TEST_COV_DOTENV_B") == "from_env"

        # Quiet logs with .env.local enabled
        monkeypatch.delenv("LUMIBOT_DISABLE_DOTENV_LOCAL", raising=False)
        assert credentials.find_and_load_dotenv(str(sub)) is True
        assert os.environ.get("TEST_COV_DOTENV_B") == "from_local"

        # Root with no .env returns False
        isolated = tmp_path / "no_env_check"
        isolated.mkdir()
        monkeypatch.setattr(os.path, "isfile", lambda p: False)
        assert credentials.find_and_load_dotenv(str(isolated)) is False

    def test_projectx_and_generic_ccxt_helpers(self, monkeypatch):
        for k in list(os.environ.keys()):
            if k.startswith("PROJECTX_"):
                monkeypatch.delenv(k, raising=False)

        assert credentials.get_available_projectx_firms() == []
        assert credentials.get_projectx_config() == {}

        # Empty firm name key (PROJECTX__API_KEY) is skipped
        monkeypatch.setenv("PROJECTX__API_KEY", "ignored")
        assert credentials.get_available_projectx_firms() == []
        monkeypatch.delenv("PROJECTX__API_KEY", raising=False)

        monkeypatch.setenv("PROJECTX_TOPSTEPX_API_KEY", "px-key")
        monkeypatch.setenv("PROJECTX_TOPSTEPX_USERNAME", "px-user")
        assert "TOPSTEPX" in credentials.get_available_projectx_firms()
        cfg = credentials.get_projectx_config()
        assert cfg["firm"] == "TOPSTEPX"
        assert cfg["base_url"] == "https://api.topstepx.com/"
        assert cfg["streaming_base_url"] == "https://rtc.topstepx.com/"

        # Explicit override URLs
        monkeypatch.setenv("PROJECTX_TOPSTEPX_BASE_URL", "https://custom.px/")
        monkeypatch.setenv("PROJECTX_TOPSTEPX_STREAMING_BASE_URL", "https://rtc.custom.px/")
        cfg2 = credentials.get_projectx_config("topstepx")
        assert cfg2["base_url"] == "https://custom.px/"
        assert cfg2["streaming_base_url"] == "https://rtc.custom.px/"

        # Generic CCXT helpers
        monkeypatch.setattr(
            "lumibot.tools.ccxt_exchange_catalog.is_generic_ccxt_broker_name",
            lambda name: name == "okx",
        )
        assert credentials._is_generic_ccxt_name("okx") is True
        assert credentials._is_generic_ccxt_name("unknown_xyz") is False

        monkeypatch.setattr(
            "lumibot.tools.ccxt_exchange_catalog.resolve_ccxt_exchange_id",
            lambda name: "okx" if name == "okx" else None,
        )
        monkeypatch.setattr(
            "lumibot.tools.ccxt_exchange_catalog.build_ccxt_config_from_env",
            lambda eid, env=None: {"exchange_id": eid, "sandbox": False},
        )
        monkeypatch.setattr("lumibot.tools.ccxt_exchange_catalog.validate_ccxt_config", lambda eid, cfg: None)

        assert credentials.generic_ccxt_config("okx")["exchange_id"] == "okx"
        with pytest.raises(ValueError, match="not an exchange id"):
            credentials.generic_ccxt_config("not-real")

        brokers, ds = _make_stub_brokers_and_ds()
        monkeypatch.setattr("lumibot.brokers.Ccxt", brokers["Ccxt"])
        monkeypatch.setattr("lumibot.data_sources.CcxtData", ds["CcxtData"])

        ccxt_broker = credentials._generic_ccxt_broker("okx", connect_stream=False)
        assert ccxt_broker.name == "Ccxt"

        monkeypatch.setattr(
            "lumibot.tools.ccxt_exchange_catalog.exchange_capabilities",
            lambda eid: {"sandbox": False},
        )
        ccxt_ds = credentials._generic_ccxt_data_source("okx")
        assert ccxt_ds.ds_name == "CcxtData"

        # Sandbox requested when exchange has no sandbox -> ValueError
        monkeypatch.setattr(
            "lumibot.tools.ccxt_exchange_catalog.build_ccxt_config_from_env",
            lambda eid, env=None: {"exchange_id": eid, "sandbox": True},
        )
        with pytest.raises(ValueError, match="has no testnet/sandbox"):
            credentials._generic_ccxt_data_source("okx")


class TestCredentialsModuleLevelAndBuildLive:
    def test_module_level_env_parsing_and_lazy_getattr(self, tmp_path, monkeypatch):
        brokers, ds = _make_stub_brokers_and_ds()

        # 1. Invalid booleans, invalid JSON, non-dict JSON, deprecated DB env, dotenv disabled
        mod = _exec_credentials_module(
            monkeypatch,
            {
                "IS_BACKTESTING": "maybe",
                "BACKTESTING_START": "2025-01-01",
                "BACKTESTING_END": "2025-01-31",
                "LUMIBOT_STRATEGY_PARAMETERS": "[1, 2, 3]",
                "HIDE_TRADES": "maybe",
                "HIDE_POSITIONS": "maybe",
                "ACCOUNT_HISTORY_DB_CONNECTION_STR": "sqlite:///old.db",
                "DB_CONNECTION_STR": "sqlite:///new.db",
                "BACKTESTING_QUIET_LOGS": "maybe",
            },
            fake_brokers=brokers,
            fake_data_sources=ds,
        )
        assert mod.IS_BACKTESTING is False
        assert mod.BACKTESTING_START.year == 2025
        assert mod.BACKTESTING_END.day == 31
        assert mod.STRATEGY_PARAMETERS is None
        assert mod.HIDE_TRADES is False
        assert mod.HIDE_POSITIONS is False
        assert mod.DB_CONNECTION_STR == "sqlite:///new.db"
        assert mod.BACKTESTING_QUIET_LOGS is None

        # 2. Valid JSON dict, BACKTESTING_PARAMETERS fallback, True booleans, IS_BACKTESTING=true
        mod2 = _exec_credentials_module(
            monkeypatch,
            {
                "IS_BACKTESTING": "true",
                "BACKTESTING_PARAMETERS": '{"k": 1}',
                "HIDE_TRADES": "true",
                "HIDE_POSITIONS": "true",
                "BACKTESTING_QUIET_LOGS": "true",
            },
            fake_brokers=brokers,
            fake_data_sources=ds,
        )
        assert mod2.IS_BACKTESTING is True
        assert mod2.STRATEGY_PARAMETERS == {"k": 1}
        assert mod2.BACKTESTING_PARAMETERS == {"k": 1}
        assert mod2.HIDE_TRADES is True
        assert mod2.HIDE_POSITIONS is True
        assert mod2.BACKTESTING_QUIET_LOGS is True

        # get_default_broker_and_data_source while IS_BACKTESTING=True returns (None, None)
        mod2._DEFAULT_CREDENTIALS_CACHE = None
        mod2.__dict__.pop("BROKER", None)
        mod2.__dict__.pop("DATA_SOURCE", None)
        assert mod2.get_default_broker_and_data_source() == (None, None)

        # Empty/null LUMIBOT_STRATEGY_PARAMETERS is ignored without warning
        mod_empty_params = _exec_credentials_module(
            monkeypatch,
            {"IS_BACKTESTING": "true", "LUMIBOT_STRATEGY_PARAMETERS": "{}"},
            fake_brokers=brokers,
            fake_data_sources=ds,
        )
        assert mod_empty_params.STRATEGY_PARAMETERS is None

        # 3. Malformed JSON + BACKTESTING_QUIET_LOGS=false + lazy credentials + __getattr__
        mod3 = _exec_credentials_module(
            monkeypatch,
            {
                "IS_BACKTESTING": "false",
                "LUMIBOT_LAZY_CREDENTIALS": "true",
                "LUMIBOT_STRATEGY_PARAMETERS": "{bad json",
                "BACKTESTING_QUIET_LOGS": "false",
                "TRADING_BROKER": "alpaca",
                "DATA_SOURCE": "alpaca",
            },
            fake_brokers=brokers,
            fake_data_sources=ds,
        )
        assert mod3.STRATEGY_PARAMETERS is None
        assert mod3.BACKTESTING_QUIET_LOGS is False
        assert "BROKER" not in mod3.__dict__
        assert "DATA_SOURCE" not in mod3.__dict__

        # Trigger PEP 562 __getattr__ for BROKER, DATA_SOURCE, broker class, unknown attr
        b = mod3.__getattr__("BROKER")
        d = mod3.__getattr__("DATA_SOURCE")
        assert b.name == "Alpaca"
        assert d.ds_name == "AlpacaData"
        assert mod3.get_default_broker() is b
        assert mod3.get_default_data_source() is d
        assert mod3.__getattr__("Alpaca") is brokers["Alpaca"]
        with pytest.raises(AttributeError):
            mod3.__getattr__("NOT_A_REAL_ATTR")

        # get_default_broker_and_data_source when BROKER/DATA_SOURCE already in globals
        mod3._DEFAULT_CREDENTIALS_CACHE = None
        assert mod3.get_default_broker_and_data_source() == (b, d)

        # 4. Dotenv discovery path (LUMIBOT_DISABLE_DOTENV=0) falling back to cwd
        (tmp_path / ".env").write_text("STRATEGY_NAME=DotenvStrat\n")
        monkeypatch.chdir(tmp_path)
        monkeypatch.setattr(sys, "argv", ["/nonexistent_dir_for_cov/script.py"])
        mod4 = _exec_credentials_module(
            monkeypatch,
            {
                "LUMIBOT_DISABLE_DOTENV": "0",
                "IS_BACKTESTING": "true",
            },
            fake_brokers=brokers,
            fake_data_sources=ds,
        )
        assert mod4.found_dotenv is True

    def test_explicit_trading_broker_both_paths(self, monkeypatch):
        brokers, ds = _make_stub_brokers_and_ds()
        cases = [
            ("alpaca", {}, "Alpaca"),
            ("tastytrade", {}, "Tastytrade"),
            ("webull", {}, "Webull"),
            ("public", {}, "Public"),
            ("tradier", {}, "Tradier"),
            ("ccxt", {}, "Ccxt"),
            ("coinbase", {}, "Ccxt"),
            ("kraken", {}, "Ccxt"),
            ("weex", {}, "Ccxt"),
            ("ib", {}, "InteractiveBrokers"),
            ("ibrest", {}, "InteractiveBrokersREST"),
            ("tradovate", {}, "Tradovate"),
            ("schwab", {}, "Schwab"),
            ("bitunix", {}, "Bitunix"),
            ("metamask", {}, "MetaMask"),
            ("kalshi", {}, "Kalshi"),
            ("polymarket", {}, "Polymarket"),
            ("projectx", {"PROJECTX_FIRM": "TOPSTEPX", "PROJECTX_TOPSTEPX_API_KEY": "k"}, "ProjectX"),
            ("projectx", {}, None),
            ("projectx-topstepx", {"PROJECTX_TOPSTEPX_API_KEY": "k"}, "ProjectX"),
            ("projectx-topstepx", {}, None),
            ("projectx-unknownfirm", {}, None),
            ("completely_unknown_broker", {}, None),
        ]
        for broker_name, extra_env, expected_broker in cases:
            env = {"IS_BACKTESTING": "false", "TRADING_BROKER": broker_name, **extra_env}

            mod_eager = _exec_credentials_module(monkeypatch, env, fake_brokers=brokers, fake_data_sources=ds)
            if expected_broker is None:
                assert mod_eager.BROKER is None
            else:
                assert mod_eager.BROKER.name == expected_broker

            mod_lazy = _exec_credentials_module(
                monkeypatch,
                {**env, "LUMIBOT_LAZY_CREDENTIALS": "true"},
                fake_brokers=brokers,
                fake_data_sources=ds,
            )
            built_broker, _ = mod_lazy._build_default_live_credentials()
            if expected_broker is None:
                assert built_broker is None
            else:
                assert built_broker.name == expected_broker

    def test_generic_ccxt_explicit_broker_and_data_source(self, monkeypatch):
        brokers, ds = _make_stub_brokers_and_ds()
        monkeypatch.setattr(
            "lumibot.tools.ccxt_exchange_catalog.is_generic_ccxt_broker_name",
            lambda name: str(name).lower() == "okx",
        )
        monkeypatch.setattr(
            "lumibot.tools.ccxt_exchange_catalog.resolve_ccxt_exchange_id",
            lambda name: "okx",
        )
        monkeypatch.setattr(
            "lumibot.tools.ccxt_exchange_catalog.build_ccxt_config_from_env",
            lambda eid, env=None: {"exchange_id": "okx", "sandbox": False},
        )
        monkeypatch.setattr("lumibot.tools.ccxt_exchange_catalog.validate_ccxt_config", lambda eid, cfg: None)
        monkeypatch.setattr("lumibot.tools.ccxt_exchange_catalog.exchange_capabilities", lambda eid: {"sandbox": True})

        env = {"IS_BACKTESTING": "false", "TRADING_BROKER": "okx", "DATA_SOURCE": "okx"}
        mod_eager = _exec_credentials_module(monkeypatch, env, fake_brokers=brokers, fake_data_sources=ds)
        assert mod_eager.BROKER.name == "Ccxt"
        assert mod_eager.DATA_SOURCE.ds_name == "CcxtData"

        mod_lazy = _exec_credentials_module(
            monkeypatch, {**env, "LUMIBOT_LAZY_CREDENTIALS": "true"}, fake_brokers=brokers, fake_data_sources=ds
        )
        b, d = mod_lazy._build_default_live_credentials()
        assert b.name == "Ccxt" and d.ds_name == "CcxtData"

    def test_autodetect_broker_both_paths(self, monkeypatch):
        brokers, ds = _make_stub_brokers_and_ds()
        cases = [
            ({"ALPACA_API_KEY": "k", "ALPACA_API_SECRET": "s"}, "Alpaca"),
            ({"TRADIER_ACCESS_TOKEN": "t"}, "Tradier"),
            ({"INTERACTIVE_BROKERS_CLIENT_ID": "1"}, "InteractiveBrokers"),
            ({"IB_USERNAME": "u"}, "InteractiveBrokersREST"),
            ({"TRADOVATE_USERNAME": "u"}, "Tradovate"),
            ({"SCHWAB_ACCOUNT_NUMBER": "123"}, "Schwab"),
            ({"COINBASE_API_KEY_NAME": "k"}, "Ccxt"),
            ({"KRAKEN_API_KEY": "k"}, "Ccxt"),
            ({"WEEX_API_KEY": "k", "WEEX_API_SECRET": "s", "WEEX_API_PASSPHRASE": "p"}, "Ccxt"),
            ({"BITUNIX_API_KEY": "k", "BITUNIX_API_SECRET": "s"}, "Bitunix"),
            ({"PROJECTX_TOPSTEPX_API_KEY": "k", "PROJECTX_TOPSTEPX_USERNAME": "u"}, "ProjectX"),
            # ProjectX auto-detect with missing username -> broker stays None
            ({"PROJECTX_TOPSTEPX_API_KEY": "k"}, None),
        ]
        for extra_env, expected_broker in cases:
            env = {"IS_BACKTESTING": "false", **extra_env}

            mod_eager = _exec_credentials_module(monkeypatch, env, fake_brokers=brokers, fake_data_sources=ds)
            if expected_broker is None:
                assert mod_eager.BROKER is None
            else:
                assert mod_eager.BROKER.name == expected_broker

            mod_lazy = _exec_credentials_module(
                monkeypatch, {**env, "LUMIBOT_LAZY_CREDENTIALS": "true"}, fake_brokers=brokers, fake_data_sources=ds
            )
            b, _ = mod_lazy._build_default_live_credentials()
            if expected_broker is None:
                assert b is None
            else:
                assert b.name == expected_broker

    def test_autodetect_broker_error_branches(self, monkeypatch):
        brokers, ds = _make_stub_brokers_and_ds()

        # Alpaca missing secret ValueError swallowed vs unexpected ValueError reraised
        def alpaca_missing(*a, **kw):
            raise ValueError("Either OAuth token or API key/secret must be provided")

        def alpaca_other(*a, **kw):
            raise ValueError("other error")

        brokers_miss = {**brokers, "Alpaca": alpaca_missing}
        m1 = _exec_credentials_module(
            monkeypatch, {"IS_BACKTESTING": "false", "ALPACA_API_KEY": "k"}, fake_brokers=brokers_miss, fake_data_sources=ds
        )
        assert m1.BROKER is None
        m1_lazy = _exec_credentials_module(
            monkeypatch,
            {"IS_BACKTESTING": "false", "ALPACA_API_KEY": "k", "LUMIBOT_LAZY_CREDENTIALS": "true"},
            fake_brokers=brokers_miss,
            fake_data_sources=ds,
        )
        assert m1_lazy._build_default_live_credentials()[0] is None

        brokers_other = {**brokers, "Alpaca": alpaca_other}
        with pytest.raises(ValueError, match="other error"):
            _exec_credentials_module(
                monkeypatch, {"IS_BACKTESTING": "false", "ALPACA_API_KEY": "k"}, fake_brokers=brokers_other, fake_data_sources=ds
            )
        m2_lazy = _exec_credentials_module(
            monkeypatch,
            {"IS_BACKTESTING": "false", "ALPACA_API_KEY": "k", "LUMIBOT_LAZY_CREDENTIALS": "true"},
            fake_brokers=brokers_other,
            fake_data_sources=ds,
        )
        with pytest.raises(ValueError, match="other error"):
            m2_lazy._build_default_live_credentials()

        # Tradovate 429 rate-limit -> RuntimeError vs generic error reraised
        def tradovate_429(*a, **kw):
            raise Exception("HTTP 429 rate limited")

        def tradovate_err(*a, **kw):
            raise KeyError("bad creds")

        brokers_t429 = {**brokers, "Tradovate": tradovate_429}
        with pytest.raises(RuntimeError, match="rate limiting"):
            _exec_credentials_module(
                monkeypatch, {"IS_BACKTESTING": "false", "TRADOVATE_USERNAME": "u"}, fake_brokers=brokers_t429, fake_data_sources=ds
            )
        mt_lazy = _exec_credentials_module(
            monkeypatch,
            {"IS_BACKTESTING": "false", "TRADOVATE_USERNAME": "u", "LUMIBOT_LAZY_CREDENTIALS": "true"},
            fake_brokers=brokers_t429,
            fake_data_sources=ds,
        )
        with pytest.raises(RuntimeError, match="rate limiting"):
            mt_lazy._build_default_live_credentials()

        brokers_terr = {**brokers, "Tradovate": tradovate_err}
        with pytest.raises(KeyError):
            _exec_credentials_module(
                monkeypatch, {"IS_BACKTESTING": "false", "TRADOVATE_USERNAME": "u"}, fake_brokers=brokers_terr, fake_data_sources=ds
            )
        mt2_lazy = _exec_credentials_module(
            monkeypatch,
            {"IS_BACKTESTING": "false", "TRADOVATE_USERNAME": "u", "LUMIBOT_LAZY_CREDENTIALS": "true"},
            fake_brokers=brokers_terr,
            fake_data_sources=ds,
        )
        with pytest.raises(KeyError):
            mt2_lazy._build_default_live_credentials()

        # ProjectX auto-detect exception caught
        brokers_px_err = {**brokers, "ProjectX": lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("px fail"))}
        m_px = _exec_credentials_module(
            monkeypatch,
            {"IS_BACKTESTING": "false", "PROJECTX_TOPSTEPX_API_KEY": "k", "PROJECTX_TOPSTEPX_USERNAME": "u"},
            fake_brokers=brokers_px_err,
            fake_data_sources=ds,
        )
        assert m_px.BROKER is None
        m_px_lazy = _exec_credentials_module(
            monkeypatch,
            {
                "IS_BACKTESTING": "false",
                "PROJECTX_TOPSTEPX_API_KEY": "k",
                "PROJECTX_TOPSTEPX_USERNAME": "u",
                "LUMIBOT_LAZY_CREDENTIALS": "true",
            },
            fake_brokers=brokers_px_err,
            fake_data_sources=ds,
        )
        assert m_px_lazy._build_default_live_credentials()[0] is None

    def test_data_source_selection_both_paths(self, monkeypatch):
        brokers, ds = _make_stub_brokers_and_ds()
        cases = [
            ("alpaca", {}, "AlpacaData", "Tip line"),
            ("tastytrade", {"TRADING_BROKER": "tastytrade"}, "TastytradeDS", "Tip line"),
            ("webull", {"TRADING_BROKER": "webull"}, "WebullDS", "Tip line"),
            ("public", {"TRADING_BROKER": "public"}, "PublicDS", "Tip line"),
            ("tradier", {}, "TradierData", "Tip line"),
            ("ccxt", {}, "CcxtData", "Tip line"),
            ("coinbase", {}, "CcxtData", "Tip line"),
            ("kraken", {}, "CcxtData", "Tip line"),
            ("weex", {}, "CcxtData", "Tip line"),
            ("ib", {}, "InteractiveBrokersData", "Tip line"),
            ("ibrest", {}, "InteractiveBrokersRESTData", "Tip line"),
            ("polygon", {}, "PolygonData", "Tip line"),
            ("yahoo", {"BACKTESTING_START": "2025-01-01", "BACKTESTING_END": "2025-02-01"}, "YahooData", "Tip line"),
            ("yahoo", {}, "YahooData", "Tip line"),
            ("schwab", {"TRADING_BROKER": "schwab"}, "SchwabData", "Tip line"),
            ("schwab", {}, "SchwabData", "Tip line"),
            ("metamask", {"TRADING_BROKER": "metamask"}, "MetaMaskData", "Tip line"),
            ("kalshi", {"TRADING_BROKER": "kalshi"}, "KalshiData", "Tip line"),
            ("polymarket", {}, "PolymarketData", "Tip line"),
            ("thetadata", {"THETADATA_USERNAME": "u", "THETADATA_PASSWORD": "p"}, "ThetaData", "Tip line"),
            ("thetadata", {}, None, "Tip line"),
            ("databento", {"DATABENTO_API_KEY": "k"}, "DataBentoData", "Tip line"),
            ("databento", {}, None, "Tip line"),
            ("bitunix", {"TRADING_BROKER": "bitunix"}, "BitunixData", "Tip line"),
            ("bitunix", {}, "BitunixData", "Tip line"),
            (
                "projectx",
                {"TRADING_BROKER": "projectx", "PROJECTX_FIRM": "TOPSTEPX", "PROJECTX_TOPSTEPX_API_KEY": "k"},
                "ProjectXData",
                "Tip line",
            ),
            ("projectx", {"PROJECTX_FIRM": "TOPSTEPX", "PROJECTX_TOPSTEPX_API_KEY": "k"}, "ProjectXData", "Tip line"),
            ("projectx", {}, None, "Tip line"),
            ("unknown_ds_xyz", {}, None, "Tip line"),
            ("unknown_ds_xyz", {}, None, ""),
        ]
        for ds_name, extra_env, expected_ds, tip in cases:
            monkeypatch.setattr("lumibot.components.agents.botspot_hint.data_tip_line", lambda key, _t=tip: _t)
            env = {"IS_BACKTESTING": "false", "DATA_SOURCE": ds_name, **extra_env}

            mod_eager = _exec_credentials_module(monkeypatch, env, fake_brokers=brokers, fake_data_sources=ds)
            if expected_ds is None:
                assert mod_eager.DATA_SOURCE is None
            else:
                actual = getattr(mod_eager.DATA_SOURCE, "ds_name", None) or getattr(mod_eager.DATA_SOURCE, "kind", None)
                assert actual == expected_ds

            mod_lazy = _exec_credentials_module(
                monkeypatch, {**env, "LUMIBOT_LAZY_CREDENTIALS": "true"}, fake_brokers=brokers, fake_data_sources=ds
            )
            _, built_ds = mod_lazy._build_default_live_credentials()
            if expected_ds is None:
                assert built_ds is None
            else:
                actual = getattr(built_ds, "ds_name", None) or getattr(built_ds, "kind", None)
                assert actual == expected_ds

    def test_data_source_import_error_handled(self, monkeypatch):
        brokers, ds = _make_stub_brokers_and_ds()

        def raise_import(*a, **kw):
            raise ImportError("missing optional dep")

        ds_err = {**ds, "PolygonData": raise_import}
        mod_eager = _exec_credentials_module(
            monkeypatch,
            {"IS_BACKTESTING": "false", "DATA_SOURCE": "polygon"},
            fake_brokers=brokers,
            fake_data_sources=ds_err,
        )
        assert mod_eager.DATA_SOURCE is None

        mod_lazy = _exec_credentials_module(
            monkeypatch,
            {"IS_BACKTESTING": "false", "DATA_SOURCE": "polygon", "LUMIBOT_LAZY_CREDENTIALS": "true"},
            fake_brokers=brokers,
            fake_data_sources=ds_err,
        )
        assert mod_lazy._build_default_live_credentials()[1] is None
