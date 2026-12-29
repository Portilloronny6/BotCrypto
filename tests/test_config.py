import sys
from unittest.mock import AsyncMock

import pytest
from dotenv import dotenv_values

from bot import main
from bot.app import App
from bot.config import Config


def test_example_has_safe_defaults(monkeypatch):
    for key, value in dotenv_values(".env.example").items():
        monkeypatch.setenv(key, value)
    cfg = Config()
    assert cfg.bybit_testnet and not cfg.execute_orders
    assert not (cfg.telegram_token or cfg.bybit_api_key or cfg.bybit_api_secret)
    assert cfg.symbols == ("BTCUSDT", "ETHUSDT")
    assert cfg.tfs_template[-1] == "1M"
    assert cfg.symbols_by_tf["BTCUSDT"] is not cfg.symbols_by_tf["ETHUSDT"]


def test_env_read_per_instance(monkeypatch):
    before = Config()
    monkeypatch.setenv("SYMBOLS", "btcUSDT, ETHUSDT,BTCUSDT")
    monkeypatch.setenv("TIMEFRAMES", "1m, 1m,1M")
    monkeypatch.setenv("MARKET", "LINEAR")
    monkeypatch.setenv("TRADE_DIRECTION", "both")
    monkeypatch.setenv("DEPENDENCY_PROFILE", "intraDAY")
    monkeypatch.setenv("TG_CHANNEL_ID", "")
    after = Config()
    assert before.market == "spot" and after.market == "linear"
    assert after.trade_direction == "BOTH" and after.dependency_profile == "Intraday"
    assert after.symbols_by_tf == {"BTCUSDT": ["1m", "1M"], "ETHUSDT": ["1m", "1M"]}
    assert Config("spot").market == "spot"


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("MARKET", "wrong"),
        ("FUTURES_MARGIN_MODE", "unknown"),
        ("FUTURES_LEVERAGE", "126"),
        ("TIMEFRAMES", "31m"),
        ("SYMBOLS", ""),
        ("SYMBOLS", "A/B"),
        ("WARMUP_LIMIT", "1001"),
        ("QUEUE_MAXSIZE", "0"),
        ("ORDER_PCT", "1.1"),
        ("ORDER_USD", "NaN"),
        ("ORDER_QTY", "inf"),
        ("EXECUTE_ORDERS", "maybe"),
        ("TP1_FRAC", "0.9"),
        ("TRADE_DIRECTION", "LONG"),
        ("TG_ADMIN_CHAT_ID", "-1"),
        ("TRAILING_TYPE", "bad"),
        ("WS_PING_TIMEOUT", "-1"),
        ("DEPENDENCY_PROFILE", "other"),
    ],
)
def test_bad_env_rejected(monkeypatch, key, value):
    monkeypatch.setenv(key, value)
    with pytest.raises(ValueError, match=key):
        Config()


def test_check_offline_and_no_secrets(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["bot", "--check"])
    monkeypatch.setenv("EXECUTE_ORDERS", "1")
    monkeypatch.setenv("BYBIT_API_SECRET", "fake-secret")
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "1234:fake-token")
    monkeypatch.setenv("BOT_ENV", "prod")
    main.main()
    output = capsys.readouterr().out
    assert "ejecución bloqueada" in output and "200 velas" in output
    assert "no permiten entradas" in output
    for secret in ("fake-secret", "fake-token"):
        assert secret not in output and secret not in repr(Config())


def test_paper_overrides_all_private_clients(monkeypatch):
    for key, value in {
        "EXECUTE_ORDERS": "1",
        "BYBIT_API_KEY": "key",
        "BYBIT_API_SECRET": "abc",
        "TELEGRAM_BOT_TOKEN": "1234:fake",
        "TG_ADMIN_CHAT_ID": "7",
    }.items():
        monkeypatch.setenv(key, value)
    run = AsyncMock()
    monkeypatch.setattr(main, "amain", run)
    monkeypatch.setattr(sys, "argv", ["bot", "--paper"])
    main.main()
    run.assert_awaited_once()
    cfg = run.await_args.args[0]
    assert not (cfg.execute_orders or cfg.bybit_api_key or cfg.bybit_api_secret or cfg.telegram_token)


@pytest.mark.parametrize(
    "overrides",
    [
        {"execute_orders": False},
        {"execute_orders": True, "bybit_api_secret": ""},
        {"execute_orders": True, "market": "inverse"},
        {"execute_orders": True, "telegram_token": "1234:test", "tg_admin_chat_id": 0},
    ],
)
async def test_telegram_cannot_bypass_startup(overrides):
    cfg = Config(**({"bybit_api_key": "id", "bybit_api_secret": "secret", "bybit_testnet": True} | overrides))
    app = App(cfg)
    assert not await app.tg_set_execute_orders(True)
    assert not cfg.execute_orders and app.trader is None
    assert (await app._validate_and_place("BTCUSDT", {"type": "BUY", "price": 99}))["reason"] == "EXEC_DISABLED"
    await app.shutdown()


def test_default_profile_and_switch_reject_stale_root():
    app = App(Config(symbols=("BTCUSDT",)))
    assert app.get_symbol_dependency_profile("btcusdt") == "Light"
    assert app._mtf_pick_entry_tf("BTCUSDT", {"15m", "1h"}) == "15m"
    assert app._mtf_pick_entry_tf("BTCUSDT", {"15m"}) is None
    assert app.set_symbol_dependency_profile("btcusdt", "intraday")
    assert app.set_entry_root("btcusdt", "1h")
    assert app._mtf_pick_entry_tf("BTCUSDT", {"15m", "1h", "4h"}) is None
    assert app._mtf_pick_entry_tf("BTCUSDT", {"15m", "1h", "4h", "12h"}) == "1h"
    assert app.set_symbol_dependency_profile("BTCUSDT", "swing")
    assert not app.set_entry_root("BTCUSDT", "15m")
    assert not app.set_symbol_dependency_profile("OTHER", "light")
    assert app._mtf_pick_entry_tf("BTCUSDT", {"4h", "12h"}) == "4h"


def test_production_filter_does_not_allow_unrestricted_entries():
    app = App(Config(app_env="prod"))
    assert app.get_dependencies_for_symbol("BTCUSDT") == {}
    assert not app.set_symbol_dependency_profile("BTCUSDT", "light")
    assert app._mtf_pick_entry_tf("BTCUSDT", {"1h", "4h", "12h"}) is None
    assert app.set_symbol_dependency_profile("BTCUSDT", "intraday")
    assert app.get_dependencies_for_symbol("BTCUSDT") == {"1h": ["4h", "12h"]}


def test_check_lists_obsolete_options_without_values(monkeypatch, capsys):
    for name in ("ATR_TP_MULT", "ATR_SL_MULT", "REFRACTORY_SECONDS"):
        monkeypatch.setenv(name, "87654")
    main.check(Config())
    out = capsys.readouterr().out
    assert "ATR_TP_MULT, ATR_SL_MULT, REFRACTORY_SECONDS" in out and "87654" not in out
