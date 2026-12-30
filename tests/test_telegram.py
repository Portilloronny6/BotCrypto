import asyncio
import sys
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiogram import Bot, Dispatcher
from aiogram.methods import SendMessage
from aiogram.types import BufferedInputFile, LinkPreviewOptions, ReplyParameters, Update

from bot.app import App
from bot.config import Config
from bot.notify.telegram import TelegramNotifier

TOKEN = "123456:example-token"
ADMIN = 42


@pytest.fixture
async def telegram_session(monkeypatch, caplog):
    ready = asyncio.Event()
    methods = []

    async def polling(self, **kwargs):
        ready.set()
        await asyncio.Event().wait()

    async def api(self, method, **kwargs):
        methods.append(method)
        return True

    monkeypatch.setattr(Dispatcher, "_polling", polling)
    monkeypatch.setattr(Bot, "__call__", api)
    app = App(Config(symbols=("BTCUSDT",), telegram_token=TOKEN, tg_admin_chat_id=ADMIN, bybit_testnet=True))
    tg = app.notifier
    app.alerts._retain_symbol = AsyncMock()
    app.alerts._release_symbol = AsyncMock()
    app.last_prices["BTCUSDT"] = 100

    async def feed(text, *, sender=ADMIN, chat=ADMIN, chat_type="private", callback=None):
        user = {"id": sender, "is_bot": False, "first_name": "Demo"}
        message = {
            "message_id": 12,
            "date": 1700000000,
            "text": text,
            "from": user,
            "chat": {"id": chat, "type": chat_type},
        }
        update = {"message": message}
        if callback:
            update = {
                "callback_query": {
                    "id": "q",
                    "from": user,
                    "chat_instance": "test",
                    "message": message,
                    "data": callback,
                }
            }
        await tg.dp.feed_update(tg.bot, Update.model_validate({"update_id": 8, **update}))

    monkeypatch.setattr("bot.app.fetch_market_symbols", AsyncMock(return_value={"BTCUSDT"}))
    running = asyncio.create_task(app.start())
    try:
        await asyncio.wait_for(ready.wait(), 3)
        yield app, tg, feed, methods
    finally:
        await app.shutdown()
        await asyncio.wait_for(running, 2)
    assert all(t.done() for t in (tg._polling_task, tg._sender_task, tg._subs_log_task, tg._fng_task))
    assert not [r for r in caplog.records if r.levelno >= 40]


async def test_real_dispatcher_filters_commands_callbacks_and_shutdown(telegram_session):
    app, tg, feed, methods = telegram_session
    await feed("/start", sender=77, chat=77)
    await feed("/start", sender=77)
    await feed("/start", chat_type="group")
    await feed("button", callback="ALP_SYM:BTCUSDT:pct", sender=77)
    assert not tg.chat_ids and not methods
    await feed("/start")
    assert tg.chat_ids == {ADMIN} and isinstance(methods[-1], SendMessage)
    await feed("/alerts")
    assert "alerta" in methods[-1].text
    await feed("button", callback="ALP_SYM:BTCUSDT:pct")
    await feed("1,5")
    (rule,) = app.alerts.list_rules(ADMIN)
    assert rule.symbol == "BTCUSDT" and rule.value == 1.5
    await feed("/alerts_list")
    assert "BTCUSDT" in methods[-1].text
    tg.on_subscribe = AsyncMock()
    tg.on_unsubscribe = AsyncMock()
    await feed("button", callback="sym:BTCUSDT")
    await feed("button", callback="SYMPROFILE:Light")
    await feed("button", callback="SYMPROFILE_USE_CUR")
    assert tg.subscriptions[ADMIN] == {("BTCUSDT", "15m"), ("BTCUSDT", "1h")}
    assert tg.on_subscribe.await_count == 2
    await feed("button", callback="SYMPROFILE:Intraday")
    await feed("button", callback="SYMENTRY:1h")
    assert app.get_entry_root("BTCUSDT") == "1h"
    assert ("BTCUSDT", "12h") in tg.subscriptions[ADMIN]
    await feed("button", callback="SYMPROFILE:Light")
    assert app.get_entry_root("BTCUSDT") is None
    position = app._get_pm_for(ADMIN).add("BTCUSDT", "long", None, None, meta={"live": True, "interval": "15m"})
    tg.close_user_position = AsyncMock(side_effect=[ValueError("Pendiente"), {"type": "CLOSE"}])
    await feed("button", callback="unsub:BTCUSDT:15m")
    tg.close_user_position.assert_not_awaited()
    assert "precio de mercado" in methods[-2].text
    await feed("button", callback="unsubconfirm:BTCUSDT:15m")
    assert ("BTCUSDT", "15m") in tg.subscriptions[ADMIN]
    tg.on_unsubscribe.assert_not_awaited()
    await feed("button", callback="unsubconfirm:BTCUSDT:15m")
    assert ("BTCUSDT", "15m") not in tg.subscriptions[ADMIN]
    tg.on_unsubscribe.assert_awaited_once_with("BTCUSDT", "15m")
    position.open = False
    await feed("button", callback="unsuball")
    assert not tg.subscriptions
    tg.bybit_close_all = AsyncMock(return_value="OK")
    await feed("button", callback="pos:bybitall:ask")
    tg.bybit_close_all.assert_not_awaited()
    await feed("button", callback="pos:bybitall:cfm", sender=7)
    tg.bybit_close_all.assert_not_awaited()
    await feed("button", callback="pos:bybitall:cfm")
    tg.bybit_close_all.assert_awaited_once()
    tg.on_unsubscribe.reset_mock()
    tg.subscriptions[ADMIN] = {("BTCUSDT", "1m")}
    await feed("/stop")
    assert not tg.chat_ids and not tg.subscriptions and not app.alerts.list_rules(ADMIN)
    tg.on_unsubscribe.assert_awaited_once_with("BTCUSDT", "1m")
    app.alerts._release_symbol.assert_awaited_once_with("BTCUSDT")
    assert tg.testnet


async def test_margin_confirmation_reports_failure_and_rechecks_scope(telegram_session):
    app, tg, feed, methods = telegram_session
    settings = {
        "market": "linear",
        "futures_margin_actual": "cross",
        "futures_margin_scope": "account",
        "execute_orders": True,
        "order_qty": 2.5,
        "futures_leverage": 10,
    }
    tg.get_current_settings = AsyncMock(return_value=settings)
    tg.set_margin_mode = AsyncMock(side_effect=TimeoutError("secret"))
    await feed("⚙️ Ajustes")
    assert "CROSS" in methods[-1].text
    assert "Cantidad fija" in methods[-1].text and "Nocional estimado" not in methods[-1].text
    await feed("change", callback="MARGIN:TOGGLE")
    tg.set_margin_mode.assert_not_awaited()
    message = methods[-2]
    assert "toda la cuenta" in message.text
    confirm = message.reply_markup.inline_keyboard[0][0].callback_data
    await feed("change", callback=confirm, sender=99)
    tg.set_margin_mode.assert_not_awaited()
    await feed("change", callback=confirm)
    tg.set_margin_mode.assert_awaited_once_with("isolated", "account")
    assert methods[-1].show_alert and "secret" not in methods[-1].text
    settings.update(futures_margin_actual="isolated")
    await feed("change", callback=confirm)
    assert tg.set_margin_mode.await_count == 1
    settings.update(execute_orders=False)
    await feed("change", callback=confirm)
    assert tg.set_margin_mode.await_count == 1
    tg.set_margin_mode.side_effect = None
    await feed("change", callback="MARGIN:TOGGLE")
    tg.set_margin_mode.assert_awaited_with("cross", "paper")


async def test_telegram_leverage_and_manual_sale_show_confirmed_results(telegram_session):
    app, tg, feed, methods = telegram_session
    tg.get_current_settings = AsyncMock(return_value={"market": "linear", "execute_orders": True})
    tg.set_market_and_leverage = AsyncMock(side_effect=TimeoutError("secret"))
    await feed("change", callback="LEV:5")
    assert methods[-1].show_alert and "secret" not in methods[-1].text
    await feed("change", callback="LEV:30")
    assert tg.set_market_and_leverage.await_count == 1
    tg.spot_sell_base = AsyncMock(return_value={"executed": True, "qty": 0.9, "price": 555.5})
    await feed("wallet", callback="WALLETSELL:BTC:1")
    tg.spot_sell_base.assert_not_awaited()
    assert "Red de pruebas" in methods[-2].text
    await feed("wallet", callback=methods[-2].reply_markup.inline_keyboard[0][0].callback_data)
    tg.spot_sell_base.assert_awaited_once_with("BTCUSDT", 1.0)
    assert "0.9" in methods[-2].text and "555.5" in methods[-2].text and "None" not in methods[-2].text
    tg.spot_sell_base.side_effect = TimeoutError("secret")
    await feed("wallet", callback="WALLETSELLCONFIRM:BTCUSDT:1")
    assert "sin confirmar" in methods[-2].text and "secret" not in methods[-2].text


async def test_thread_reply_and_large_messages():
    tg = TelegramNotifier(TOKEN)
    tg.bot = AsyncMock()
    tg.bot.send_message.return_value = SimpleNamespace(message_id=7)
    tg.bot.send_document.return_value = SimpleNamespace(message_id=8)
    tg._per_chat_spacing = tg._global_min_spacing = 0
    await tg.send_to_chat_thread(ADMIN, "position", "hola")
    await tg._safe_send(*tg._out_q.get_nowait())
    assert isinstance(tg.bot.send_message.await_args.kwargs["link_preview_options"], LinkPreviewOptions)
    await tg._safe_send(ADMIN, "a" * 4100, {"_thread_key": "position"})
    args = tg.bot.send_document.await_args.kwargs
    assert isinstance(args["document"], BufferedInputFile) and args["document"].data == b"a" * 4100
    assert "link_preview_options" not in args and "reply_to_message_id" not in args
    assert isinstance(args["reply_parameters"], ReplyParameters)
    assert args["reply_parameters"].message_id == 7
    assert tg._last_msg_by_chat_thread[ADMIN]["position"] == 8


async def test_optional_sentiment_no_recipient_or_client(monkeypatch):
    tg = TelegramNotifier(TOKEN)
    tg._fetch_cnn_fng = AsyncMock()
    await tg._post_fng_broadcasts()
    tg._fetch_cnn_fng.assert_not_awaited()
    assert await tg._request_fng_analysis("a", "b") is None
    monkeypatch.setenv("OPENAI_API_KEY", "fake")
    monkeypatch.setitem(sys.modules, "openai", None)
    assert await tg._request_fng_analysis("a", "b") is None
    monkeypatch.setenv("OPENAI_MODEL", "custom-model")
    client = MagicMock()
    create = AsyncMock(return_value=SimpleNamespace(output_text="  informe  "))
    client.return_value.__aenter__.return_value.responses.create = create
    monkeypatch.setitem(sys.modules, "openai", SimpleNamespace(AsyncOpenAI=client))
    assert await tg._request_fng_analysis("a", "b") == "informe"
    assert create.await_args.kwargs["model"] == "custom-model"
    assert tg._next_0500_utc(datetime(2026, 12, 31, 9, tzinfo=UTC)) == datetime(2027, 1, 1, 5, tzinfo=UTC)


async def test_partial_sentiment_report_skips_ai_and_handles_outage():
    tg = TelegramNotifier(TOKEN, admin_chat_id=ADMIN)
    tg._fetch_cnn_fng = AsyncMock(side_effect=[{"fear_and_greed": {"score": 23, "rating": "fear"}}, {}])
    tg._fetch_crypto_fng = AsyncMock(return_value=None)
    tg._request_fng_analysis = AsyncMock()
    tg._send_and_pin_to_thread = AsyncMock()
    tg.send_to_chat = AsyncMock()
    await tg._post_fng_broadcasts(only_chat_id=ADMIN)
    assert tg._send_and_pin_to_thread.await_count == 2
    assert "23" in tg._send_and_pin_to_thread.await_args_list[0].args[2]
    assert "No disponible" in tg._send_and_pin_to_thread.await_args_list[1].args[2]
    await tg._post_fng_broadcasts(only_chat_id=ADMIN)
    tg.send_to_chat.assert_awaited_once()
    tg._request_fng_analysis.assert_not_awaited()


async def test_sentiment_attribution_and_comparisons():
    tg = TelegramNotifier(TOKEN)
    report = tg._fmt_crypto_fng({"data": [{"value": str(n), "value_classification": "Neutral"} for n in range(31)]})
    assert "alternative.me" in report and "1 semana: 7" in report and "1 mes: 30" in report


async def test_admin_mirror_respects_preferences_and_thread_boundaries():
    app = App(Config(telegram_token=TOKEN, tg_admin_chat_id=ADMIN, tg_mirror_enabled=True, tg_channel_id=-11))
    notifier = app.notifier
    notifier.bot = AsyncMock()
    notifier._enqueue = AsyncMock()
    notifier._send_coalesced = AsyncMock()
    notifier.subscriptions[ADMIN] = {("BTCUSDT", "1h")}
    condition = "📊 <b>Condición de mercado</b> BTCUSDT"
    await notifier.send_for("BTCUSDT", "1h", condition)
    notifier._send_coalesced.assert_not_awaited()
    notifier.user_market_updates_enabled[ADMIN] = True
    await notifier.send_for("BTCUSDT", "1h", condition)
    assert [call.args[0] for call in notifier._send_coalesced.await_args_list] == [ADMIN, -11]
    await notifier.send_to_chat_thread(ADMIN, "order", "mensaje")
    await notifier.send_to_chat_thread(43, "different", "sin espejo")
    assert [call.args[0] for call in notifier._enqueue.await_args_list] == [ADMIN, -11, 43]
    assert notifier._enqueue.await_args_list[0].args[2] is not notifier._enqueue.await_args_list[1].args[2]
    single = TelegramNotifier(TOKEN, mirror_channel_id=-11)
    assert single._destinations(0) == (0,) and single._destinations(ADMIN) == (ADMIN,)


async def test_mode_is_only_changed_after_success(telegram_session):
    app, tg, feed, methods = telegram_session
    tg.on_set_trade_direction = AsyncMock(return_value="BUY")
    await feed("change", callback="MODE:SELL")
    assert methods[-1].show_alert and ADMIN not in tg.user_modes
    tg.on_set_trade_direction.return_value = "SELL"
    await feed("change", callback="MODE:SELL")
    assert tg.user_modes[ADMIN] == "SELL"
    assert app.trader is None


async def test_inaccessible_message_does_not_change_subscriptions(telegram_session):
    _, tg, _, methods = telegram_session
    data = {
        "update_id": 20,
        "callback_query": {
            "id": "b",
            "from": {"id": ADMIN, "first_name": "Demo", "is_bot": False},
            "message": {"message_id": 50, "date": 0, "chat": {"id": ADMIN, "type": "private"}},
            "chat_instance": "test",
            "data": "sym:BTCUSDT",
        },
    }
    await tg.dp.feed_update(tg.bot, Update.model_validate(data))
    assert not methods and not tg.chat_ids


async def test_trades_spot_uses_spot_api_only(telegram_session):
    _, tg, feed, methods = telegram_session
    tg.get_current_settings = AsyncMock(return_value={"market": "spot", "execute_orders": True})
    tg.get_spot_trades = AsyncMock(return_value="Balances spot")
    tg.get_live_trades = AsyncMock(return_value="Futuros")
    tg.list_live_linear_positions = AsyncMock(return_value=[("BTCUSDT", "long")])
    await feed("📂 Trades")
    tg.get_spot_trades.assert_awaited_once()
    tg.get_live_trades.assert_not_awaited()
    tg.list_live_linear_positions.assert_not_awaited()
    assert methods[-1].text == "Balances spot"
    tg.get_current_settings.return_value["market"] = "linear"
    await feed("📂 Trades")
    tg.get_live_trades.assert_awaited_once()
    tg.list_live_linear_positions.assert_awaited_once()
    assert methods[-1].text == "Futuros"


async def test_trades_paper_close_cannot_target_new_position(telegram_session):
    app, tg, feed, methods = telegram_session
    manager = app._get_pm_for(ADMIN)
    meta = {"entry": 97, "interval": "15m", "entry_at": 2000, "qty": 1, "live": False}
    position = manager.add("BTCUSDT", "long", None, None, meta.copy())
    tg.create_and_send_close_album = AsyncMock()
    await feed("📂 Trades")
    close = methods[-1].reply_markup.inline_keyboard[0][-1]
    assert close.text == "Cerrar simulación"
    await feed("position", callback=close.callback_data)
    prompt = methods[-2]
    assert "simulación" in prompt.text and position.open
    confirm = prompt.reply_markup.inline_keyboard[0][0].callback_data
    await feed("position", callback=confirm)
    assert not position.open and app.trader is None
    assert await app.outbox.drain(1)
    tg.create_and_send_close_album.assert_awaited_once()
    replacement = manager.add("BTCUSDT", "long", None, None, meta.copy())
    await feed("position", callback=confirm)
    assert methods[-1].show_alert and replacement.open and replacement.reference != position.reference
    tg.create_and_send_close_album.assert_awaited_once()


async def test_exit_mode_is_chosen_from_telegram(telegram_session):
    app, tg, feed, methods = telegram_session
    await feed("/trailing")
    text, keyboard = methods[-1].text, methods[-1].reply_markup.inline_keyboard[0]
    assert "Automática" in text and "1h o más" in text and "posiciones nuevas" in text
    assert [b.callback_data for b in keyboard] == ["EXITMODE:auto", "EXITMODE:lazybear", "EXITMODE:classic"]
    assert keyboard[0].text.startswith("✅")
    await feed("button", callback="EXITMODE:classic")
    assert app.cfg.exit_mode == "classic"
    await feed("button", callback="EXITMODE:other")
    assert app.cfg.exit_mode == "classic"
    await feed("button", sender=7, chat=7, callback="EXITMODE:lazybear")
    assert app.cfg.exit_mode == "classic", "Solo decide el administrador"
