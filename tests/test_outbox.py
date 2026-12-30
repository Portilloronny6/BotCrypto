"""Los avisos de Telegram resisten cortes breves y nunca retienen la operativa."""

import asyncio
from unittest.mock import AsyncMock

import pytest
from aiogram.exceptions import TelegramForbiddenError, TelegramNetworkError, TelegramServerError
from aiogram.methods import SendMessage
from aiogram.types import BufferedInputFile, InputMediaPhoto

from bot.notify import telegram
from bot.notify.outbox import Outbox
from bot.notify.telegram import TelegramNotifier, close_reason

CHAT = 42
METHOD = SendMessage(chat_id=CHAT, text="demo")
PHOTO = BufferedInputFile(b"png", filename="demo.png")


@pytest.fixture
def tg(monkeypatch):
    notifier = TelegramNotifier("123456:example-token")
    notifier.bot = AsyncMock()
    notifier._per_chat_spacing = notifier._global_min_spacing = 0
    real = asyncio.sleep
    monkeypatch.setattr("bot.notify.telegram.asyncio.sleep", lambda seconds: real(0))
    return notifier


ERRORS = [TelegramNetworkError(METHOD, "corte"), TelegramServerError(METHOD, "Bad Gateway")]


@pytest.mark.parametrize("error", ERRORS)
async def test_text_photo_and_album_survive_one_failure(tg, error):
    tg.bot.send_message.side_effect = [error, None]
    tg.bot.send_photo.side_effect = [error, None]
    tg.bot.send_media_group.side_effect = [error, None]
    await tg._safe_send(CHAT, "cierre", {})
    await tg._safe_send_photo(CHAT, PHOTO, {"caption": "cierre"})
    await tg._safe_send_media_group(CHAT, [InputMediaPhoto(media=PHOTO, caption="cierre")])
    for send in (tg.bot.send_message, tg.bot.send_photo, tg.bot.send_media_group):
        assert send.await_count == 2
    assert tg._out_q.empty()


@pytest.mark.parametrize("error", ERRORS)
async def test_result_arrives_as_text_when_images_fail(tg, error):
    tg.bot.send_photo.side_effect = tg.bot.send_media_group.side_effect = error
    await tg._safe_send_photo(CHAT, PHOTO, {"caption": "foto", "_thread_key": "T"})
    await tg._safe_send_media_group(CHAT, [InputMediaPhoto(media=PHOTO, caption="álbum")], {"_thread_key": "T"})
    queued = [tg._out_q.get_nowait() for _ in range(tg._out_q.qsize())]
    assert [(chat, text, kwargs["_thread_key"]) for chat, text, kwargs in queued] == [
        (CHAT, "foto", "T"),
        (CHAT, "álbum", "T"),
    ]
    assert tg.bot.send_photo.await_count == telegram.MEDIA_RETRIES + 1


async def test_text_is_retried_until_the_deadline(tg, monkeypatch):
    tg.bot.send_message.side_effect = [ERRORS[0]] * 9 + [None]
    await tg._safe_send(CHAT, "cierre", {})
    assert tg.bot.send_message.await_count == 10
    monkeypatch.setattr(telegram, "TEXT_RETRY_SECONDS", 0)
    tg.bot.send_message.side_effect = ERRORS[0]
    await tg._safe_send(CHAT, "cierre", {})
    assert tg.bot.send_message.await_count == 11


async def test_blocked_chat_is_not_retried(tg):
    tg.bot.send_photo.side_effect = TelegramForbiddenError(METHOD, "blocked")
    await tg._safe_send_photo(CHAT, PHOTO, {"caption": "foto"})
    assert tg.bot.send_photo.await_count == 1 and tg._out_q.empty()


async def test_outbox_keeps_order_and_survives_a_failed_notice():
    box, sent = Outbox(), []

    async def send(n):
        await asyncio.sleep(0.01 if n == 0 else 0)
        if n == 1:
            raise RuntimeError("demo")
        sent.append(n)

    for n in range(4):
        box.post("demo", lambda n=n: send(n))
    assert not sent and await box.drain(1) and sent == [0, 2, 3]
    box.post("demo", lambda: send(4))
    assert await box.drain() and sent[-1] == 4


def test_close_reason_tells_which_rule_acted():
    momentum = {"exit_mode": "lazybear"}
    assert close_reason("TRAIL_STOP", None) == close_reason("TRAIL_STOP", {}) == "Trailing stop"
    assert close_reason("TRAIL_STOP", momentum) == "Stop por ATR"
    assert close_reason("TRAIL_STOP", momentum | {"exit_tight": True}) == "LazyBear perdió fuerza"
    assert close_reason("OPPOSITE_CONDITION", momentum) == "Condición contraria"
    assert close_reason("TP1", {}) is None


async def test_close_waits_for_an_opening_delayed_as_text(tg):
    """Tras un corte, la apertura que pasó a texto sale antes que el álbum del cierre."""
    sent, down = [], asyncio.Event()

    async def text(chat, body, **_):
        if not down.is_set():
            raise TelegramNetworkError(METHOD, "corte")
        sent.append(body)

    async def album(chat, event, thread, caption=None):
        sent.append(caption)

    tg.bot.send_message = text
    tg.create_and_send_close_album = album
    tg._sender_task = asyncio.create_task(tg._sender_loop())
    try:
        await tg._send_caption(CHAT, "apertura", "T")
        notice = asyncio.create_task(tg.send_close_notice(CHAT, {}, "T", "cierre"))
        for _ in range(20):
            await asyncio.sleep(0)
        assert not notice.done() and not sent
        down.set()
        await asyncio.wait_for(notice, 2)
        assert sent == ["apertura", "cierre"]
    finally:
        tg._sender_task.cancel()


async def test_full_queue_never_blocks_whoever_watches_prices(tg):
    async with asyncio.timeout(2):
        for n in range(1005):
            await tg._enqueue(CHAT, str(n))
    assert tg._out_q.qsize() == 1000 and tg._out_q.get_nowait()[1] == "5"
