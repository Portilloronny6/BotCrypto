import asyncio
import math
from io import BytesIO
from unittest.mock import AsyncMock

import pytest
from aiogram.types import BufferedInputFile
from PIL import Image

from bot.notify.media import render_png
from bot.notify.telegram import TelegramNotifier
from bot.utils.generate_candle_chart import generate_candle_chart
from bot.utils.generate_trade_cards import generate_trade_card_with_icons


def data():
    series = []
    for i in range(200):
        price = 120 + 10 * math.sin(i / 15) + 2 * math.cos(i / 1.8) + i / 12
        series.append(
            dict(
                open=price + math.sin(i),
                high=price + 1.3,
                low=price - 1.3,
                close=price,
                closed_at=1_700_000_000_000 + i * 900000,
            )
        )
    return series


def valid_png(buffer):
    assert isinstance(buffer, BufferedInputFile)
    with Image.open(BytesIO(buffer.data), formats=["PNG"]) as image:
        assert image.width > 800 and image.height > 600
        image.verify()


async def test_positive_and_negative_cards_in_memory(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    cards = await asyncio.gather(
        *(render_png(generate_trade_card_with_icons, "card.png", roi_pct=roi) for roi in (-7.5, 6.1))
    )
    for card in cards:
        valid_png(card)
    assert cards[0].data != cards[1].data
    assert not list(tmp_path.iterdir())


async def test_album_and_entry_charts_are_in_memory(monkeypatch, tmp_path, caplog):
    monkeypatch.chdir(tmp_path)
    bars = data()
    fetch = AsyncMock(return_value=bars)
    monkeypatch.setattr("bot.notify.telegram.fetch_ohlcv", fetch)
    notifier = TelegramNotifier("1234:demo", testnet=True)
    notifier._safe_send_media_group = AsyncMock()
    notifier._safe_send_photo = AsyncMock()
    meta = dict(
        category="linear",
        interval="15m",
        entry_at=bars[165]["closed_at"],
        exit_at=bars[-1]["closed_at"],
        leverage=4,
        entry=bars[165]["close"],
    )
    event = dict(type="CLOSE", symbol="BTCUSDT", side="long", entry=meta["entry"], exit=bars[-1]["close"], meta=meta)
    await notifier.create_and_send_close_album(1, event, "trade", caption="Cierre")
    fetch.assert_awaited_once_with("linear", "BTCUSDT", "15", limit=200, testnet=True)
    notifier._safe_send_media_group.assert_awaited_once()
    _, media, kw = notifier._safe_send_media_group.await_args.args
    assert kw == {"_thread_key": "trade"} and len(media) == 2
    assert media[0].caption == "Cierre" and media[1].caption is None
    for part in media:
        valid_png(part.media)
    await notifier.create_and_send_candle_chart(1, event | {"type": "BUY"}, "trade", caption="Entrada")
    valid_png(notifier._safe_send_photo.await_args.args[1])
    assert not list(tmp_path.iterdir())
    assert not [r for r in caplog.records if r.levelno >= 40]


async def test_chart_requires_data_inside_event_loop():
    with pytest.raises(RuntimeError, match="asyncio"):
        generate_candle_chart(symbol="BTCUSDT", interval="1m")


def test_chart_preserves_output_path(tmp_path):
    outfile = str(tmp_path / "chart.png")
    assert generate_candle_chart(symbol="BTCUSDT", interval="15m", candles=data(), outfile=outfile, limit=50) == outfile
    with Image.open(outfile, formats=["PNG"]) as png:
        png.verify()


async def test_mirror_reuses_album_and_buffers(monkeypatch):
    bars = data()
    fetch = AsyncMock(return_value=bars)
    monkeypatch.setattr("bot.notify.telegram.fetch_ohlcv", fetch)
    tg = TelegramNotifier("1234:test", admin_chat_id=3, mirror_channel_id=-8)
    tg._safe_send_media_group = AsyncMock()
    event = {
        "symbol": "BTCUSDT",
        "type": "CLOSE",
        "side": "long",
        "entry": 110,
        "exit": 120,
        "meta": {
            "entry_at": bars[162]["closed_at"],
            "exit_at": bars[-1]["closed_at"],
            "category": "linear",
            "interval": "15m",
        },
    }
    await tg.create_and_send_close_album(3, event, "trade", caption="Cierre")
    fetch.assert_awaited_once()
    first, second = tg._safe_send_media_group.await_args_list
    assert (first.args[0], second.args[0]) == (3, -8)
    assert first.args[1] is second.args[1] and first.args[2] is not second.args[2]
