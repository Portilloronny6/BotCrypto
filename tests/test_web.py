"""El monitor se prueba contra HTTP local, un mux sin red y respuestas simuladas de Telegram."""

import asyncio
import hmac
import json
import math
import sys
import time
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import urlencode

import aiohttp
import pytest
from aiogram import Dispatcher
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.methods import SendMessage, SetChatMenuButton
from aiogram.types import Message, Update
from aiohttp.test_utils import TestClient, TestServer

from bot.app import App
from bot.config import Config
from bot.main import main
from bot.paper.state import restore_strategy, strategy_state
from bot.rest.bybit_rest import candle_end_ms, fetch_chart, fetch_ohlcv
from bot.strategy.realtime import StrategyRT
from bot.web.journal import Journal
from bot.web.market import Chart, _bar, _indicators, _overlay
from bot.web.server import Viewer
from bot.web.snapshot import snapshot
from bot.ws.public import PublicMux

TOKEN = "123456:example-token"
ADMIN = 42
PAIR = "BTCUSDT"
ORIGIN = "https://monitor.example.org"
HEADERS = {"Origin": ORIGIN}
MINUTE = 60_000


def mini(**kwargs):
    return Config(
        web_enabled=True,
        telegram_token=TOKEN,
        tg_admin_chat_id=ADMIN,
        telegram_webapp_url=ORIGIN,
        symbols=(PAIR,),
        **kwargs,
    )


def signed(user=ADMIN, age=0, **extra):
    fields = {
        "auth_date": str(int(time.time()) - age),
        "query_id": "test=1+2",
        "user": json.dumps({"id": user, "is_bot": False, "first_name": "Demo"}),
        **extra,
    }
    text = "\n".join(f"{key}={value}" for key, value in sorted(fields.items()))
    key = hmac.digest(b"WebAppData", TOKEN.encode(), "sha256")
    return urlencode(dict(fields, hash=hmac.digest(key, text.encode(), "sha256").hex()))


def message(text="Aviso", chat=ADMIN, kind="private", **kwargs):
    return Message.model_validate(
        dict(message_id=7, date=int(time.time()), text=text, chat={"id": chat, "type": kind}, **kwargs)
    )


def bars(n=100, code="1"):
    step = int(code) * MINUTE
    start = int(time.time() * 1000) // step * step - n * step
    result = []
    for i in range(n + 1):
        p = 100 + (i % 33) ** 2 / 41
        result.append(
            dict(
                open=p,
                high=p + 2,
                low=p - 1,
                close=p + 1,
                start=start,
                closed_at=start + step - 1,
                volume=10 + i,
                confirmed=i < n,
            )
        )
        start += step
    return result


def event(chart, row, stamp=0):
    return {"topic": chart.topic, "ts": stamp, "data": [dict(row, end=row["closed_at"], confirm=row["confirmed"])]}


def test_disabled_and_paper_cli(monkeypatch, capsys):
    assert App(Config()).dashboard is None
    monkeypatch.setenv("TELEGRAM_WEBAPP_URL", ORIGIN)
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", TOKEN)
    monkeypatch.setenv("BYBIT_API_SECRET", "sensitive")
    monkeypatch.setenv("EXECUTE_ORDERS", "1")
    monkeypatch.setattr(sys, "argv", ["bot", "--paper", "--web", "--check"])
    main()
    out = capsys.readouterr().out
    assert "Monitor web" in out and "Modo consola" in out and "Órdenes desactivadas" in out
    assert TOKEN not in out and "sensitive" not in out


@pytest.mark.parametrize(
    "kwargs",
    [
        {"web_host": "0.0.0.0"},
        {"web_host": "localhost"},
        {"web_port": 0},
        {"web_port": 65536},
        {"web_host": "0.0.0.0", "web_password": "insuficiente"},
        {"telegram_webapp_url": ORIGIN},
        {"telegram_webapp_url": ORIGIN, "telegram_token": TOKEN},
        *[
            dict(telegram_token=TOKEN, tg_admin_chat_id=ADMIN, telegram_webapp_url=url)
            for url in (
                "http://example.org",
                ORIGIN + "/x",
                ORIGIN + "?token=3",
                ORIGIN + "#fragment",
                "https://u:pw@test.test",
                "https://test..org",
                ORIGIN + ":0",
                ORIGIN + ":90000",
            )
        ],
    ],
)
def test_bad_public_config(kwargs):
    with pytest.raises(ValueError):
        Config(web_enabled=True, **kwargs)


async def test_mini_private_validated_session_and_logout():
    dashboard = App(mini()).dashboard
    async with TestClient(TestServer(dashboard.application())) as client:
        home = await client.get("/")
        assert "telegram.org/js/" in await home.text()
        assert "frame-ancestors https://web.telegram.org" in home.headers["Content-Security-Policy"]
        assert home.headers["Cache-Control"] == "no-store"
        assert (await client.post("/api/session", json={"initData": signed()})).status == 403
        assert (await client.post("/api/session", data="{}", headers=HEADERS)).status == 415
        assert (await client.post("/api/session", json=[], headers=HEADERS)).status == 400
        for data in [
            "",
            "invalid",
            signed(15),
            signed(ADMIN, 301),
            signed(age=-90),
            signed(chat_type="group"),
            signed().replace("Demo", "Other"),
            signed() + "1",
        ]:
            r = await client.post("/api/session", json={"initData": data}, headers=HEADERS)
            assert r.status == 401 and "token" not in await r.json()
        async with client.ws_connect("/api/live", headers=HEADERS) as ws:
            await ws.send_json({"token": ""})
            assert (await ws.receive()).data == 4003
        assert dashboard._feed is None
        r = await client.post("/api/session", json={"initData": signed()}, headers=HEADERS)
        assert r.status == 200 and "Set-Cookie" not in r.headers
        token = (await r.json())["token"]
        assert token and dashboard.access.valid(token)
        assert (await client.delete("/api/session", json={"token": token}, headers=HEADERS)).status == 204
        assert not dashboard.access.valid(token)


async def test_password_limit_does_not_lock_out_the_mini_app():
    cfg = mini(web_password="private-web-password-example")
    assert cfg.web_password not in repr(cfg)
    async with TestClient(TestServer(App(cfg).dashboard.application())) as client:

        async def login(**kwargs):
            return await client.post("/api/session", json=kwargs, headers=HEADERS)

        r = await login(password=cfg.web_password)
        assert r.status == 200
        for _ in range(8):
            assert (await login(password="bad")).status == 401
        assert (await login(password=cfg.web_password)).status == 429
        assert (await login(initData=signed())).status == 200


async def test_public_shell_loads_local_assets_without_exposing_private_state():
    cfg = mini(web_password="private-web-password-example")
    dashboard = App(cfg).dashboard
    dashboard.journal._record("Texto", [message("Solo en la sesión privada")])
    async with TestClient(TestServer(dashboard.application())) as client:
        page = await client.get("/")
        html = await page.text()
        assert "<title>CryptoPortillo · Monitor</title>" in html
        assert "BotCrypto" not in html
        assert all(secret not in html for secret in (TOKEN, cfg.web_password, "Solo en la sesión privada"))
        assert "wss://monitor.example.org" in page.headers["Content-Security-Policy"]
        assert page.headers["Referrer-Policy"] == "no-referrer"
        for path, mime in {
            "app.js": "javascript",
            "chart.js": "javascript",
            "vendor/lightweight-charts-5.4.0.mjs": "javascript",
            "panels.js": "javascript",
            "ui.js": "javascript",
            "style.css": "text/css",
            "brand.svg": "image/svg+xml",
            "vendor/icons.svg": "image/svg+xml",
            "vendor/inter.woff2": "font/woff2",
            "vendor/geist-mono.woff2": "font/woff2",
        }.items():
            response = await client.get("/assets/" + path)
            assert response.status == 200 and mime in response.content_type and await response.read(), path
            assert response.headers["X-Content-Type-Options"] == "nosniff"
        partial = await client.get("/assets/vendor/inter.woff2", headers={"Range": "bytes=0-3"})
        assert partial.status == 206 and partial.content_type == "font/woff2" and await partial.read() == b"wOF2"
        missing = await client.get("/assets/vendor/missing.woff2")
        assert missing.status == 404 and missing.content_type != "font/woff2"
        assert (await client.get("/assets/")).status == 403
        assert dashboard._feed is None


async def test_loopback_rejects_external_origin_host_and_proxy():
    dashboard = App(Config(web_enabled=True)).dashboard
    async with TestClient(TestServer(dashboard.application())) as client:
        origin = str(client.make_url("/").origin())
        html = await (await client.get("/")).text()
        assert "telegram.org/js/" not in html
        assert (await client.get("/assets/app.js")).status == 200
        assert (await client.get("/assets/vendor/lightweight-charts-5.4.0.mjs")).status == 200
        for headers in [
            {},
            HEADERS,
            {"Origin": origin, "X-Forwarded-For": "1.2.3.4"},
            {"Origin": "http://unauthorized.test", "Host": "unauthorized.test"},
        ]:
            assert (await client.post("/api/session", json={}, headers=headers)).status == 403
        assert (await client.post("/api/session", json={}, headers={"Origin": origin})).status == 200
        with pytest.raises(aiohttp.WSServerHandshakeError) as error:
            await client.ws_connect("/api/live", headers=HEADERS)
        assert error.value.status == 403


async def test_observer_records_only_confirmed_messages_and_redacts_secrets():
    cfg = mini(tg_mirror_enabled=True, tg_channel_id=-55, web_password="private-web-password-example")
    journal = Journal(cfg)
    method = SendMessage(chat_id=ADMIN, text="request")
    result = message(f"Confirmación {TOKEN} {cfg.web_password}")
    assert await journal.observe(AsyncMock(return_value=result), None, method) is result
    assert journal.messages[0]["text"] == "Confirmación [oculto] [oculto]"
    with pytest.raises(RuntimeError):
        await journal.observe(AsyncMock(side_effect=RuntimeError), None, method)
    journal._record("Texto", [message(chat=74)])
    journal._record("Texto", [message(chat=ADMIN, kind="group")])
    journal._record("Edición", [True])
    assert len(journal.messages) == 1
    journal._record(
        "Álbum", [message(None, -55, "channel", caption="Uno"), message(None, -55, "channel", caption="Dos")]
    )
    assert journal.messages[0]["channel"] and journal.messages[0]["text"] == "Uno\nDos"
    journal._record("Edición", [message("Cambio", edit_date=1700000000)])
    assert journal.messages[0]["at"] == 1700000000000
    assert all("chat_id" not in m for m in journal.messages)
    public = Journal(Config(telegram_token=TOKEN))
    public._record("Texto", [result])
    assert not public.messages


async def test_real_private_menu_dispatch_and_middleware(monkeypatch):
    methods = []
    ready = asyncio.Event()

    async def polling(self, **kwargs):
        ready.set()
        await asyncio.Event().wait()

    async def fake_api(self, bot, method, **kwargs):
        methods.append(method)
        if isinstance(method, SendMessage):
            return message("Respuesta confirmada")
        return True

    monkeypatch.setattr(Dispatcher, "_polling", polling)
    monkeypatch.setattr(AiohttpSession, "make_request", fake_api)
    app = App(mini())
    tg = app.notifier
    try:
        await tg.start()
        await asyncio.wait_for(ready.wait(), 3)
        menu = next(m for m in methods if isinstance(m, SetChatMenuButton))
        assert menu.chat_id == ADMIN and menu.menu_button.web_app.url == ORIGIN
        for sender in (88, ADMIN):
            update = Update.model_validate(
                {
                    "update_id": sender,
                    "message": {
                        "message_id": 12,
                        "date": 1700000000,
                        "text": "/monitor",
                        "chat": {"id": sender, "type": "private"},
                        "from": {"id": sender, "is_bot": False, "first_name": "Demo"},
                    },
                }
            )
            await tg.dp.feed_update(tg.bot, update)
        (sent,) = [method for method in methods if isinstance(method, SendMessage)]
        assert sent.chat_id == ADMIN
        assert "CryptoPortillo" in sent.text
        assert sent.reply_markup.inline_keyboard[0][0].web_app.url == ORIGIN
        (item,) = app.dashboard.journal.messages
        assert item["text"] == "Respuesta confirmada"
    finally:
        await tg.stop()


async def test_rest_chart_keeps_forming_bar_out_of_bot(monkeypatch):
    data = [
        ["180000", "12", "15", "10", "12", "8"],
        ["120000", "10", "15", "10", "14", "3.45"],
        ["60000", "11", "12", "10", "11.5", "nan"],
        ["0", "11", "8", "7", "9", "5"],
    ]
    monkeypatch.setattr("bot.rest.bybit_rest._market_data", AsyncMock(return_value=(data, 125000)))
    chart = await fetch_chart("spot", PAIR, "1", testnet=False, session=None)
    assert [(b["confirmed"], b["volume"]) for b in chart] == [(True, None), (False, 3.45)]
    bot = await fetch_ohlcv("spot", PAIR, "1")
    assert len(bot) == 1 and bot[0]["start"] == MINUTE and "volume" not in bot[0]


def test_real_indicator_values_and_backward_compatible_restart():
    candles = bars(370)[:-1]
    core = StrategyRT(PAIR, "1m", collect_chart=True)
    core.replay(candles)
    state = json.loads(json.dumps(strategy_state(core)))
    assert len(state["chart"]) == 200
    restored = restore_strategy(PAIR, "1m", state, collect_chart=True)
    assert strategy_state(restored) == state
    calc = _indicators(StrategyRT(PAIR, "1m"), [_bar(r) for r in candles[-240:]])
    actual = _overlay(calc, restored, "1")
    assert len(actual) == 240
    assert actual[-1]["adx"] == core.adx.adx and actual[-1]["atr"] == core.atr.value
    assert actual[-1]["ema55"] == core.ema_slow.value
    assert actual[-1]["lb"] == core._lb_prev
    assert actual[-200]["ema10"] == core.ema10_hist[0] != calc[-200]["ema10"]
    assert actual[-1]["volume"] == candles[-1]["volume"]
    del state["chart"]
    old = restore_strategy(PAIR, "1m", state, collect_chart=True)
    assert _overlay(calc, old, "1")[-1] == actual[-1]
    assert "chart" not in strategy_state(old)


def test_overlay_warmup_and_nonconsecutive_months():
    s = StrategyRT(PAIR, "1M", collect_chart=True)
    starts = [int(datetime(2024, m, 1, tzinfo=UTC).timestamp() * 1000) for m in (1, 2, 4)]
    for i, start in enumerate(starts):
        s.on_candle_close({"closed_at": candle_end_ms(start, "M"), "open": 10, "high": 15, "low": 9, "close": 11 + i})
    assert [r["time"] * 1000 for r in _overlay([], s, "M")] == starts


async def test_chart_gap_recovery_out_of_order_and_late_rest():
    rows = bars()
    feed = SimpleNamespace(
        app=SimpleNamespace(strategies={}),
        load=AsyncMock(return_value=rows),
        mux=SimpleNamespace(get_topic_status=lambda *a, **k: {"healthy": True}),
    )
    chart = Chart(feed, (PAIR, "1m"))
    await chart._refresh(True)
    chart.update()
    assert chart.status() == "live" and len(chart.bars) == 100
    forming = rows[-1]
    await chart.receive(event(chart, dict(forming, close=forming["high"]), 20))
    await chart.receive(event(chart, forming, 10))
    await chart.receive(event(chart, dict(forming, close=float("inf")), 30))
    assert chart.current["close"] == forming["high"]
    await chart.receive(event(chart, dict(forming, confirmed=True), 40))
    await chart.receive(event(chart, forming, 45))
    await chart._refresh(False)
    chart.update()
    assert chart.current is None and len(chart.bars) == 101
    missing = dict(forming, start=forming["start"] + MINUTE, closed_at=forming["closed_at"] + MINUTE, confirmed=True)
    later = dict(
        forming, start=forming["start"] + 2 * MINUTE, closed_at=forming["closed_at"] + 2 * MINUTE, confirmed=True
    )
    await chart.receive(event(chart, later, 50))
    await chart._refresh(False)
    chart.update()
    assert chart.status() == "gap"
    feed.load.return_value = [missing, later]
    await chart._refresh(True)
    chart.update()
    assert chart.status() == "live" and len(chart.bars) == 103
    feed.load.return_value = []
    await chart._refresh(True)
    assert chart.status() == "stale" and chart.bars
    await chart.close()


@pytest.mark.parametrize("tracked", [True, False])
async def test_first_frame_after_close_keeps_volume_and_advances_once(tracked):
    rows = bars()
    strategy = StrategyRT(PAIR, "1m", collect_chart=True)
    strategy.replay(rows[:-1])
    feed = SimpleNamespace(
        app=SimpleNamespace(strategies={(PAIR, "1m"): strategy} if tracked else {}),
        load=AsyncMock(return_value=rows),
    )
    chart = Chart(feed, (PAIR, "1m"))
    try:
        await chart._refresh(True)
        chart.update()
        confirmed = dict(rows[-1], confirmed=True, volume=42.25)
        following = dict(confirmed, start=confirmed["start"] + MINUTE, closed_at=confirmed["closed_at"] + MINUTE)
        await chart.receive(event(chart, confirmed, 10))
        await chart.receive(event(chart, dict(following, confirmed=False, volume=1), 20))
        strategy.on_candle_close(confirmed)
        chart.update()
        published = chart.bars
        assert published[-1]["end"] == confirmed["closed_at"] and published[-1]["volume"] == 42.25
        assert published[-1]["adx"] == strategy.adx.adx
        assert chart.current["volume"] == 1 and chart.current["end"] == following["closed_at"]
        await asyncio.sleep(0)
        chart.update()
        assert chart.bars is published
        feed.load.assert_awaited_once()
    finally:
        await chart.close()


def test_snapshot_positions_privacy_and_net_closure():
    app = App(mini())
    journal = app.dashboard.journal
    assert not snapshot(app, journal)["positions"] and not app.pm_by_user
    app._get_pm_for(77).add("PRIVATE", "short", None, None, {"entry": 44})
    manager = app._get_pm_for(ADMIN)
    meta = {
        "entry": 100,
        "entry_at": 1700000000,
        "qty": 2,
        "qty_init": 2,
        "qty_remain": 1,
        "category": "spot",
        "interval": "1h",
        "trail_stop": 95,
        "entry_order_id": "sensitive",
        "tp1_pct": 0.01,
        "tp2_pct": 0.02,
        "fee_rate": 0.001,
    }
    pos = manager.add(PAIR, "long", None, None, meta)
    app.last_prices[PAIR] = 110
    app.watch.fresh = lambda _: True
    state = snapshot(app, journal)
    assert "PRIVATE" not in json.dumps(state) and "sensitive" not in json.dumps(state)
    (p,) = state["positions"]
    assert p["pnl"] == 10 and p["stop"] is None and p["paused"]
    assert [x["price"] for x in p["targets"]] == [101, 102]
    pos.meta["tp1_done"] = True
    assert snapshot(app, journal)["positions"][0]["stop"] == 95
    pos.meta["exit_mode"] = "lazybear"
    assert not snapshot(app, journal)["positions"][0]["targets"]
    ev = manager.close(PAIR, "1h", 110, 1700100000)
    ev["reason"] = "TRAIL_STOP"
    (closed,) = snapshot(app, journal)["history"]
    assert closed["pnl"] == ev["pnl_net"] and closed["reason"] == "Stop por ATR"
    assert closed["closed"] == 1700100000000 and "reference" not in closed


def test_reset_messages_when_database_history_arrives():
    fake = SimpleNamespace(charts={})
    viewer = Viewer(None)
    journal = Journal(mini())
    journal._record("Texto", [message("uno")])
    assert viewer.frame({}, fake, journal)["resetMessages"]
    journal._record("Texto", [message("dos")])
    assert len(viewer.frame({}, fake, journal)["messages"]) == 1
    journal.loaded = True
    journal.revision += 1
    assert len(viewer.frame({}, fake, journal)["messages"]) == 2


async def test_multiple_readonly_websockets_subscriptions_and_shutdown(monkeypatch, unused_tcp_port):
    async def idle(self):
        await self._stop.wait()

    async def historical(self, symbol, code):
        return bars(75, code)

    monkeypatch.setattr(PublicMux, "run", idle)
    monkeypatch.setattr("bot.web.market.MarketFeed.load", historical)
    app = App(Config(web_enabled=True, web_port=unused_tcp_port, symbols=(PAIR, "ETHUSDT")))
    mux = app._mux_for(app.cfg.market)
    existing = AsyncMock()
    ticker = "tickers.BTCUSDT"
    await mux.subscribe(ticker, existing)
    dash = app.dashboard
    origin = f"http://127.0.0.1:{unused_tcp_port}"
    await dash.start()

    async def read(ws, field):
        async with asyncio.timeout(4):
            while field not in (update := await ws.receive_json()):
                pass
            return update

    try:
        async with aiohttp.ClientSession(base_url=origin, headers={"Origin": origin}) as client:
            async with client.ws_connect("/api/live") as ws:
                await ws.send_json({"token": ""})
                first = await read(ws, "bot")
                assert first["bot"]["symbols"] == [PAIR, "ETHUSDT"]
                assert first["chart"]["symbol"] == PAIR and first["chart"]["tf"] == "15m"
                assert not first["positions"] and not first["plans"]
                loaded = first if first.get("bars") else await read(ws, "bars")
                assert len(loaded["bars"]) == 75
                assert loaded["current"]["time"] > loaded["bars"][-1]["time"]
                await mux.on_message({"topic": ticker, "data": {"lastPrice": "111.3", "price24hPcnt": "0.123"}})
                assert (await read(ws, "quotes"))["quotes"][PAIR]["price"] == 111.3
                assert existing.await_count == 1 and not app.last_prices
                async with client.ws_connect("/api/live") as other:
                    await other.send_json({"token": ""})
                    await read(other, "bars")
                    assert len(dash._feed.charts) == 1
                    chart = dash._feed.charts[PAIR, "15m"]
                    changed = bars(75, "15")[-1]
                    changed["close"] = changed["high"]
                    await mux.on_message(event(chart, changed))
                    delta = await read(ws, "current")
                    assert delta["current"]["close"] == changed["close"] and "bars" not in delta
                    await ws.send_json({"symbol": "ETHUSDT", "tf": "1m"})
                    assert (await read(ws, "chart"))["chart"]["tf"] == "1m"
                    assert len(dash._feed.charts) == 2
                    await ws.send_json({"order": "BUY"})
                    async with asyncio.timeout(3):
                        while (msg := await ws.receive()).type == aiohttp.WSMsgType.TEXT:
                            pass
                    assert msg.data == 1008
                    assert not app.stream_refs and not app.symbol_refs and not app.strategies
                    assert not app.pm.list_open()
            async with asyncio.timeout(3):
                while dash._feed:
                    await asyncio.sleep(0.02)
            assert mux._callbacks == {ticker: [existing]}
            async with client.ws_connect("/api/live") as ws:
                await ws.send_json({"token": ""})
                await read(ws, "bot")
                shutdown = asyncio.create_task(app.shutdown())
                assert (await ws.receive()).type == aiohttp.WSMsgType.CLOSE
                await asyncio.wait_for(shutdown, 4)
        assert not dash._clients and not dash._sockets
        assert not mux._callbacks and dash._task.done()
    finally:
        await app.shutdown()


@pytest.fixture
async def light_plan(monkeypatch):
    async def idle(self):
        await self._stop.wait()

    monkeypatch.setattr(PublicMux, "run", idle)
    app = App(Config(web_enabled=True, symbols=(PAIR,), warmup_enabled=False, dependency_profile="Light"))
    try:
        await app.start_stream(PAIR, "15m")
        await app.start_stream(PAIR, "1h")
        yield app
    finally:
        await app.shutdown()


async def test_view_only_interval_does_not_change_bot_conditions(light_plan):
    app = light_plan
    root = app.strategies[PAIR, "15m"]
    root.replay(bars(230, "15")[:-1])
    before = strategy_state(root)
    state = snapshot(app, app.dashboard.journal)
    assert state["plans"][PAIR]["roots"] == {"15m": ["1h"]}
    frame = state["plans"][PAIR]["frames"]["15m"]
    assert frame["adx"] == root.adx.adx and frame["color"] == root.last_condition["lb_color"]
    assert frame["closed"] == root.last_closed_at and not frame["stale"]
    assert len(state["plans"][PAIR]["spark"]) == 36
    chart = Chart(SimpleNamespace(app=app, load=AsyncMock(return_value=bars())), (PAIR, "1m"))
    await chart._refresh(True)
    chart.update()
    assert strategy_state(root) == before and (PAIR, "1m") not in app.stream_refs
    await chart.close()


async def test_snapshot_skips_missing_conditions_during_warmup_and_delays(light_plan):
    app = light_plan
    journal = app.dashboard.journal
    assert snapshot(app, journal)["plans"][PAIR]["frames"]["15m"]["missing"] is None
    app.strategies[PAIR, "15m"].replay(bars(19, "15")[:-1])
    app.strategies[PAIR, "1h"].replay(bars(20, "60")[:-1])
    frames = snapshot(app, journal)["plans"][PAIR]["frames"]
    assert frames["15m"]["warmup"] == 1 and frames["15m"]["missing"] is None
    assert frames["1h"]["adx"] > 34 and frames["1h"]["missing"]["BUY"] == []
    app.watch.stale.add(app.kline_workers[PAIR, "1h"].topic)
    delayed = snapshot(app, journal)["plans"][PAIR]["frames"]["1h"]
    assert delayed["stale"] and delayed["missing"] is None


async def test_snapshot_waits_for_next_close_when_entry_filter_changes(light_plan):
    root = light_plan.strategies[PAIR, "15m"]
    rows = bars(92, "15")[:-1]
    root.replay(rows[:-1])
    assert root.missing_conditions()["BUY"] == ["streak"]
    root.set_strict_entry_lb(False)
    assert root.missing_conditions() is None and not root.last_cond_long
    root.on_candle_close(rows[-1])
    assert root.missing_conditions()["BUY"] == [] and root.last_cond_long


async def test_snapshot_keeps_entry_blocks_separate_from_indicator_filters(light_plan):
    root = light_plan.strategies[PAIR, "15m"]
    root.replay(bars(90, "15")[:-1])
    root.last_condition["waiting_reasons"] = ["Reentrada"]
    frame = snapshot(light_plan, light_plan.dashboard.journal)["plans"][PAIR]["frames"]["15m"]
    assert frame["signal"] == "BUY" and not frame["missing"]["BUY"]
    assert frame["waiting"] == ["Reentrada"]
    assert frame["close"] == root.hist_close[-1]
    assert frame["ema10"] == root.ema_fast.value and frame["ema55"] == root.ema_slow.value
    assert frame["adxHistory"] == list(root.adx_hist)


@pytest.mark.parametrize(
    "adx, pending",
    [(22.9999, ["adx"]), (23, ["adx"]), (math.nextafter(23, math.inf), []), (34, []), (34.0001, []), (100, [])],
)
async def test_snapshot_uses_unrounded_adx_for_entry(light_plan, monkeypatch, adx, pending):
    app = light_plan
    root = app.strategies[PAIR, "15m"]
    rows = bars(24, "15")[:-1]
    root.replay(rows[:-3])
    monkeypatch.setattr(root.adx, "update", lambda *_: root.adx.adx)
    for row, value in zip(rows[-3:], (21, 22, adx), strict=True):
        root.adx.adx = value
        signal = root.on_candle_close(row)
    frame = snapshot(app, app.dashboard.journal)["plans"][PAIR]["frames"]["15m"]
    assert frame["missing"]["BUY"] == pending
    assert frame["signal"] == (signal and signal["type"]) == (None if pending else "BUY")


@pytest.mark.parametrize("side, opposite", [("BUY", "SELL"), ("SELL", "BUY")])
@pytest.mark.parametrize("count, pending", [(20, []), (84, ["emas"]), (88, ["momentum"]), (90, []), (91, ["streak"])])
async def test_snapshot_missing_matches_each_timeframe_after_restart(light_plan, side, opposite, count, pending):
    app = light_plan
    # La misma serie produce una pendiente neutra, luego la quinta y sexta barras claras.
    # Al reflejar los precios se comprueba el tramo equivalente de cortos.
    for tf, code in (("15m", "15"), ("1h", "60")):
        rows = bars(count, code)[:-1]
        if side == "SELL":
            for r in rows:
                r.update(open=200 - r["open"], close=200 - r["close"], high=200 - r["low"], low=200 - r["high"])
        app.strategies[PAIR, tf].replay(rows)
    frames = snapshot(app, app.dashboard.journal)["plans"][PAIR]["frames"]
    assert frames["15m"]["missing"][side] == pending
    assert frames["1h"]["missing"][side] == ([] if count == 91 else pending)
    for frame in frames.values():
        if count == 20:
            assert frame["adx"] > 34
        assert "price" in frame["missing"][opposite]
        assert frame["signal"] == (None if frame["missing"][side] else side)
    state = strategy_state(app.strategies[PAIR, "15m"])
    app.strategies[PAIR, "15m"] = restore_strategy(PAIR, "15m", state)
    assert snapshot(app, app.dashboard.journal)["plans"][PAIR]["frames"] == frames


async def test_only_telegram_can_authorize_one_browser_at_a_time():
    dash = App(mini()).dashboard
    async with TestClient(TestServer(dash.application())) as client:

        async def pair(token):
            return await client.post("/api/pair", headers={**HEADERS, "Authorization": "Bearer " + token})

        async def redeem(code):
            return await client.post("/api/session", json={"code": code}, headers=HEADERS)

        assert (await pair("invalid")).status == 403
        auth = await (await client.post("/api/session", json={"initData": signed()}, headers=HEADERS)).json()
        assert auth["canPair"]
        primary = auth["token"]
        first = await (await pair(primary)).json()
        second = await (await pair(primary)).json()
        assert first["code"] != second["code"]
        assert (await redeem(first["code"])).status == 401
        code = second["code"]
        formatted = "-".join(code[i : i + 4] for i in range(0, 12, 4)).lower()
        browser = await (await redeem(formatted)).json()
        assert dash.access.valid(browser["token"]) and not browser["canPair"]
        assert (await redeem(formatted)).status == 401
        assert (await pair(browser["token"])).status == 403
        third = await (await pair(primary)).json()
        dash.access._pairing = third["code"], primary, time.monotonic() - 1
        assert (await redeem(third["code"])).status == 401
        last = await (await pair(primary)).json()
        await client.delete("/api/session", json={"token": primary}, headers=HEADERS)
        assert (await redeem(last["code"])).status == 401


async def test_ping_keeps_the_view_and_idle_frames_beat_the_page_limit(monkeypatch, unused_tcp_port):
    async def idle(self):
        await self._stop.wait()

    monkeypatch.setattr(PublicMux, "run", idle)
    monkeypatch.setattr("bot.web.market.MarketFeed.load", AsyncMock(return_value=bars(70, "15")))
    app = App(Config(web_enabled=True, web_port=unused_tcp_port, symbols=(PAIR,)))
    origin = f"http://127.0.0.1:{unused_tcp_port}"
    await app.dashboard.start()
    try:
        async with aiohttp.ClientSession(base_url=origin, headers={"Origin": origin}) as client:
            async with client.ws_connect("/api/live") as ws, asyncio.timeout(9):
                await ws.send_json({"token": "", "compact": True})
                while not (await ws.receive_json()).get("bars"):
                    pass  # La primera trama puede salir antes de que cargue el histórico.
                last, quiet = time.monotonic(), 0
                while quiet < 2:
                    await ws.send_str('{"ping":1}')
                    update = await ws.receive_json()
                    # Repetir el histórico en cada señal costaría 50 KB cada dos segundos.
                    assert "bars" not in update and "patchBars" not in update
                    assert time.monotonic() - last < 4
                    last = time.monotonic()
                    quiet += set(update) == {"at"}
                viewer = next(iter(app.dashboard._clients))
                assert viewer.key == (PAIR, "15m")
                # Solo se admite la señal exacta. El panel sigue sin aceptar órdenes.
                await ws.send_json({"ping": 1, "order": "BUY"})
                while (reply := await ws.receive()).type == aiohttp.WSMsgType.TEXT:
                    pass
                assert reply.data == 1008
    finally:
        await app.shutdown()


async def test_paired_websocket_receives_new_messages_and_stops_when_logged_out(monkeypatch, unused_tcp_port):
    async def idle(self):
        await self._stop.wait()

    monkeypatch.setattr(PublicMux, "run", idle)
    monkeypatch.setattr("bot.web.market.MarketFeed.load", AsyncMock(return_value=bars(70, "60")))
    app = App(mini(web_port=unused_tcp_port))
    dash = app.dashboard
    app._get_pm_for(ADMIN).add(PAIR, "long", None, None, {"interval": "1h", "entry": 110, "qty": 2})
    await dash.start()
    try:
        async with aiohttp.ClientSession(base_url=f"http://127.0.0.1:{unused_tcp_port}", headers=HEADERS) as client:
            mini_session = await (await client.post("/api/session", json={"initData": signed()})).json()
            pairing = await client.post("/api/pair", headers={"Authorization": "Bearer " + mini_session["token"]})
            browser = await (await client.post("/api/session", json={"code": (await pairing.json())["code"]})).json()
            assert not browser["canPair"]
            token = {"token": browser["token"]}
            async with client.ws_connect("/api/live") as ws, asyncio.timeout(6):
                await ws.send_json(token)
                initial = await ws.receive_json()
                assert initial["chart"]["tf"] == "1h" and initial["positions"][0]["entry"] == 110
                assert initial["resetMessages"] and not initial["messages"]
                dash.journal._record("Texto", [message("Entrada confirmada")])
                while "messages" not in (update := await ws.receive_json()):
                    pass
                assert [m["text"] for m in update["messages"]] == ["Entrada confirmada"]
                assert (await client.delete("/api/session", json=token)).status == 204
                dash.journal._record("Texto", [message("Después del cierre de sesión")])
                while (reply := await ws.receive()).type == aiohttp.WSMsgType.TEXT:
                    assert "messages" not in reply.json()
                assert reply.type == aiohttp.WSMsgType.CLOSE and reply.data == 4003
                assert dash.access.valid(mini_session["token"])
    finally:
        await app.shutdown()


def test_updates_send_only_changed_prices_and_can_reselect_same_series():
    app = App(mini())
    chart = Chart(SimpleNamespace(), (PAIR, "1m"))
    feed = SimpleNamespace(category="spot", charts={chart.key: chart})
    view = Viewer(None)
    view.select(chart.key)
    journal = app.dashboard.journal
    one = {"bot": {}, "quotes": {PAIR: {"price": 100}, "ETHUSDT": {"price": 22}}}
    two = {"bot": {}, "quotes": {PAIR: {"price": 101}, "ETHUSDT": {"price": 22}}}
    assert view.frame(one, feed, journal)["quotes"] == one["quotes"]
    assert view.frame(two, feed, journal)["quotes"] == {PAIR: {"price": 101}}
    assert not view.frame(two, feed, journal)
    view.select(("ETHUSDT", "1m"))
    view.select(chart.key)
    assert "bars" in view.frame(two, feed, journal)


def test_compact_updates_keep_corrections_and_send_full_series_on_selection():
    app = App(mini())
    chart = Chart(SimpleNamespace(), (PAIR, "1m"))
    chart.bars = [_bar(r) for r in bars(500)[:-1]]
    feed = SimpleNamespace(category="spot", charts={chart.key: chart})
    journal = app.dashboard.journal
    view = Viewer(None)
    view.compact = True
    view.select(chart.key)
    first = view.frame({}, feed, journal)
    assert first["bars"] == chart.bars
    corrected = {**chart.bars[5], "volume": 315}
    new = {**chart.bars[-1], "time": chart.bars[-1]["time"] + 60, "end": chart.bars[-1]["end"] + MINUTE}
    chart.bars = [*chart.bars[1:5], corrected, *chart.bars[6:], new]
    update = view.frame({}, feed, journal)
    assert "bars" not in update and update["current"] is None
    assert update["patchBars"] == {"remove": [first["bars"][0]["time"]], "set": [corrected, new]}
    assert len(json.dumps(update)) < len(json.dumps(first)) / 20
    view.select(chart.key)
    assert view.frame({}, feed, journal)["bars"] == chart.bars
    chart.bars = [dict(bar, volume=None) for bar in chart.bars]
    assert view.frame({}, feed, journal)["bars"] == chart.bars
    view.compact = False
    chart.bars = [*chart.bars[:-1], new]
    assert view.frame({}, feed, journal)["bars"] == chart.bars


async def test_live_bar_during_slow_historical_request_wins():
    rows = bars()
    started = asyncio.Event()
    release = asyncio.Event()

    async def delayed(*_):
        started.set()
        await release.wait()
        return rows

    feed = SimpleNamespace(app=SimpleNamespace(strategies={}), load=delayed)
    chart = Chart(feed, (PAIR, "1m"))
    chart.update()
    await asyncio.wait_for(started.wait(), 1)
    last = rows[-1]
    await chart.receive(event(chart, dict(last, close=last["low"]), stamp=2000))
    release.set()
    await asyncio.wait_for(chart._job, 1)
    chart.update()
    assert len(chart.bars) == 100 and chart.current["close"] == last["low"]
    await chart.close()


def test_linear_valuation_uses_mark_and_blocks_during_pending_settlement():
    app = App(Config(symbols=(PAIR,), web_enabled=True, market="linear", paper_only=True))
    app.pm.add(
        PAIR,
        "short",
        None,
        None,
        dict(interval="1h", entry=100, qty_remain=2, qty_init=3, category="linear", leverage=5, trail_stop=103),
    )
    app.watch.fresh = lambda s: True
    app.last_prices[PAIR] = 110
    app.futures.update(PAIR, 98, 0, int(time.time() * 1000))
    journal = app.dashboard.journal
    (row,) = snapshot(app, journal)["positions"]
    assert row["price"] == row["mark"] == 98 and row["pnl"] == 4 and row["change"] == pytest.approx(0.02)
    assert row["stop"] == 103 and row["targets"][0]["price"] == 98
    app.futures._pending_ms = 1
    state = snapshot(app, journal)
    assert state["bot"]["pending"] and state["positions"][0]["pnl"] is None
