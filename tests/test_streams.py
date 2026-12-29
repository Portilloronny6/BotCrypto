import asyncio
import json
from unittest.mock import AsyncMock

import pytest
from websockets.asyncio.server import serve

from bot.app import App
from bot.config import Config
from bot.ws.kline_worker import KlineWorker
from bot.ws.private_exec_worker import PrivateExecWorker
from bot.ws.public import PublicMux
from bot.ws.ticker_worker import TickerWorker
from bot.ws.trade_worker import TradeWorker


async def eventually(predicate):
    async with asyncio.timeout(4):
        while not predicate():
            await asyncio.sleep(0.005)


async def test_real_socket_reconnect_snapshot_delta_and_unsubscribe():
    received = asyncio.Queue()
    topic = "tickers.BTCUSDT"
    subscriptions = []
    pong = asyncio.Event()

    async def bybit(ws):
        sub = json.loads(await ws.recv())
        subscriptions.append(sub)
        await ws.send(json.dumps({"op": "subscribe", "success": True, "req_id": sub["req_id"]}))
        await ws.send("invalid")
        await ws.send("[]")
        await ws.send(json.dumps({"topic": topic, "type": "snapshot", "data": {"lastPrice": "93", "bid1Price": "92"}}))
        if len(subscriptions) == 1:
            return
        await ws.send(json.dumps({"topic": topic, "type": "delta", "data": {"bid1Price": "92.5"}}))
        await ws.send('{"op":"ping","req_id":"42"}')
        if json.loads(await ws.recv()) == {"op": "pong", "req_id": "42"}:
            pong.set()
        await ws.send('{"op":"ping","ret_msg":"pong"}')
        await ws.wait_closed()

    mux = PublicMux("linear", testnet=True)
    assert mux.url == "wss://stream-testnet.bybit.com/v5/public/linear"
    async with serve(bybit, "127.0.0.1", 0) as server:
        mux.url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        await mux.subscribe(topic, received.put)
        await mux.subscribe(topic, received.put)
        try:
            async with asyncio.timeout(6):
                first, second, delta = [await received.get() for _ in range(3)]
                await pong.wait()
                await eventually(lambda: mux.last_pong_at)
            assert first == second and received.empty()
            assert delta["data"] == {"lastPrice": "93", "bid1Price": "92.5"}
            assert [sub["args"] for sub in subscriptions] == [[topic], [topic]]
            assert mux.get_topic_status(topic)["healthy"] and mux.reconnects == 1
        finally:
            await mux.unsubscribe(topic, received.put)
    assert not mux.is_connected() and not mux._consumers


async def test_console_lifecycle_with_overlap_between_rest_and_websocket(monkeypatch, caplog):
    sent = asyncio.Event()
    release = asyncio.Event()
    topics = []
    key = ("BTCUSDT", "1m")
    cfg = Config(symbols_by_tf={"BTCUSDT": ["1m"]}, bybit_testnet=True, use_trades_for_tpsl=True)
    app = App(cfg)
    mux = app._mux_for("spot")

    def bar(n):
        return {"open": 100, "high": 102, "low": 99, "close": 101, "closed_at": n * 60000 - 1}

    async def history(*args, **kwargs):
        assert kwargs["testnet"] and kwargs["session"] is app._session
        await release.wait()
        return [bar(n) for n in range(1, 201)]

    async def bybit(ws):
        async for message in ws:
            msg = json.loads(message)
            if msg["op"] != "subscribe":
                continue
            topic = msg["args"][0]
            topics.append(topic)
            if topic == "kline.1.BTCUSDT":
                data = [dict(bar(n), end=n * 60000 - 1, confirm=True) for n in [200, 201, 201]]
                await ws.send(json.dumps({"topic": topic, "data": data}))
                sent.set()
            elif topic == "tickers.BTCUSDT":
                await ws.send(json.dumps({"topic": topic, "data": {"lastPrice": "100"}}))

    monkeypatch.setattr("bot.app.fetch_ohlcv", history)
    async with serve(bybit, "127.0.0.1", 0) as server:
        mux.url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        monkeypatch.setattr("bot.app.fetch_market_symbols", AsyncMock(return_value={"BTCUSDT"}))
        running = asyncio.create_task(app.start())
        try:
            await asyncio.wait_for(sent.wait(), 3)
            await eventually(lambda: app.kline_queues[key].qsize() == 3)
            assert app.strategies[key].last_closed_at is None
            release.set()
            await asyncio.wait_for(app.kline_queues[key].join(), 3)
            assert app.get_last_condition(*key)["closed_at"] == bar(201)["closed_at"]
            await eventually(lambda: app.last_prices.get("BTCUSDT") == 100)
            assert set(topics) == {"tickers.BTCUSDT", "publicTrade.BTCUSDT", "kline.1.BTCUSDT"}
            await app.start_stream(*key)
            assert app.stream_refs[key] == 2 and app.symbol_refs[key[0]] == 2
            await app.stop_stream(*key)
            await app.stop_stream("BTCUSDT", "5m")
            assert app.stream_refs[key] == 1 and len(topics) == 3
            session = app._session
        finally:
            await app.shutdown()
            await asyncio.wait_for(running, 3)
            await app.shutdown()
        assert session.closed and not app.stream_refs and not app.ticker_tasks
        assert not mux._consumers and not mux.is_connected()
    assert not [r for r in caplog.records if r.levelno >= 40]


async def test_workers_reject_invalid_data_and_bound_queue():
    queue = asyncio.Queue(maxsize=1)
    worker = KlineWorker("spot", "btcusdt", "1", queue, 20, 10)
    bar = dict(open="1", high="2", low=".9", close="1.5", confirm=True, end=59999)
    await worker._on_msg(
        {
            "topic": worker.topic,
            "data": [
                {**bar, "confirm": False},
                {**bar, "close": "nan"},
                {**bar, "high": ".5"},
                None,
                bar,
                {**bar, "end": 119999},
            ],
        }
    )
    assert queue.get_nowait() == ("BTCUSDT", "1", 1.0, 2.0, 0.9, 1.5, 119999)
    queue.task_done()
    await asyncio.wait_for(queue.join(), 0.5)
    tick, trade = AsyncMock(), AsyncMock()
    tw = TickerWorker("spot", "BTCUSDT", tick, 20, 10)
    tr = TradeWorker("spot", "BTCUSDT", trade, 20, 10)
    await tw._on_msg({"topic": tw.topic, "data": [{"lastPrice": "inf"}, {"lastPrice": "90", "bid1Price": "nan"}]})
    await tr._on_msg({"topic": tr.topic, "data": [{"p": "nan"}, {"p": "0"}, {"p": "101"}]})
    tick.assert_awaited_once_with("BTCUSDT", 90.0, None, None)
    trade.assert_awaited_once_with("BTCUSDT", 101.0)


async def test_private_socket_auth_matches_sdk_and_filters_category():
    from pybit._http_manager import generate_signature

    received = asyncio.Queue()
    next_category = asyncio.Event()
    auth_ok = asyncio.Event()
    rows = [{"category": "spot", "execId": "1"}, {"category": "linear", "execId": "2"}]

    async def bybit(ws):
        auth = json.loads(await ws.recv())
        key, expires, signature = auth["args"]
        if (
            auth["op"] == "auth"
            and key == "dummy-key"
            and signature == generate_signature(False, "dummy-secret", f"GET/realtime{expires}")
        ):
            auth_ok.set()
        await ws.send(json.dumps({"op": "auth", "success": auth_ok.is_set()}))
        sub = json.loads(await ws.recv())
        assert sub == {"op": "subscribe", "args": ["execution"]}
        await ws.send(json.dumps({"op": "subscribe", "success": True}))
        await ws.send(json.dumps({"topic": "order", "data": rows}))
        await ws.send(json.dumps({"topic": "execution", "data": rows}))
        await next_category.wait()
        await ws.send(json.dumps({"topic": "execution.spot", "data": rows[0]}))
        await ws.wait_closed()

    worker = PrivateExecWorker("dummy-key", "dummy-secret", testnet=True, category="linear", on_message=received.put)
    assert worker.url == "wss://stream-testnet.bybit.com/v5/private"
    async with serve(bybit, "127.0.0.1", 0) as server:
        worker.url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        task = asyncio.create_task(worker.run())
        try:
            assert await worker.wait_connected(2)
            assert auth_ok.is_set()
            msg = await asyncio.wait_for(received.get(), 1)
            assert msg["topic"] == "execution" and msg["data"] == rows[1:]
            assert worker.get_status()["healthy"] and "dummy" not in repr(worker.get_status())
            await worker.set_category("spot")
            next_category.set()
            assert (await asyncio.wait_for(received.get(), 1))["data"] == rows[:1]
        finally:
            next_category.set()
            await worker.stop()
            await asyncio.wait_for(task, 2)
    assert not worker.get_status()["connected"]


async def test_private_auth_rejection_never_subscribes(caplog):
    import logging

    caplog.set_level(logging.DEBUG, logger="websockets.client")
    worker = PrivateExecWorker("fake-key", "private-secret", testnet=True)

    async def bybit(ws):
        await ws.recv()
        await ws.send(json.dumps({"op": "auth", "success": False, "ret_msg": "fake-key"}))
        await ws.wait_closed()

    async with serve(bybit, "127.0.0.1", 0) as server:
        worker.url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        task = asyncio.create_task(worker.run())
        try:
            await eventually(lambda: worker.reconnects == 1)
            assert not worker.is_connected() and not worker.get_status()["healthy"]
            assert "fake-key" not in caplog.text and "private-secret" not in caplog.text
        finally:
            await worker.stop()
            await asyncio.wait_for(task, 2)


@pytest.mark.parametrize("market", ["spot", "linear", "inverse"])
def test_scoped_network(market):
    first, second = App(Config(bybit_testnet=True)), App(Config())
    assert first._mux_for(market) is first._mux_for(market)
    assert first._mux_for(market) is not second._mux_for(market)
    assert "testnet" in first._mux_for(market).url and "testnet" not in second._mux_for(market).url
