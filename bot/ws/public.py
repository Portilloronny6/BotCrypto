"""Suscripciones públicas compartidas por mercado y red dentro de una App."""

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable
from itertools import count

from websockets.asyncio.client import ClientConnection
from websockets.exceptions import ConnectionClosed

from bot.ws.base import WSWorker
from bot.ws.bybit import BYBIT_WS_BASE

log = logging.getLogger(__name__)
Callback = Callable[[dict], Awaitable[None]]


class PublicMux(WSWorker):
    """Una conexión por mercado. Cada tópico conserva el orden de los mensajes."""

    def __init__(
        self,
        category: str,
        *,
        testnet: bool = False,
        ping_every: int = 20,
        ping_timeout: int = 10,
        heartbeat: int = 20,
    ):
        url = BYBIT_WS_BASE[category]
        if testnet:
            url = url.replace("stream.bybit.com", "stream-testnet.bybit.com")
        super().__init__(url, {}, ping_every, ping_timeout, heartbeat=heartbeat)
        self.category = category
        self._runner: asyncio.Task | None = None
        self._lock = asyncio.Lock()
        self._callbacks: dict[str, list[Callback]] = {}
        self._queues: dict[str, asyncio.Queue] = {}
        self._consumers: dict[str, asyncio.Task] = {}
        self._pending: dict[str, str] = {}
        self._confirmed: set[str] = set()
        self._ids = count()
        self._last: dict[str, float] = {}
        self._messages: dict[str, int] = {}
        self._tickers: dict[str, dict] = {}

    async def _send(self, ws: ClientConnection, topic: str, op: str) -> None:
        req_id = str(next(self._ids))
        if op == "subscribe":
            self._pending[req_id] = topic
        await ws.send(json.dumps({"op": op, "args": [topic], "req_id": req_id}))

    async def on_connect(self, ws: ClientConnection) -> None:
        async with self._lock:
            self._pending.clear()
            self._confirmed.clear()
            self._last.clear()
            self._tickers.clear()
            for topic in self._callbacks:
                await self._send(ws, topic, "subscribe")

    async def subscribe(self, topic: str, callback: Callback) -> None:
        async with self._lock:
            if topic in self._callbacks:
                if callback not in self._callbacks[topic]:
                    self._callbacks[topic].append(callback)
                return
            self._callbacks[topic] = [callback]
            self._queues[topic] = asyncio.Queue(maxsize=256)
            self._consumers[topic] = asyncio.create_task(self._consume(topic), name=f"bybit:{topic}")
            if self._runner is None or self._runner.done():
                self._stop.clear()
                self._runner = asyncio.create_task(self.run(), name=f"bybit:{self.category}")
            elif self.is_connected() and self._ws is not None:
                try:
                    await self._send(self._ws, topic, "subscribe")
                except ConnectionClosed:
                    pass  # on_connect vuelve a solicitar los tópicos al reconectar.

    async def unsubscribe(self, topic: str, callback: Callback | None = None) -> None:
        async with self._lock:
            callbacks = self._callbacks.get(topic)
            if not callbacks or (callback is not None and callback not in callbacks):
                return
            if callback is not None:
                callbacks.remove(callback)
                if callbacks:
                    return
            del self._callbacks[topic]
            self._confirmed.discard(topic)
            self._last.pop(topic, None)
            self._messages.pop(topic, None)
            self._tickers.pop(topic, None)
            # Desbloquear también al lector común si esperaba espacio en la cola.
            queue = self._queues.pop(topic)
            while not queue.empty():
                queue.get_nowait()
                queue.task_done()
            for request, name in list(self._pending.items()):
                if name == topic:
                    del self._pending[request]
            task = self._consumers.pop(topic)
            if task is not asyncio.current_task():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            if not self._callbacks and self._runner is not None:
                # Salir del contexto connect cancelándolo provoca un cierre 1011.
                # Si ya se conectó, cerrar antes de esperar al lector.
                if self.is_connected():
                    await super().stop()
                else:
                    self._stop.set()
                    self._runner.cancel()
                await asyncio.gather(self._runner, return_exceptions=True)
                self._runner = None
            elif self.is_connected() and self._ws is not None:
                try:
                    await self._send(self._ws, topic, "unsubscribe")
                except ConnectionClosed:
                    pass

    async def stop(self) -> None:
        for topic in list(self._callbacks):
            await self.unsubscribe(topic)

    async def _consume(self, topic: str) -> None:
        queue = self._queues[topic]
        while self._queues.get(topic) is queue:
            message = await queue.get()
            try:
                for cb in tuple(self._callbacks.get(topic, ())):
                    try:
                        await cb(message)
                    except Exception:
                        log.exception("Error procesando %s", topic)
            finally:
                queue.task_done()

    async def on_message(self, message: dict) -> None:
        if message.get("op") == "subscribe":
            topic = self._pending.pop(str(message.get("req_id")), None)
            if message.get("success") is False:
                log.warning("Bybit rechazó %s: %s", topic, message.get("ret_msg"))
            elif topic in self._callbacks:
                self._confirmed.add(topic)
            return
        topic = message.get("topic")
        if not isinstance(topic, str) or topic not in self._queues:
            return
        self._confirmed.add(topic)
        self._last[topic] = time.monotonic()
        self._messages[topic] = self._messages.get(topic, 0) + 1
        # Futuros solo envía los campos modificados tras el snapshot inicial.
        if topic.startswith("tickers.") and isinstance(message.get("data"), dict):
            if message.get("type") == "delta":
                message = {**message, "data": {**self._tickers.get(topic, {}), **message["data"]}}
            self._tickers[topic] = message["data"]
        await self._queues[topic].put(message)

    def get_topic_status(self, topic: str, stale_limit: float = 40) -> dict:
        status = self.get_status()
        connected = self.is_connected() and topic in self._confirmed and topic in self._callbacks
        last = self._last.get(topic)
        age = round(time.monotonic() - last, 3) if last is not None else None
        # No recibir liquidaciones es normal incluso durante horas.
        fresh = topic.startswith("allLiquidation.") or age is None or age <= stale_limit
        return {
            **status,
            "category": self.category,
            "topic": topic,
            "connected": connected,
            "healthy": connected and status["healthy"] and fresh,
            "last_message_ago": age,
            "messages": self._messages.get(topic, 0),
        }


class TopicWorker:
    """Ciclo común de una suscripción a velas, operaciones o precios."""

    def __init__(self, market: str, symbol: str, topic: str, ping_every: int, ping_timeout: int, mux: PublicMux | None):
        self.market = market
        self.symbol = symbol.upper()
        self.topic = topic
        self.ping_every = ping_every
        self.ping_timeout = ping_timeout
        self._mux = mux or PublicMux(market, ping_every=ping_every, ping_timeout=ping_timeout)
        self._stop = asyncio.Event()

    async def run(self) -> None:
        if self._stop.is_set():
            return
        try:
            await self._mux.subscribe(self.topic, self._on_msg)
            await self._stop.wait()
        finally:
            await self._mux.unsubscribe(self.topic, self._on_msg)

    async def stop(self) -> None:
        self._stop.set()

    async def _on_msg(self, msg: dict) -> None:
        raise NotImplementedError

    def get_status(self) -> dict:
        return self._mux.get_topic_status(self.topic, stale_limit=max(2 * self.ping_every, 20))
