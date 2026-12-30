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
QUEUE_LIMIT = 256
ACK_TIMEOUT = 10.0
RETRY_DELAYS = (2.0, 5.0, 15.0, 60.0)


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
        # Solicitudes sin acuse, con la hora de envío, y tópicos rechazados con su siguiente intento.
        self._pending: dict[str, tuple[str, float]] = {}
        self._retries: dict[str, tuple[float, int]] = {}
        self._dropped: dict[str, int] = {}
        self._confirmed: set[str] = set()
        self._ids = count()
        self._last: dict[str, float] = {}
        self._messages: dict[str, int] = {}
        self._tickers: dict[str, dict] = {}

    async def _send(self, ws: ClientConnection, topic: str, op: str) -> None:
        req_id = str(next(self._ids))
        if op == "subscribe":
            self._pending[req_id] = (topic, time.monotonic())
        await ws.send(json.dumps({"op": op, "args": [topic], "req_id": req_id}))

    async def on_connect(self, ws: ClientConnection) -> None:
        async with self._lock:
            self._pending.clear()
            self._retries.clear()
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
            self._queues[topic] = asyncio.Queue()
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
            self._retries.pop(topic, None)
            self._dropped.pop(topic, None)
            queue = self._queues.pop(topic)
            while not queue.empty():
                queue.get_nowait()
                queue.task_done()
            self._forget_requests(topic)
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

    def has_failed_task(self) -> bool:
        return bool(self._callbacks) and (
            self._runner is None or self._runner.done() or any(task.done() for task in self._consumers.values())
        )

    def _forget_requests(self, topic: str) -> None:
        self._pending = {k: v for k, v in self._pending.items() if v[0] != topic}

    def expects_data(self) -> bool:
        return any(topic.startswith("tickers.") and topic in self._confirmed for topic in self._callbacks)

    async def maintain(self, ws: ClientConnection, now: float) -> None:
        """Repite las suscripciones rechazadas o sin acuse. Sin esto un canal quedaba mudo hasta reconectar."""
        late = {topic for topic, sent in self._pending.values() if now - sent >= ACK_TIMEOUT}
        due = {topic for topic, (at, _) in self._retries.items() if now >= at}
        for topic in sorted(late | due):
            self._forget_requests(topic)
            if topic in self._callbacks and topic not in self._confirmed:
                if topic in self._retries:
                    self._retries[topic] = (float("inf"), self._retries[topic][1])
                await self._send(ws, topic, "subscribe")

    async def refresh(self, topics: set[str]) -> None:
        """Vuelve a pedir solo los canales mudos sin cortar los demás."""
        async with self._lock:
            ws = self._ws
            if not self.is_connected() or ws is None:
                return  # El bucle general de reconexión ya lo está tratando.
            for topic in sorted(topics.intersection(self._callbacks)):
                self._confirmed.discard(topic)
                self._tickers.pop(topic, None)
                self._forget_requests(topic)
                try:
                    await self._send(ws, topic, "unsubscribe")
                    await self._send(ws, topic, "subscribe")
                except ConnectionClosed:
                    return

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

    def _acknowledge(self, message: dict) -> None:
        topic, _ = self._pending.pop(str(message.get("req_id")), (None, 0.0))
        if topic not in self._callbacks:
            return
        reason = str(message.get("ret_msg") or "")
        if message.get("success") is not False or "already subscribed" in reason.lower():
            if not self.expects_data():
                # El silencio anterior al primer ticker era normal y no cuenta.
                self.last_data_at = time.monotonic()
            self._confirmed.add(topic)
            self._retries.pop(topic, None)
            return
        tries = self._retries.get(topic, (0.0, 0))[1]
        delay = RETRY_DELAYS[min(tries, len(RETRY_DELAYS) - 1)]
        self._retries[topic] = (time.monotonic() + delay, tries + 1)
        # Un símbolo inexistente se repetiría cada minuto. Basta con avisar una vez.
        log.log(logging.DEBUG if tries else logging.WARNING, "Bybit rechazó %s: %s", topic, reason)

    def _enqueue(self, topic: str, message: dict) -> None:
        """El lector común nunca espera. Un tópico lento solo se retrasa a sí mismo."""
        queue = self._queues[topic]
        if topic.startswith("tickers."):
            # Cada mensaje ya contiene el estado completo. Un precio antiguo no debe decidir una salida.
            while queue.qsize() >= 2:
                queue.get_nowait()
                queue.task_done()
        elif queue.qsize() >= QUEUE_LIMIT and not self._closes_bar(topic, message):
            if topic.startswith("kline."):
                return  # La vela en curso se repite. Solo es imprescindible su cierre.
            queue.get_nowait()
            queue.task_done()
            self._dropped[topic] = self._dropped.get(topic, 0) + 1
            if self._dropped[topic] == 1:
                log.warning("%s acumula retraso. Se descartan los mensajes más antiguos.", topic)
        queue.put_nowait(message)

    @staticmethod
    def _closes_bar(topic: str, message: dict) -> bool:
        rows = message.get("data")
        return (
            topic.startswith("kline.")
            and isinstance(rows, list)
            and any(isinstance(row, dict) and row.get("confirm") is True for row in rows)
        )

    async def on_message(self, message: dict) -> None:
        if message.get("op") == "subscribe":
            self._acknowledge(message)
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
        self._enqueue(topic, message)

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

    def ticker(self, topic: str) -> dict | None:
        """Último estado recibido, aunque quien procesa el tópico vaya retrasado."""
        return self._tickers.get(topic)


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
