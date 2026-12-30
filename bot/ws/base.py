"""Conexión WebSocket asíncrona con reconexión y latidos de Bybit V5."""

import asyncio
import json
import logging
import random
import time
from typing import Any

from websockets.asyncio.client import ClientConnection, connect

from bot.rest.bybit_rest import tls_context

log = logging.getLogger(__name__)

# Segundos sin una sola trama antes de sondear, y espera máxima de la respuesta.
PROBE_AFTER = 10.0
PROBE_TIMEOUT = 5.0
# Segundos sin datos de mercado, aunque Bybit siga respondiendo a los latidos.
SILENCE_LIMIT = 30.0
# Una sesión que duró al menos esto se considera sana y se reconecta sin espera.
STABLE_SESSION = 30.0


class WSWorker:
    def __init__(
        self,
        url: str,
        sub_payload: dict,
        ping_every: int,
        ping_timeout: int,
        *,
        heartbeat: int = 20,
    ):
        self.url = url
        self.sub_payload = sub_payload
        self.ping_every = ping_every
        self.ping_timeout = ping_timeout
        self.heartbeat = heartbeat
        self._stop = asyncio.Event()
        self._connected = asyncio.Event()
        self._ws: ClientConnection | None = None
        self._wire_logger: logging.Logger | None = None
        self.reconnects = 0
        self.last_connect_at: float | None = None
        self.last_message_at: float | None = None
        self.last_data_at: float | None = None
        self.last_ping_sent_at: float | None = None
        self.last_pong_at: float | None = None

    def is_connected(self) -> bool:
        return self._connected.is_set()

    async def wait_connected(self, timeout: float | None = None) -> bool:
        try:
            async with asyncio.timeout(timeout):
                await self._connected.wait()
                return True
        except TimeoutError:
            return False

    def get_status(self) -> dict[str, Any]:
        now = time.monotonic()

        def ago(ts: float | None) -> float | None:
            return round(now - ts, 3) if ts is not None else None

        last = self.last_pong_at or self.last_message_at or self.last_connect_at
        return {
            "connected": self.is_connected(),
            "healthy": self.is_connected()
            and last is not None
            and now - last <= 2 * self.heartbeat + self.ping_timeout,
            "reconnects": self.reconnects,
            "last_connect_ago": ago(self.last_connect_at),
            "last_message_ago": ago(self.last_message_at),
            "last_ping_sent_ago": ago(self.last_ping_sent_at),
            "last_pong_ago": ago(self.last_pong_at),
            "ping_every": self.ping_every,
            "ping_timeout": self.ping_timeout,
            "url": self.url,
            "sub": self.sub_payload,
        }

    def expects_data(self) -> bool:
        """Indica si el silencio de esta conexión es anormal. Una cuenta sin operaciones no recibe datos."""
        return False

    async def maintain(self, ws: ClientConnection, now: float) -> None:
        """Punto de extensión para tareas periódicas de una conexión activa."""

    def _dead(self, now: float) -> str | None:
        """Un camino cortado no siempre cierra el socket. Hay que deducirlo de lo que deja de llegar."""
        opened = self.last_connect_at or now
        heard = self.last_message_at or opened
        sent = self.last_ping_sent_at
        if sent is not None and sent > heard and now - sent >= PROBE_TIMEOUT:
            return "sin respuesta al latido"
        if self.expects_data() and now - (self.last_data_at or opened) >= SILENCE_LIMIT:
            return "sin datos de mercado"
        return None

    async def _heartbeat(self, ws: ClientConnection) -> None:
        while True:
            await asyncio.sleep(min(1.0, self.heartbeat))
            now = time.monotonic()
            if self._dead(now):
                # Si el proceso estuvo parado, el lector puede tener tramas ya recibidas sin procesar.
                await asyncio.sleep(0.1)
            if reason := self._dead(now):
                log.warning("WebSocket %s %s. Se abre otra conexión.", self.url, reason)
                ws.transport.abort()  # Por un camino cortado no llegaría la despedida que espera close().
                return
            opened = self.last_connect_at or now
            heard = self.last_message_at or opened
            pinged = self.last_ping_sent_at or opened
            waiting = pinged > heard
            quiet = self.expects_data() and now - heard >= PROBE_AFTER
            if not waiting and (quiet or now - pinged >= self.heartbeat):
                self.last_ping_sent_at = now
                await ws.send('{"op":"ping"}')
            await self.maintain(ws, now)

    async def reconnect(self) -> None:
        """Cierra el socket actual. El bucle de `run` abre otro y vuelve a suscribir todo."""
        if self._ws is not None:
            await self._ws.close()

    async def on_connect(self, ws: ClientConnection) -> None:
        if self.sub_payload:
            await ws.send(json.dumps(self.sub_payload))

    async def on_message(self, message: dict) -> None:
        """Punto de extensión para procesar mensajes de datos ya decodificados."""

    async def _listen(self, ws: ClientConnection) -> None:
        self.last_message_at = self.last_data_at = self.last_ping_sent_at = self.last_pong_at = None
        self.last_connect_at = time.monotonic()
        self._ws = ws
        await self.on_connect(ws)
        self._connected.set()
        pulse = asyncio.create_task(self._heartbeat(ws))
        try:
            async for raw in ws:
                self.last_message_at = time.monotonic()
                try:
                    msg = json.loads(raw)
                except (ValueError, TypeError):
                    continue
                if not isinstance(msg, dict):
                    continue
                if msg.get("op") == "pong" or msg.get("ret_msg") == "pong":
                    self.last_pong_at = self.last_message_at
                elif msg.get("op") == "ping":
                    pong = {"op": "pong"}
                    if "req_id" in msg:
                        pong["req_id"] = msg["req_id"]
                    await ws.send(json.dumps(pong))
                else:
                    if "topic" in msg:
                        self.last_data_at = self.last_message_at
                    await self.on_message(msg)
        finally:
            pulse.cancel()
            await asyncio.gather(pulse, return_exceptions=True)

    async def run(self) -> None:
        backoff = 1.0
        while not self._stop.is_set():
            self.last_connect_at = None
            try:
                async with connect(
                    self.url,
                    ssl=tls_context() if self.url.startswith("wss://") else None,
                    ping_interval=self.ping_every,
                    ping_timeout=self.ping_timeout,
                    close_timeout=3,
                    logger=self._wire_logger,
                ) as ws:
                    if self._stop.is_set():
                        return
                    await self._listen(ws)
                    if not self._stop.is_set():
                        log.warning("Bybit cerró el WebSocket %s con el código %s", self.url, ws.close_code)
            except Exception as exc:
                if not self._stop.is_set():
                    reason = type(exc).__name__ if self._wire_logger else str(exc)
                    log.warning("WebSocket %s interrumpido: %s", self.url, reason)
            finally:
                self._connected.clear()
                self._ws = None
            if self._stop.is_set():
                break
            self.reconnects += 1
            if self.last_message_at is not None:
                backoff = 1.0
                self.last_message_at = None
            # Tras una sesión larga se vuelve enseguida. El azar evita que todos los clientes coincidan.
            lived = time.monotonic() - self.last_connect_at if self.last_connect_at is not None else 0.0
            delay = random.uniform(0.05, 0.3) if lived >= STABLE_SESSION else backoff * random.uniform(0.8, 1.2)
            try:
                async with asyncio.timeout(delay):
                    await self._stop.wait()
            except TimeoutError:
                backoff = min(backoff * 2, 30.0)

    async def stop(self) -> None:
        self._stop.set()
        if self._ws is not None:
            await self._ws.close()
