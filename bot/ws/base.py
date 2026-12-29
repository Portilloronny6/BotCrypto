"""Conexión WebSocket asíncrona con reconexión y latidos de Bybit V5."""

import asyncio
import json
import logging
import time
from typing import Any

from websockets.asyncio.client import ClientConnection, connect

from bot.rest.bybit_rest import tls_context

log = logging.getLogger(__name__)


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

    async def _heartbeat(self, ws: ClientConnection) -> None:
        while True:
            await asyncio.sleep(self.heartbeat)
            self.last_ping_sent_at = time.monotonic()
            await ws.send('{"op":"ping"}')

    async def on_connect(self, ws: ClientConnection) -> None:
        if self.sub_payload:
            await ws.send(json.dumps(self.sub_payload))

    async def on_message(self, message: dict) -> None:
        """Punto de extensión para procesar mensajes de datos ya decodificados."""

    async def _listen(self, ws: ClientConnection) -> None:
        self.last_message_at = self.last_ping_sent_at = self.last_pong_at = None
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
                    await self.on_message(msg)
        finally:
            pulse.cancel()
            await asyncio.gather(pulse, return_exceptions=True)

    async def run(self) -> None:
        backoff = 1
        while not self._stop.is_set():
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
                backoff = 1
                self.last_message_at = None
            try:
                async with asyncio.timeout(backoff):
                    await self._stop.wait()
            except TimeoutError:
                backoff = min(backoff * 2, 30)

    async def stop(self) -> None:
        self._stop.set()
        if self._ws is not None:
            await self._ws.close()
