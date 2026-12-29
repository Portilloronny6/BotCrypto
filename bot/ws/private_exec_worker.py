"""Ejecuciones privadas V5 sobre el mismo transporte asíncrono que los datos públicos."""

import asyncio
import hmac
import json
import logging
import time
from collections.abc import Awaitable, Callable

from websockets.asyncio.client import ClientConnection

from bot.ws.base import WSWorker


class PrivateExecWorker(WSWorker):
    def __init__(
        self,
        api_key: str,
        api_secret: str,
        *,
        testnet: bool = False,
        on_message: Callable[[dict], Awaitable[None]] | None = None,
        category: str | None = None,
        ping_every: int = 20,
        ping_timeout: int = 10,
        heartbeat: int = 20,
    ):
        host = "stream-testnet.bybit.com" if testnet else "stream.bybit.com"
        super().__init__(
            f"wss://{host}/v5/private",
            {"op": "subscribe", "args": ["execution"]},
            ping_every,
            ping_timeout,
            heartbeat=heartbeat,
        )
        # El depurador de websockets imprime tramas completas, incluida la autenticación.
        self._wire_logger = logging.Logger("bot.ws.private.frames", level=logging.WARNING)
        self._api_key = api_key
        self._api_secret = api_secret
        self._callback = on_message
        self.category = category

    async def set_category(self, category: str | None) -> str:
        # El tópico global abarca todas las categorías. Solo cambia el filtro local.
        self.category = category
        return "execution"

    async def _expect_ack(self, ws: ClientConnection, operation: str) -> None:
        async with asyncio.timeout(self.ping_timeout):
            while True:
                message = json.loads(await ws.recv())
                if message.get("op") == operation:
                    if message.get("success") is not True:
                        raise PermissionError(f"Bybit rechazó {operation}")
                    return
                if operation == "subscribe":
                    await self.on_message(message)

    async def on_connect(self, ws: ClientConnection) -> None:
        # Bybit V5 exige una firma nueva en cada reconexión. No se guarda en el estado.
        expires = time.time_ns() // 1_000_000 + 10_000
        payload = f"GET/realtime{expires}".encode()
        signature = hmac.digest(self._api_secret.encode(), payload, "sha256").hex()
        await ws.send(json.dumps({"op": "auth", "args": [self._api_key, expires, signature]}))
        await self._expect_ack(ws, "auth")
        await super().on_connect(ws)
        await self._expect_ack(ws, "subscribe")

    async def on_message(self, message: dict) -> None:
        if str(message.get("topic", "")).split(".", 1)[0] != "execution":
            return
        rows = message.get("data") or []
        if isinstance(rows, dict):
            rows = [rows]
        if not isinstance(rows, list):
            return
        rows = [
            row for row in rows if isinstance(row, dict) and (not self.category or row.get("category") == self.category)
        ]
        if rows and self._callback is not None:
            await self._callback({**message, "data": rows})

    def get_status(self) -> dict:
        return {**super().get_status(), "topic": "execution", "category": self.category}
