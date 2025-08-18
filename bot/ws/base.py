import asyncio
import contextlib
import json
import logging
import websockets

log = logging.getLogger("ws.base")


class WSWorker:
    def __init__(self, url: str, sub_payload: dict, ping_every: int, ping_timeout: int):
        self.url = url
        self.sub_payload = sub_payload
        self.ping_every = ping_every
        self.ping_timeout = ping_timeout
        self._stop = asyncio.Event()

    async def _heartbeat(self, ws: websockets.WebSocketClientProtocol):
        while not self._stop.is_set():
            try:
                await asyncio.sleep(self.ping_every)
                await ws.send(json.dumps({"op": "ping"}))
            except Exception:
                return

    async def run(self):
        backoff = 1
        while not self._stop.is_set():
            try:
                async with websockets.connect(self.url, ping_interval=self.ping_every,
                                              ping_timeout=self.ping_timeout) as ws:
                    await ws.send(json.dumps(self.sub_payload))
                    hb = asyncio.create_task(self._heartbeat(ws))
                    try:
                        async for raw in ws:
                            await self.on_message(raw)
                    finally:
                        hb.cancel()
                        with contextlib.suppress(Exception):
                            await hb
                    backoff = 1
            except Exception as e:
                log.warning("WS error %s — reconnect in %ss", e, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)

    async def on_message(self, raw: str):  # override
        pass

    async def stop(self):
        self._stop.set()
