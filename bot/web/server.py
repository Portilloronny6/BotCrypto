"""Panel aiohttp en el proceso del bot. Un productor para todas las pantallas y ninguna orden entrante."""

import asyncio
import json
import logging
import time
from pathlib import Path
from typing import TYPE_CHECKING

from aiohttp import WSMsgType, web

from bot.config import INTERVAL_MAP
from bot.web.access import Access
from bot.web.journal import Journal
from bot.web.market import MarketFeed, Selection
from bot.web.snapshot import snapshot

if TYPE_CHECKING:
    from bot.app import App

log = logging.getLogger(__name__)
STATIC = Path(__file__).with_name("static")
# Con el mercado quieto también sale una trama. La página da por muda la conexión a los 6 s.
IDLE_SECONDS = 2
TELEGRAM_JS = '<script src="https://telegram.org/js/telegram-web-app.js?65"></script>'


def _initial(state: dict) -> Selection:
    symbols = state["bot"]["symbols"]
    for p in state["positions"]:
        if p["symbol"] in symbols and p["tf"] in INTERVAL_MAP:
            return p["symbol"], p["tf"]
    for sym, plan in state["plans"].items():
        if plan["roots"]:
            return sym, next(iter(plan["roots"]))
    for sym, plan in state["plans"].items():
        if plan["frames"]:
            return sym, next(iter(plan["frames"]))
    return symbols[0], "15m"


class Viewer:
    """Una pantalla lenta descarta instantáneas intermedias sin frenar al bot o a otra pantalla."""

    def __init__(self, socket: web.WebSocketResponse):
        self.socket = socket
        self.key: Selection | None = None
        self.compact = False
        self.ready = asyncio.Event()
        self._previous: dict = {}
        self._chart: tuple | None = None
        self._status: str | None = None
        self._bars: list | None = None
        self._current: dict | None = None
        self._last_send = 0.0
        self._journal = -1
        self._loaded = False
        self._last_id: str | None = None

    def select(self, key: Selection) -> None:
        # Incluso A → B → A entre dos actualizaciones necesita reenviar el histórico.
        self.key = key
        self._chart = None

    def _series(self, tag: tuple, bars: list[dict]) -> dict:
        # La primera carga, el cambio de par y la reconexión siempre son completos.
        # Por tiempo de apertura también se pueden corregir cierres antiguos al
        # recuperar un hueco, sin enviar las otras 499 velas a cada dispositivo.
        if self.compact and tag == self._chart and self._bars and bars:
            previous = {b["time"]: b for b in self._bars}
            changed = [b for b in bars if previous.pop(b["time"], None) != b]
            if len(changed) + len(previous) < len(bars) / 2:
                return {"patchBars": {"remove": list(previous), "set": changed}}
        return {"bars": bars}

    def frame(self, state: dict, feed: MarketFeed, journal: Journal) -> dict:
        result = {k: v for k, v in state.items() if v != self._previous.get(k)}
        if "quotes" in result and "bot" not in result:
            prices = self._previous.get("quotes", {})
            result["quotes"] = {sym: quote for sym, quote in result["quotes"].items() if quote != prices.get(sym)}
        self._previous = state
        if journal.revision != self._journal:
            if self._journal < 0 or self._loaded != journal.loaded:
                result["resetMessages"] = True
                self._last_id = None
                self._loaded = journal.loaded
            messages = []
            for item in journal.messages:
                if item["id"] == self._last_id:
                    break
                messages.append(item)
            result["messages"] = messages
            self._last_id = journal.messages[0]["id"] if journal.messages else None
            self._journal = journal.revision

        chart = feed.charts.get(self.key) if self.key else None
        if chart:
            tag = (feed.category, *chart.key)
            status = chart.status()
            refresh = tag != self._chart or self._bars is not chart.bars
            if refresh:
                result.update(self._series(tag, chart.bars))
                self._chart, self._bars = tag, chart.bars
            if refresh or self._current != chart.current:
                result["current"] = self._current = chart.current
            if "current" in result or status != self._status:
                result["chart"] = {"market": feed.category, "symbol": chart.symbol, "tf": chart.tf, "status": status}
                self._status = status

        if result or time.monotonic() - self._last_send >= IDLE_SECONDS:
            self._last_send = time.monotonic()
            result["at"] = time.time_ns() // 1_000_000
        return result


class Dashboard:
    def __init__(self, app: "App"):
        self.app = app
        self.access = Access(app.cfg)
        self.journal = Journal(app.cfg)
        self._clients: set[Viewer] = set()
        self._sockets: set[web.WebSocketResponse] = set()
        self._active = asyncio.Event()
        self._state: dict = {}
        self._feed: MarketFeed | None = None
        self._task: asyncio.Task | None = None
        self._runner: web.AppRunner | None = None

    def application(self) -> web.Application:
        server = web.Application(client_max_size=16_384)
        server.router.add_get("/", self._index)
        server.router.add_post("/api/session", self.access.session)
        server.router.add_delete("/api/session", self.access.session)
        if self.app.cfg.telegram_webapp_url:
            server.router.add_post("/api/pair", self.access.pair)
        server.router.add_get("/api/live", self._live)
        server.router.add_static("/assets", STATIC)
        server.on_response_prepare.append(self._headers)
        return server

    async def _headers(self, request: web.Request, response: web.StreamResponse) -> None:
        # Python 3.12 y 3.13 pueden servir estas fuentes como application/octet-stream.
        if request.path.endswith(".woff2") and response.status in (200, 206):
            response.content_type = "font/woff2"
        mini = self.app.cfg.telegram_webapp_url
        scripts = "'self' https://telegram.org/js/" if mini else "'self'"
        ancestors = "https://web.telegram.org https://*.web.telegram.org" if mini else "'none'"
        connect = "'self'"
        if mini:
            connect += " wss://" + mini.removeprefix("https://")
        elif self.access.local:
            connect += f" ws://127.0.0.1:{self.app.cfg.web_port} ws://localhost:{self.app.cfg.web_port}"
        response.headers.update(
            {
                "Cache-Control": (
                    "public, max-age=86400"
                    if request.path.startswith("/assets/vendor/")
                    else "no-cache"
                    if request.path.startswith("/assets/")
                    else "no-store"
                ),
                "X-Content-Type-Options": "nosniff",
                "Referrer-Policy": "no-referrer",
                "Cross-Origin-Resource-Policy": "same-origin",
                "Permissions-Policy": "camera=(), microphone=(), geolocation=()",
                "Content-Security-Policy": (
                    f"default-src 'self'; connect-src {connect}; script-src {scripts}; style-src 'self' 'unsafe-inline'; "
                    f"img-src 'self' data:; frame-ancestors {ancestors}; object-src 'none'; base-uri 'none'; form-action 'none'"
                ),
            }
        )

    async def _index(self, request: web.Request) -> web.Response:
        html = await asyncio.to_thread((STATIC / "index.html").read_text, encoding="utf-8")
        script = TELEGRAM_JS if self.app.cfg.telegram_webapp_url else ""
        return web.Response(text=html.replace("<!-- telegram -->", script), content_type="text/html")

    async def start(self) -> None:
        cfg = self.app.cfg
        self._runner = web.AppRunner(self.application(), access_log=None, shutdown_timeout=2)
        await self._runner.setup()
        try:
            await web.TCPSite(self._runner, cfg.web_host, cfg.web_port).start()
        except OSError:
            raise ValueError(
                f"No se pudo abrir el monitor en {cfg.web_host}:{cfg.web_port}. Revisa WEB_PORT."
            ) from None
        self.journal.start()
        self._task = asyncio.create_task(self._pump(), name="web:monitor")
        if self.access.local:
            log.info("Monitor de solo lectura en http://%s:%d", cfg.web_host, cfg.web_port)
        else:
            log.info("Monitor privado en el puerto %d, acceso por HTTPS", cfg.web_port)

    async def _pump(self) -> None:
        while True:
            try:
                if self._feed and (not self._clients or self._feed.category != self.app.cfg.market):
                    await self._feed.close()
                    self._feed = None
                if not self._clients:
                    self._active.clear()
                    await self._active.wait()
                    continue
                if self.app._closed:
                    return
                if self._feed is None:
                    self._feed = MarketFeed(self.app)
                state = snapshot(self.app, self.journal)
                visible = set()
                for client in self._clients:
                    if not client.key or client.key[0] not in self.app._active_symbols:
                        client.select(_initial(state))
                    assert client.key
                    visible.add(client.key)
                await self._feed.sync(visible)
                if self.app.cfg.market != self._feed.category:
                    continue
                self._state = {**state, "quotes": self._feed.quotes()}
                for client in self._clients:
                    client.ready.set()
                await asyncio.sleep(0.5)
            except Exception:
                log.exception("No se pudo actualizar el monitor. Se volverá a intentar.")
                await asyncio.sleep(2)

    async def _send(self, viewer: Viewer, token: str) -> None:
        try:
            while not viewer.socket.closed:
                await viewer.ready.wait()
                viewer.ready.clear()
                if not self.access.valid(token):
                    await viewer.socket.close(code=4003)
                    break
                if self._feed:
                    frame = viewer.frame(self._state, self._feed, self.journal)
                    if frame:
                        async with asyncio.timeout(5):
                            await viewer.socket.send_str(json.dumps(frame, separators=(",", ":"), allow_nan=False))
        except (ConnectionError, TimeoutError):
            pass
        except Exception:
            log.exception("Error al enviar datos al monitor")
        finally:
            await viewer.socket.close()

    async def _live(self, request: web.Request) -> web.WebSocketResponse:
        self.access.check_origin(request)
        if self.app._closed or len(self._sockets) >= 12:
            raise web.HTTPServiceUnavailable()
        socket = web.WebSocketResponse(heartbeat=15, timeout=2, max_msg_size=1024)
        await socket.prepare(request)
        self._sockets.add(socket)
        viewer = Viewer(socket)
        sender = None
        try:
            # La credencial efímera viaja en el primer mensaje. No queda en una URL,
            # cookies de terceros ni en el historial del navegador de Telegram.
            msg = await socket.receive(timeout=5)
            auth = msg.json() if msg.type == WSMsgType.TEXT else None
            if not isinstance(auth, dict):
                await socket.close(code=4003)
                return socket
            token = auth.get("token")
            if not isinstance(token, str) or not self.access.valid(token):
                await socket.close(code=4003)
                return socket
            viewer.compact = auth.get("compact") is True
            self._clients.add(viewer)
            self._active.set()
            sender = asyncio.create_task(self._send(viewer, token), name="web:pantalla")
            async for message in socket:
                if message.type != WSMsgType.TEXT:
                    break
                data = message.json()
                if data == {"ping": 1}:
                    continue  # Solo mantiene activo el camino de subida. No cambia la vista.
                if not isinstance(data, dict) or set(data) != {"symbol", "tf"}:
                    raise ValueError
                symbol, tf = data["symbol"], data["tf"]
                if not isinstance(tf, str) or tf not in INTERVAL_MAP or symbol not in self.app._active_symbols:
                    raise ValueError
                viewer.select((symbol, tf))
        except (ValueError, TypeError, RecursionError, TimeoutError):
            await socket.close(code=1008)
        except ConnectionError:
            pass
        finally:
            self._clients.discard(viewer)
            self._sockets.discard(socket)
            if sender:
                sender.cancel()
                await asyncio.gather(sender, return_exceptions=True)
            await socket.close()
        return socket

    async def close(self) -> None:
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        if self._sockets:
            await asyncio.gather(*(s.close(code=1001) for s in list(self._sockets)), return_exceptions=True)
        if self._feed:
            await self._feed.close()
        if self._runner:
            await self._runner.cleanup()
        await self.journal.close()
