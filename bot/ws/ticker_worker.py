import asyncio
import logging
from typing import Any, Dict

from .bybit import build_ticker_topic
from .pybit_mux import get_mux

log = logging.getLogger("ws.ticker")


class TickerWorker:
    """Mantiene el stream de ticker para nutrir precios en vivo."""

    def __init__(self, market: str, symbol: str, position_callback, ping_every: int, ping_timeout: int):
        """Inicializa el worker con callbacks y parámetros de conexión."""
        self.market = market
        self.symbol = symbol.upper()
        self.position_callback = position_callback
        self.ping_every = int(ping_every or 20)
        self.ping_timeout = int(ping_timeout or 10)
        self.topic = build_ticker_topic(self.symbol)
        self._stop = asyncio.Event()
        self._subscribed = False
        self._ticks_since_connect = 0
        self._mux = None

    async def run(self):
        """Suscribe el tópico y queda en espera hasta que se solicite detener."""
        self._mux = await get_mux(self.market)
        if not self._subscribed:
            await self._mux.subscribe(self.topic, self._on_msg)
            self._subscribed = True
            self._ticks_since_connect = 0
            try:
                log.info("[ticker] %s subscribed via pybit", self.symbol)
            except Exception:
                pass
        # Mantener viva la tarea hasta stop()
        await self._stop.wait()

    async def stop(self):
        """Anula la suscripción al ticker y marca el evento de parada."""
        if self._subscribed:
            if self._mux is None:
                self._mux = await get_mux(self.market)
            await self._mux.unsubscribe(self.topic, self._on_msg)
            self._subscribed = False
            try:
                log.info("[ticker] %s unsubscribed via pybit", self.symbol)
            except Exception:
                pass
        self._stop.set()

    async def _on_msg(self, msg: Dict[str, Any]):
        """Transforma ticks entrantes y delega en el callback de posiciones."""
        # Mensaje dict desde pybit
        if not isinstance(msg, dict):
            return
        if msg.get("topic") != self.topic:
            return
        data = msg.get("data")
        if data is None:
            return
        items = data if isinstance(data, list) else [data]

        def _f(x):
            """Convierte valores numéricos potencialmente nulos a float."""
            try:
                return float(x) if x is not None else None
            except Exception:
                return None

        for item in items:
            if not isinstance(item, dict):
                continue
            last = _f(item.get("lastPrice") or item.get("lp") or item.get("price"))
            bid = _f(item.get("bid1Price") or item.get("bestBidPrice"))
            ask = _f(item.get("ask1Price") or item.get("bestAskPrice"))
            if last is None:
                continue
            if self._ticks_since_connect == 0:
                try:
                    log.info("[ticker] %s first tick after subscribe: last=%s bid=%s ask=%s", self.symbol, last, bid, ask)
                except Exception:
                    pass
            self._ticks_since_connect += 1
            await self.position_callback(self.symbol, last, bid, ask)

    def get_status(self) -> Dict[str, Any]:
        """Expone el estado del stream de ticker según el mux compartido."""
        # Delegar al mux por tópico sin bloquear el loop actual
        stale = max(self.ping_every * 2, 20)
        mux = getattr(self, "_mux", None)
        if mux is not None:
            st = mux.get_topic_status(self.topic, stale_limit=stale)
            st["ping_every"] = self.ping_every
            st["ping_timeout"] = self.ping_timeout
            return st
        # Si aún no hay mux (no se ha llamado run()), devolver estado mínimo
        return {"connected": False, "healthy": None, "topic": self.topic, "ping_every": self.ping_every, "ping_timeout": self.ping_timeout}
