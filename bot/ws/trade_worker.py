import asyncio, logging
from typing import Any, Dict

from .bybit import build_trade_topic
from .pybit_mux import get_mux

log = logging.getLogger("ws.trade")


class TradeWorker:
    """Escucha trades públicos y notifica precios al callback provisto."""

    def __init__(self, market: str, symbol: str, trade_callback, ping_every: int, ping_timeout: int):
        """Configura el worker con stream objetivo y callback consumidor."""
        self.market = market
        self.symbol = symbol.upper()
        self.trade_callback = trade_callback
        self.ping_every = int(ping_every or 20)
        self.ping_timeout = int(ping_timeout or 10)
        self.topic = build_trade_topic(symbol)
        self._stop = asyncio.Event()
        self._subscribed = False
        self._mux = None

    async def run(self):
        """Suscribe el stream de trades y espera hasta recibir stop."""
        self._mux = await get_mux(self.market)
        if not self._subscribed:
            await self._mux.subscribe(self.topic, self._on_msg)
            self._subscribed = True
            try:
                log.info("[trade] %s subscribed via pybit", self.symbol)
            except Exception:
                pass
        await self._stop.wait()

    async def stop(self):
        """Desuscribe el tópico y finaliza la espera del loop principal."""
        if self._subscribed:
            if self._mux is None:
                self._mux = await get_mux(self.market)
            await self._mux.unsubscribe(self.topic, self._on_msg)
            self._subscribed = False
            try:
                log.info("[trade] %s unsubscribed via pybit", self.symbol)
            except Exception:
                pass
        self._stop.set()

    async def _on_msg(self, msg: Dict[str, Any]):
        """Filtra trades válidos y ejecuta el callback de precio."""
        if not isinstance(msg, dict) or msg.get("topic") != self.topic:
            return
        data = msg.get("data") or []
        items = data if isinstance(data, list) else [data]
        for t in items:
            if not isinstance(t, dict):
                continue
            p = t.get("p")
            try:
                price = float(p) if p is not None else None
            except Exception:
                price = None
            if price is None:
                continue
            await self.trade_callback(self.symbol, price)

    def get_status(self) -> Dict[str, Any]:
        """Retorna el estado de salud del tópico según el mux compartido."""
        stale = max(self.ping_every * 2, 20)
        mux = getattr(self, "_mux", None)
        if mux is not None:
            st = mux.get_topic_status(self.topic, stale_limit=stale)
            st["ping_every"] = self.ping_every
            st["ping_timeout"] = self.ping_timeout
            return st
        return {"connected": False, "healthy": None, "topic": self.topic, "ping_every": self.ping_every, "ping_timeout": self.ping_timeout}
