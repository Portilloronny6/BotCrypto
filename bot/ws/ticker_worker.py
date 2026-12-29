import logging
import math
from typing import Any

from bot.ws.bybit import build_ticker_topic
from bot.ws.public import PublicMux, TopicWorker

log = logging.getLogger(__name__)


class TickerWorker(TopicWorker):
    def __init__(
        self,
        market: str,
        symbol: str,
        position_callback,
        ping_every: int,
        ping_timeout: int,
        *,
        mux: PublicMux | None = None,
    ):
        super().__init__(market, symbol, build_ticker_topic(symbol), ping_every, ping_timeout, mux)
        self.position_callback = position_callback
        self._ticks_since_connect = 0

    async def _on_msg(self, msg: dict[str, Any]):
        """Transforma ticks entrantes y delega en el callback de posiciones."""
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
                value = float(x)
                return value if math.isfinite(value) and value > 0 else None
            except (TypeError, ValueError):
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
                    log.info(
                        "[ticker] %s first tick after subscribe: last=%s bid=%s ask=%s", self.symbol, last, bid, ask
                    )
                except Exception:
                    pass
            self._ticks_since_connect += 1
            await self.position_callback(self.symbol, last, bid, ask)
