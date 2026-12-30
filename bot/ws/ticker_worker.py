import logging
import math
import time
from typing import Any

from bot.ws.bybit import build_ticker_topic
from bot.ws.public import PublicMux, TopicWorker

log = logging.getLogger(__name__)


def _positive(value) -> float | None:
    """Convierte valores numéricos potencialmente nulos a float."""
    try:
        number = float(value)
        return number if math.isfinite(number) and number > 0 else None
    except (TypeError, ValueError):
        return None


def _quote(item: dict) -> tuple[float | None, float | None, float | None]:
    last = _positive(item.get("lastPrice") or item.get("lp") or item.get("price"))
    bid = _positive(item.get("bid1Price") or item.get("bestBidPrice"))
    ask = _positive(item.get("ask1Price") or item.get("bestAskPrice"))
    return last, bid, ask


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
        mark_callback=None,
    ):
        super().__init__(market, symbol, build_ticker_topic(symbol), ping_every, ping_timeout, mux)
        self.position_callback = position_callback
        self.mark_callback = mark_callback
        self._ticks_since_connect = 0

    def latest(self) -> tuple[float, float | None, float | None] | None:
        """Precio más reciente del socket, para no decidir con el que quedó retenido durante una espera."""
        data = self._mux.ticker(self.topic)
        last, bid, ask = _quote(data) if isinstance(data, dict) else (None, None, None)
        return (last, bid, ask) if last is not None else None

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

        for item in items:
            if not isinstance(item, dict):
                continue
            last, bid, ask = _quote(item)
            if self.mark_callback and self.market == "linear":
                mark = _positive(item.get("markPrice"))
                if mark is not None:
                    next_ms = int(_positive(item.get("nextFundingTime")) or 0)
                    at_ms = int(_positive(msg.get("ts")) or time.time_ns() // 1_000_000)
                    await self.mark_callback(self.symbol, mark, next_ms, at_ms)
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
