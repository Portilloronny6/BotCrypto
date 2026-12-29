import logging
import math
from typing import Any

from bot.ws.bybit import build_trade_topic
from bot.ws.public import PublicMux, TopicWorker

log = logging.getLogger(__name__)


class TradeWorker(TopicWorker):
    def __init__(
        self,
        market: str,
        symbol: str,
        trade_callback,
        ping_every: int,
        ping_timeout: int,
        *,
        mux: PublicMux | None = None,
    ):
        super().__init__(market, symbol, build_trade_topic(symbol), ping_every, ping_timeout, mux)
        self.trade_callback = trade_callback

    async def _on_msg(self, msg: dict[str, Any]):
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
            if price is None or not math.isfinite(price) or price <= 0:
                continue
            await self.trade_callback(self.symbol, price)
