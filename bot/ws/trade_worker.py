import json, logging
from .base import WSWorker
from .bybit import BYBIT_WS_BASE, build_trade_topic

log = logging.getLogger("ws.trade")


class TradeWorker(WSWorker):
    def __init__(self, market: str, symbol: str, trade_callback, ping_every: int, ping_timeout: int):
        self.market = market
        self.symbol = symbol.upper()
        self.trade_callback = trade_callback
        url = BYBIT_WS_BASE[market]
        sub_payload = {"op": "subscribe", "args": [build_trade_topic(symbol)]}
        super().__init__(url, sub_payload, ping_every, ping_timeout)

    def _defaults(self):
        # Trade stream: estricto para detectar staleness rápido
        return 15.0, 30.0

    async def on_message(self, raw: str):
        try:
            msg = json.loads(raw)
        except Exception:
            return
        if isinstance(msg, dict) and msg.get("op") in {"ping", "pong", "subscribe"}:
            return
        if msg.get("topic") != f"publicTrade.{self.symbol}":
            return
        for t in msg.get("data") or []:
            price = float(t.get("p")) if t.get("p") is not None else None
            if price is None:
                continue
            await self.trade_callback(self.symbol, price)
