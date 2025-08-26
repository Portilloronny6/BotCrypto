import asyncio, json, logging, contextlib
from .base import WSWorker
from .bybit import BYBIT_WS_BASE, build_ticker_topic

log = logging.getLogger("ws.ticker")


class TickerWorker(WSWorker):
    def __init__(self, market: str, symbol: str, position_callback, ping_every: int, ping_timeout: int):
        self.market = market
        self.symbol = symbol.upper()
        self.position_callback = position_callback
        url = BYBIT_WS_BASE[market]
        sub_payload = {"op": "subscribe", "args": [build_ticker_topic(symbol)]}
        super().__init__(url, sub_payload, ping_every, ping_timeout)
        self._ticks_since_connect = 0

    def _defaults(self):
        # Ticker requiere baja latencia: re-subscribe 15s, reconectar 30s
        return 15.0, 30.0

    async def on_connected(self):
        try:
            log.info("[ticker] %s connected", self.symbol)
        except Exception:
            pass
        self._ticks_since_connect = 0

    async def on_disconnected(self):
        try:
            log.info("[ticker] %s disconnected", self.symbol)
        except Exception:
            pass

    async def on_message(self, raw: str):
        try:
            msg = json.loads(raw)
        except Exception:
            return
        if isinstance(msg, dict) and msg.get("op") in {"ping", "pong", "subscribe"}:
            return

        topic = msg.get("topic")
        if topic != f"tickers.{self.symbol}":
            return

        data = msg.get("data")
        if data is None:
            return

        # Bybit v5 puede enviar `data` como dict (snapshot) o list (delta). Normalizamos a lista.
        if isinstance(data, dict):
            items = [data]
        elif isinstance(data, list):
            items = data
        else:
            # formato inesperado
            return

        for item in items:
            if not isinstance(item, dict):
                # En caso de que venga como lista de strings (clave), ignora
                continue

            def _f(x):
                try:
                    return float(x) if x is not None else None
                except Exception:
                    return None

            # Campos típicos en tickers v5 (spot/linear): lastPrice, bid1Price, ask1Price
            last = _f(item.get("lastPrice") or item.get("lp") or item.get("price"))
            bid = _f(item.get("bid1Price") or item.get("bestBidPrice"))
            ask = _f(item.get("ask1Price") or item.get("bestAskPrice"))

            if last is None:
                continue

            # Loggear el primer tick tras conectar, para correlacionar reconexión y reanudación de datos
            if self._ticks_since_connect == 0:
                try:
                    log.info("[ticker] %s first tick after connect: last=%s bid=%s ask=%s", self.symbol, last, bid, ask)
                except Exception:
                    pass
            self._ticks_since_connect += 1

            await self.position_callback(self.symbol, last, bid, ask)
