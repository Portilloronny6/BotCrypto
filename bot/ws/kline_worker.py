import asyncio, json, logging, contextlib

from bot.ws.base import WSWorker
from bot.ws.bybit import BYBIT_WS_BASE, build_kline_topic

log = logging.getLogger("ws.kline")


class KlineWorker(WSWorker):
    def __init__(self, market: str, symbol: str, bybit_interval: str, queue: asyncio.Queue, ping_every: int,
                 ping_timeout: int):
        self.market = market
        self.symbol = symbol.upper()
        self.interval = bybit_interval
        self.queue = queue
        url = BYBIT_WS_BASE[market]
        sub_payload = {"op": "subscribe", "args": [build_kline_topic(bybit_interval, symbol)]}
        super().__init__(url, sub_payload, ping_every, ping_timeout)

    def _defaults(self):
        # Derivar umbrales desde el intervalo de vela (en minutos o 'D' para diario)
        iv = str(self.interval).upper()
        if iv == 'D':
            secs = 24 * 60 * 60
        else:
            try:
                mins = int(iv)
                secs = mins * 60
            except Exception:
                # fallback conservador
                secs = 60
        # Más laxos: re-subscribe ~50% del intervalo (cap 5m), reconectar ~90% (cap 15m)
        resub = min(max(60.0, secs * 0.5), 300.0)
        reconn = min(max(120.0, secs * 0.9), 900.0)
        return resub, reconn

    async def on_message(self, raw: str):
        try:
            msg = json.loads(raw)
        except Exception:
            return
        if isinstance(msg, dict) and msg.get("op") in {"ping", "pong", "subscribe"}:
            return
        if msg.get("topic", "").startswith("kline."):
            for it in msg.get("data") or []:
                if not it.get("confirm", False):
                    continue
                open_price = float(it["open"])  # str to float
                high_price = float(it["high"])  # str to float
                low_price = float(it["low"])    # str to float
                close_price = float(it["close"])  # str to float
                close_time = int(it.get("end") or it.get("timestamp") or 0)
                if self.queue.full():
                    with contextlib.suppress(asyncio.QueueEmpty):
                        self.queue.get_nowait()
                        self.queue.task_done()
                # Enviar símbolo, intervalo (código bybit) y OHLC completo + timestamp de cierre
                await self.queue.put((self.symbol, self.interval, open_price, high_price, low_price, close_price, close_time))


if __name__ == "__main__":
    # Recomendado ejecutar como módulo de paquete para que funcionen los imports relativos:
    #   python -m bot.ws.kline_worker
    import asyncio
    import logging

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s — %(message)s")


    async def main():
        # Cola para recibir cierres de vela desde el worker
        q = asyncio.Queue(maxsize=100)

        # OJO:
        #  - En spot típicamente usarás BTCUSDT; en inverse BTCUSD; en linear también suele ser USDT.
        worker = KlineWorker(
            market="spot",  # "spot" | "linear" | "inverse"
            symbol="BTCUSDT",  # ajusta según el mercado
            bybit_interval="1",
            queue=q,
            ping_every=20,
            ping_timeout=20,
        )

        async def consumer():
            while True:
                sym, interval, o, h, l, c, t = await q.get()
                print(f"[KLINE CLOSE] {sym} {interval} O={o} H={h} L={l} C={c} t={t}")
                q.task_done()

        # Ejecuta el productor (WS) y el consumidor en paralelo
        await asyncio.gather(worker.run(), consumer())


    asyncio.run(main())
