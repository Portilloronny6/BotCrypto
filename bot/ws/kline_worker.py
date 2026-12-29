import asyncio
import contextlib
import logging
from typing import Any

from bot.rest.bybit_rest import valid_ohlc
from bot.ws.bybit import build_kline_topic
from bot.ws.public import PublicMux, TopicWorker

log = logging.getLogger(__name__)


class KlineWorker(TopicWorker):
    def __init__(
        self,
        market: str,
        symbol: str,
        bybit_interval: str,
        queue: asyncio.Queue,
        ping_every: int,
        ping_timeout: int,
        *,
        mux: PublicMux | None = None,
    ):
        super().__init__(market, symbol, build_kline_topic(bybit_interval, symbol), ping_every, ping_timeout, mux)
        self.interval = bybit_interval
        self.queue = queue

    async def _on_msg(self, msg: dict[str, Any]):
        """Procesa mensajes de kline confirmados y los publica en la cola."""
        if not isinstance(msg, dict) or msg.get("topic") != self.topic:
            return
        data = msg.get("data") or []
        items = data if isinstance(data, list) else [data]
        for it in items:
            if not isinstance(it, dict):
                continue
            if it.get("confirm") is not True:
                continue
            try:
                open_price = float(it["open"])  # str to float
                high_price = float(it["high"])  # str to float
                low_price = float(it["low"])  # str to float
                close_price = float(it["close"])  # str to float
            except Exception:
                continue
            close_time = 0
            try:
                close_time = int(it.get("end") or it.get("timestamp") or 0)
            except Exception:
                close_time = 0
            if close_time <= 0 or not valid_ohlc(open_price, high_price, low_price, close_price):
                continue
            if self.queue.full():
                with contextlib.suppress(asyncio.QueueEmpty):
                    self.queue.get_nowait()
                    self.queue.task_done()
            await self.queue.put(
                (self.symbol, self.interval, open_price, high_price, low_price, close_price, close_time)
            )


if __name__ == "__main__":
    # Recomendado ejecutar como módulo de paquete para que funcionen los imports relativos:
    #   python -m bot.ws.kline_worker

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s — %(message)s")

    async def main():
        """Ejecuta un ejemplo que imprime cierres recibidos por el worker."""
        # Cola para recibir cierres de vela desde el worker
        q = asyncio.Queue(maxsize=100)

        worker = KlineWorker(
            market="spot",  # "spot" | "linear" | "inverse"
            symbol="BTCUSDT",
            bybit_interval="1",
            queue=q,
            ping_every=20,
            ping_timeout=20,
        )

        async def consumer():
            """Consume elementos de la cola y los muestra por consola."""
            while True:
                sym, interval, o, h, low, c, t = await q.get()
                print(f"[KLINE CLOSE] {sym} {interval} O={o} H={h} L={low} C={c} t={t}")
                q.task_done()

        await asyncio.gather(worker.run(), consumer())

    asyncio.run(main())
