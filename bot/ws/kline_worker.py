import asyncio, logging, contextlib
from typing import Any, Dict

from bot.ws.bybit import build_kline_topic
from .pybit_mux import get_mux

log = logging.getLogger("ws.kline")


class KlineWorker:
    """Suscribe y alimenta una cola con cierres de velas desde Bybit."""

    def __init__(self, market: str, symbol: str, bybit_interval: str, queue: asyncio.Queue, ping_every: int,
                 ping_timeout: int):
        """Configura el worker con mercado, símbolo, intervalo y cola de destino."""
        self.market = market
        self.symbol = symbol.upper()
        self.interval = bybit_interval
        self.queue = queue
        self.ping_every = int(ping_every or 20)
        self.ping_timeout = int(ping_timeout or 10)
        self.topic = build_kline_topic(bybit_interval, symbol)
        self._stop = asyncio.Event()
        self._subscribed = False
        self._mux = None

    async def run(self):
        """Solicita la suscripción y mantiene la escucha hasta recibir stop."""
        self._mux = await get_mux(self.market)
        if not self._subscribed:
            await self._mux.subscribe(self.topic, self._on_msg)
            self._subscribed = True
            try:
                log.info("[kline] %s %s subscribed via pybit", self.symbol, self.interval)
            except Exception:
                pass
        await self._stop.wait()

    async def stop(self):
        """Cancela la suscripción activa y marca el worker como detenido."""
        if self._subscribed:
            if self._mux is None:
                self._mux = await get_mux(self.market)
            await self._mux.unsubscribe(self.topic, self._on_msg)
            self._subscribed = False
            try:
                log.info("[kline] %s %s unsubscribed via pybit", self.symbol, self.interval)
            except Exception:
                pass
        self._stop.set()

    async def _on_msg(self, msg: Dict[str, Any]):
        """Procesa mensajes de kline confirmados y los publica en la cola."""
        if not isinstance(msg, dict) or msg.get("topic") != self.topic:
            return
        data = msg.get("data") or []
        items = data if isinstance(data, list) else [data]
        for it in items:
            if not isinstance(it, dict):
                continue
            if not it.get("confirm", False):
                continue
            try:
                open_price = float(it["open"])  # str to float
                high_price = float(it["high"])  # str to float
                low_price = float(it["low"])    # str to float
                close_price = float(it["close"])  # str to float
            except Exception:
                continue
            close_time = 0
            try:
                close_time = int(it.get("end") or it.get("timestamp") or 0)
            except Exception:
                close_time = 0
            if self.queue.full():
                with contextlib.suppress(asyncio.QueueEmpty):
                    self.queue.get_nowait()
                    self.queue.task_done()
            await self.queue.put((self.symbol, self.interval, open_price, high_price, low_price, close_price, close_time))

    def get_status(self) -> Dict[str, Any]:
        """Expone el estado del tópico conforme a los datos del mux WS."""
        stale = max(self.ping_every * 2, 20)
        mux = getattr(self, "_mux", None)
        if mux is not None:
            st = mux.get_topic_status(self.topic, stale_limit=stale)
            st["ping_every"] = self.ping_every
            st["ping_timeout"] = self.ping_timeout
            return st
        return {"connected": False, "healthy": None, "topic": self.topic, "ping_every": self.ping_every, "ping_timeout": self.ping_timeout}


if __name__ == "__main__":
    # Recomendado ejecutar como módulo de paquete para que funcionen los imports relativos:
    #   python -m bot.ws.kline_worker
    import asyncio
    import logging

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
                sym, interval, o, h, l, c, t = await q.get()
                print(f"[KLINE CLOSE] {sym} {interval} O={o} H={h} L={l} C={c} t={t}")
                q.task_done()

        await asyncio.gather(worker.run(), consumer())


    asyncio.run(main())
