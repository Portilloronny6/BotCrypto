"""Vigilancia de los canales de mercado y de las tareas que los consumen."""

import logging
import time
from typing import TYPE_CHECKING

from bot.config import INTERVAL_MAP
from bot.rest.bybit_rest import candle_end_ms

if TYPE_CHECKING:
    from bot.app import App

log = logging.getLogger(__name__)


class MarketWatch:
    def __init__(self, app: "App"):
        self.app = app
        self.limit = app.cfg.paper_stale_seconds
        self.started: dict[str, float] = {}
        self.ticks: dict[str, float] = {}
        self.stale: set[str] = set()
        self.next_retry = 0.0
        self.repairs = 0

    def fresh(self, symbol: str) -> bool:
        last = self.ticks.get(symbol)
        if last is None or time.monotonic() - last >= self.limit:
            return False
        worker = self.app.ticker_workers.get(symbol)
        if not worker:
            return False
        # Una cola acumulada durante un corte no garantiza que el socket siga recibiendo datos.
        age = worker.get_status().get("last_message_ago")
        return age is None or age < self.limit

    def missing_candles(self, last: int | None, interval: str) -> bool:
        return last is None or time.time() * 1000 > candle_end_ms(last + 1, interval) + self.limit * 1000

    def allow_entry(self, symbol: str, tf: str, at_ms: int) -> bool:
        """Evita entradas con precios ausentes o confirmaciones atrasadas un cierre completo."""
        if not self.fresh(symbol) or time.time() * 1000 - at_ms > self.limit * 1000:
            return False
        for parent in self.app._deps(symbol, tf):
            strategy = self.app.strategies.get((symbol, parent))
            if strategy is None or strategy.last_closed_at is None or self.behind(symbol, parent, at_ms):
                return False
        return True

    def behind(self, symbol: str, tf: str, at_ms: int) -> bool:
        """Indica si falta un cierre de `tf` que ya debía existir en `at_ms`, incluido el simultáneo."""
        strategy = self.app.strategies.get((symbol, tf))
        if strategy is None or strategy.last_closed_at is None:
            return False
        return candle_end_ms(strategy.last_closed_at + 1, INTERVAL_MAP[tf]) <= at_ms

    def check_tasks(self) -> None:
        for tasks in (
            self.app.ticker_tasks,
            self.app.trade_tasks,
            self.app.kline_consumer_tasks,
            self.app.kline_worker_tasks,
        ):
            for task in tasks.values():
                if task.done():
                    raise RuntimeError("Una tarea de mercado se detuvo inesperadamente")
        for mux in self.app._muxes.values():
            if mux.has_failed_task():
                raise RuntimeError("El lector de Bybit se detuvo inesperadamente")

    def inspect(self, now: float) -> set[str]:
        """Un canal confirmado sin un solo dato también puede haberse quedado mudo."""
        app = self.app
        active: set[str] = set()
        stale: set[str] = set()
        for symbol, ticker in app.ticker_workers.items():
            topic = ticker.topic
            active.add(topic)
            start = self.started.setdefault(topic, now)
            if now - start >= self.limit and not self.fresh(symbol):
                stale.add(topic)
        for key, worker in app.kline_workers.items():
            topic = worker.topic
            active.add(topic)
            start = self.started.setdefault(topic, now)
            age = worker.get_status().get("last_message_ago")
            if now - start >= self.limit and (age is None or age >= self.limit):
                stale.add(topic)
            last = app.strategies[key].last_closed_at
            # Sin histórico inicial, hasta el primer cierre no hay nada con qué comparar.
            known = last is not None or app.cfg.warmup_enabled
            if known and now - start >= self.limit and self.missing_candles(last, worker.interval):
                stale.add(topic)
        self.started = {k: v for k, v in self.started.items() if k in active}
        self.ticks = {k: v for k, v in self.ticks.items() if k in app.ticker_workers}
        return stale

    async def check(self) -> str | None:
        self.check_tasks()
        now = time.monotonic()
        stale = self.inspect(now)
        message = None
        if stale != self.stale:
            if stale:
                channels = ", ".join(sorted(stale)[:12])
                message = f"⚠️ Datos de Bybit atrasados en {channels}. Intento reconectar. Puede faltar actividad."
            elif self.stale.intersection(self.started):
                message = "✅ Los canales de Bybit vuelven a recibir datos. Consulta /ws para ver el estado."
            self.stale = stale
        if not stale:
            self.repairs = 0
        elif now >= self.next_retry:
            self.next_retry = now + max(self.limit, 120)
            self.repairs += 1
            mux = self.app._muxes.get(self.app.cfg.market)
            if mux:
                log.warning("Reparando canales de mercado sin datos (%d)", len(stale))
                # Un tópico rechazado no se arregla con otro socket y cortaría los que sí funcionan.
                mute = any(t.startswith("tickers.") and mux.get_topic_status(t)["connected"] for t in stale)
                if mute and self.repairs % 5 == 2:
                    await mux.reconnect()  # Repetir la suscripción en el mismo socket no bastó.
                else:
                    await mux.refresh(stale)
        return message
