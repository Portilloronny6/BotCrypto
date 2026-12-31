"""Suscripciones visuales a Bybit. Nunca crean planes, posiciones ni colas de la estrategia."""

import asyncio
import logging
import time
from typing import TYPE_CHECKING

from bot.config import INTERVAL_MAP
from bot.rest.bybit_rest import candle_end_ms, candle_start_ms, fetch_chart, public_session, valid_ohlc, volume
from bot.strategy.realtime import StrategyRT
from bot.web.snapshot import number
from bot.ws.bybit import build_kline_topic, build_ticker_topic

if TYPE_CHECKING:
    from bot.app import App

log = logging.getLogger(__name__)
WINDOW = 500
type Selection = tuple[str, str]


def _bar(row: dict) -> dict:
    return {
        "time": row["start"] // 1000,
        "end": row["closed_at"],
        "open": row["open"],
        "high": row["high"],
        "low": row["low"],
        "close": row["close"],
        "volume": row.get("volume"),
    }


def _indicators(scratch: StrategyRT, bars: list[dict]) -> list[dict]:
    """Para intervalos de consulta y la parte anterior a la ventana que conserva el bot."""
    result = []
    for row in bars:
        scratch.update_only(row, compute_regime=False)
        result.append(
            {
                **row,
                "ema10": scratch.ema_fast.value,
                "ema55": scratch.ema_slow.value,
                "adx": scratch.adx.adx,
                "atr": scratch.atr.value,
                "lb": scratch._lb_prev,
            }
        )
    return result


def _overlay(bars: list[dict], strategy: StrategyRT | None, code: str) -> list[dict]:
    """Las últimas muestras reales tienen prioridad sobre cualquier recálculo de medias recursivas."""
    if not strategy or strategy.last_closed_at is None:
        return bars
    merged = {bar["end"]: bar for bar in bars}
    # Una sesión v1 antigua conserva las medias pero aún no las aperturas. Se alinean
    # desde el cierre más reciente hacia atrás, respetando meses de distinta duración.
    end = strategy.last_closed_at
    samples = reversed(strategy.chart_history)
    atr_values = reversed(strategy.atr_hist)
    adx_values = reversed(strategy.adx_hist_long)
    for high, low, close, fast, slow in zip(
        reversed(strategy.hist_high),
        reversed(strategy.hist_low),
        reversed(strategy.hist_close),
        reversed(strategy.ema10_hist),
        reversed(strategy.ema55_hist),
        strict=False,
    ):
        sample = next(samples, None)
        if sample:
            end = sample[0]
        # Los indicadores Wilder no guardan valores hasta haber calentado.
        atr, adx = next(atr_values, None), next(adx_values, None)
        start = candle_start_ms(end, code)
        row = merged.get(end, {})
        if sample or row:
            opening, lb = sample[1:] if sample else (row.get("open"), row.get("lb"))
            if end == strategy.last_closed_at:
                lb = strategy._lb_prev
            if opening is not None and valid_ohlc(opening, high, low, close):
                merged[end] = {
                    "time": start // 1000,
                    "end": end,
                    "open": opening,
                    "high": high,
                    "low": low,
                    "close": close,
                    "volume": row.get("volume"),
                    "ema10": fast,
                    "ema55": slow,
                    "atr": atr,
                    "adx": adx,
                    "lb": lb,
                }
        end = start - 1
    return [merged[t] for t in sorted(merged)[-WINDOW:]]


class Chart:
    """Una serie por par e intervalo visible, compartida entre pestañas."""

    def __init__(self, feed: "MarketFeed", key: Selection):
        self.feed = feed
        self.symbol, self.tf = self.key = key
        self.code = INTERVAL_MAP[self.tf]
        self.topic = build_kline_topic(self.code, self.symbol)
        self.current: dict | None = None
        self._closed: dict[int, dict] = {}
        self._calculated: list[dict] = []
        self._scratch = StrategyRT(self.symbol, self.tf)
        self._dirty: set[int] = set()
        self._gap = False
        self._stamp = 0
        self._last_ws = time.monotonic()
        self._retry = 0.0
        self._job: asyncio.Task | None = None
        self._version: tuple | None = None
        self.bars: list[dict] = []
        self.loading = True
        self.partial = False

    def _accept(self, bar: dict, confirmed: bool) -> None:
        end = bar["end"]
        if confirmed:
            if self._closed.get(end) != bar:
                self._closed[end] = bar
                self._dirty.add(end)
            if self.current and self.current["end"] <= end:
                self.current = None
        elif end > max(self._closed, default=0) and (not self.current or end >= self.current["end"]):
            self.current = bar

    async def receive(self, message: dict) -> None:
        """El consumidor del socket compartido solo valida y copia, sin cálculo ni E/S."""
        if message.get("topic") != self.topic:
            return
        rows = message.get("data")
        for row in rows if isinstance(rows, list) else [rows]:
            if not isinstance(row, dict) or type(row.get("confirm")) is not bool:
                continue
            try:
                start, end = int(row["start"]), int(row["end"])
                stamp = int(message.get("ts") or row.get("timestamp") or 0)
                o, high, low, close = (float(row[k]) for k in ("open", "high", "low", "close"))
                if start < 0 or end != candle_end_ms(start, self.code) or not valid_ohlc(o, high, low, close):
                    continue
            except (TypeError, KeyError, ValueError, OverflowError, OSError):
                continue
            if not row["confirm"] and stamp and stamp < self._stamp:
                continue
            self._stamp = max(self._stamp, stamp)
            self._last_ws = time.monotonic()
            self._accept(
                {
                    "time": start // 1000,
                    "end": end,
                    "open": o,
                    "high": high,
                    "low": low,
                    "close": close,
                    "volume": volume(row.get("volume")),
                },
                row["confirm"],
            )

    def _advance(self) -> None:
        """Publica un cierre consecutivo completo en el mismo ciclo de pantalla."""
        if self._gap or len(self._dirty) != 1 or not self._calculated:
            return
        bar = self._closed[next(iter(self._dirty))]
        if self._calculated[-1]["end"] + 1 != bar["time"] * 1000:
            return
        # La serie está ordenada y este cierre se agregó al final. No recalcular
        # las medias desde otra semilla ni emitir una primera vela sin volumen.
        self._calculated = (self._calculated + _indicators(self._scratch, [bar]))[-WINDOW:]
        if len(self._closed) > WINDOW:
            self._closed.pop(next(iter(self._closed)))
        self._dirty.clear()
        self._version = None

    async def _refresh(self, fetch: bool) -> None:
        try:
            if fetch:
                initial = self.current
                rows = await self.feed.load(self.symbol, self.code)
                for row in rows:
                    if row["confirmed"]:
                        if row["closed_at"] not in self._closed:
                            self._accept(_bar(row), True)
                    elif self.current is initial:
                        self._accept(_bar(row), False)
                self.partial = not rows
            if self._dirty:
                self._closed = {end: self._closed[end] for end in sorted(self._closed)[-WINDOW:]}
                self._dirty.clear()
                rows = list(self._closed.values())
                # Si se perdió un cierre, no unir ambos extremos al calcular una media.
                first = next(
                    (i for i in range(len(rows) - 1, 0, -1) if rows[i]["time"] * 1000 != rows[i - 1]["end"] + 1), 0
                )
                self._gap = first > 0
                self._scratch = StrategyRT(self.symbol, self.tf)
                self._calculated = await asyncio.to_thread(_indicators, self._scratch, rows[first:])
                self._version = None
        except Exception as exc:
            self.partial = True
            log.warning("Histórico web no disponible para %s %s (%s)", self.symbol, self.tf, type(exc).__name__)
        finally:
            self.loading = False
            if fetch:
                self._retry = time.monotonic() + 10

    def update(self) -> None:
        now = time.monotonic()
        if self._job is None or self._job.done():
            self._advance()
            last = max(self._closed, default=0)
            missing = self.current and last and self.current["time"] * 1000 > last + 1
            stale = now - self._last_ws > 70 or (
                last and time.time() * 1000 > candle_end_ms(last + 1, self.code) + 5000
            )
            fetch = now >= self._retry and bool(self.loading or self.partial or self._gap or missing or stale)
            if fetch or self._dirty:
                self._job = asyncio.create_task(self._refresh(fetch), name=f"web:{self.topic}")
        if self.loading:
            return
        strategy = self.feed.app.strategies.get(self.key)
        version = (strategy, strategy.last_closed_at if strategy else None)
        if self._version != version:
            self.bars = _overlay(self._calculated, strategy, self.code)
            self._version = version
        if self.current and self.bars and self.current["end"] <= self.bars[-1]["end"]:
            self.current = None

    def status(self) -> str:
        if self.loading:
            return "loading"
        if not self.bars:
            return "unavailable"
        if self.partial or time.monotonic() - self._last_ws > 70:
            return "stale"
        if self._gap or (self.current and self.current["time"] * 1000 > self.bars[-1]["end"] + 1):
            return "gap"
        if time.time() * 1000 > candle_end_ms(self.bars[-1]["end"] + 1, self.code) + 5000:
            return "stale"
        if not self.feed.mux.get_topic_status(self.topic, stale_limit=70)["healthy"]:
            return "connecting"
        return "live"

    async def close(self) -> None:
        if self._job:
            self._job.cancel()
            await asyncio.gather(self._job, return_exceptions=True)


class MarketFeed:
    """Observa los mismos tópicos públicos que el bot sin adquirir referencias de operación."""

    def __init__(self, app: "App"):
        self.app = app
        self.category = app.cfg.market
        self.mux = app._mux_for(self.category)
        self.session = public_session()
        self.charts: dict[Selection, Chart] = {}
        self._tickers: dict[str, str] = {}
        self._slots = asyncio.Semaphore(2)
        self._pace = asyncio.Lock()
        self._next = 0.0

    async def load(self, symbol: str, code: str) -> list[dict]:
        # Presupuesto separado. La navegación no ocupa las conexiones reservadas para el motor.
        async with self._slots:
            async with self._pace:
                await asyncio.sleep(max(0, self._next - time.monotonic()))
                self._next = time.monotonic() + 0.3
            return await fetch_chart(
                self.category, symbol, code, testnet=self.app.cfg.bybit_testnet, session=self.session
            )

    async def _ticker(self, message: dict) -> None:
        # PublicMux ya fusiona los deltas. Leemos el último a la frecuencia de la pantalla.
        pass

    async def sync(self, visible: set[Selection]) -> None:
        for symbol in self.app._active_symbols:
            if symbol not in self._tickers:
                topic = build_ticker_topic(symbol)
                self._tickers[symbol] = topic
                await self.mux.subscribe(topic, self._ticker)
        for key in visible - self.charts.keys():
            chart = self.charts[key] = Chart(self, key)
            await self.mux.subscribe(chart.topic, chart.receive)
        for key in self.charts.keys() - visible:
            await self._remove(key)
        for chart in self.charts.values():
            chart.update()

    def quotes(self) -> dict:
        prices = {}
        for symbol, topic in self._tickers.items():
            raw = self.mux.ticker(topic) or {}
            status = self.mux.get_topic_status(topic)
            prices[symbol] = {
                "price": number(raw.get("lastPrice")),
                "change": number(raw.get("price24hPcnt")),
                "high": number(raw.get("highPrice24h")),
                "low": number(raw.get("lowPrice24h")),
                "volume": number(raw.get("volume24h")),
                "turnover": number(raw.get("turnover24h")),
                "fresh": bool(raw and status["healthy"]),
            }
        return prices

    async def _remove(self, key: Selection) -> None:
        chart = self.charts[key]
        await chart.close()
        await self.mux.unsubscribe(chart.topic, chart.receive)
        self.charts.pop(key)

    async def close(self) -> None:
        try:
            for key in list(self.charts):
                await self._remove(key)
            for topic in self._tickers.values():
                await self.mux.unsubscribe(topic, self._ticker)
        finally:
            await self.session.close()
