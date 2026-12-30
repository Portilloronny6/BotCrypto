"""Valoración de perpetuos USDT. Una sola cartera, una secuencia y exclusivamente datos públicos."""

import asyncio
import logging
import math
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from bot.paper.margin import Margin
from bot.paper.market import HOUR, MINUTE, Bar, MissingData, PublicFutures, Quote
from bot.paper.portfolio import FuturesBook
from bot.positions.models import Position

if TYPE_CHECKING:
    from bot.app import App

log = logging.getLogger(__name__)
QUOTE_TTL = 15_000
MAX_WINDOW = 12 * HOUR
ENTRY_WAITS = (1, 2, 3, 4, 5)  # Segundos. El siguiente horario se publica hasta 12 s después de cada corte.


def now_ms() -> int:
    return time.time_ns() // 1_000_000


class FuturesEngine:
    def __init__(self, app: "App"):
        self.app = app
        self.book = FuturesBook(app)
        self.quotes: dict[str, Quote] = {}
        self.through_ms = 0
        # Una excursión bajo el umbral puede desaparecer antes de que se publique la tasa.
        self.pending_marks: dict[str, tuple[float, int, dict[str, float]]] = {}
        self._refresh: dict[str, int] = {}
        self._lock = asyncio.Lock()
        self._retry_ms = 0
        self._pending_ms = 0
        self._warned = False

    @property
    def active(self) -> bool:
        cfg = self.app.cfg
        return (
            cfg.paper_only
            and not cfg.execute_orders
            and cfg.market == "linear"
            and (self.app.paper is not None or not cfg.telegram_token)
        )

    @property
    def pending(self) -> bool:
        return bool(self._pending_ms)

    def update(self, symbol: str, mark: float, next_ms: int, at_ms: int) -> bool:
        """Las actualizaciones parciales de precio no borran el próximo vencimiento conocido."""
        old = self.quotes.get(symbol)
        if not math.isfinite(mark) or mark <= 0 or (old and at_ms < old.at_ms) or at_ms > now_ms() + 5000:
            return False
        self.quotes[symbol] = Quote(mark, next_ms or (old.next_ms if old else 0), at_ms)
        if self.pending:
            self._remember_risk(at_ms)
        return True

    def _remember_risk(self, when: int) -> None:
        """Guardar el peor instante observado mientras se espera la publicación, sin mezclar precios."""
        held = self.book.manager.list_open()
        if (
            not held
            or when <= self.through_ms
            or any(p.symbol not in self.book.contracts or not self.mark(p.symbol) for p in held)
        ):
            return
        marks = {p.symbol: self.quotes[p.symbol].mark for p in held}
        if self.book.cross:
            account = self.book.account(marks)
            scores = {"cross": account.equity - account.maintenance}
        else:
            scores = {p.reference: marks[p.symbol] * (1 if p.side == "long" else -1) for p in held}
        for key, score in scores.items():
            previous = self.pending_marks.get(key)
            if not previous or previous[1] // MINUTE < when // MINUTE or score < previous[0]:
                self.pending_marks[key] = (score, when, marks)

    def mark(self, symbol: str) -> float | None:
        quote = self.quotes.get(symbol)
        if quote and -5000 <= now_ms() - quote.at_ms < QUOTE_TTL:
            return quote.mark
        return None

    def marks(self) -> dict[str, float]:
        return {s: q.mark for s, q in self.quotes.items()}

    def available(self) -> float:
        positions = self.book.manager.list_open()
        if self.pending or any(p.symbol not in self.book.contracts or not self.mark(p.symbol) for p in positions):
            return 0.0
        return self.book.account(self.marks()).available

    def describe(self) -> list[str]:
        name = "cruzado" if self.book.cross else "aislado"
        lines = [f"Margen {name} · financiación y liquidación simuladas"]
        positions = self.book.manager.list_open()
        if not positions:
            return lines
        if self.pending or any(p.symbol not in self.book.contracts or not self.mark(p.symbol) for p in positions):
            return [*lines, "⚠️ Pendiente de marcas, tasas o límites de riesgo de Bybit."]
        marks = self.marks()
        account = self.book.account(marks)
        lines.append(f"Margen libre   {account.available:,.4f} USDT")
        if self.book.cross:
            ratio = f"{account.maintenance / account.equity:.2%}" if account.equity > 0 else "≥ 100 %"
            lines.append(f"Mantenimiento de la cuenta   {account.maintenance:,.4f} USDT · MMR {ratio}")
        for p in positions:
            risk = self.book.margin(p, marks[p.symbol])
            when = datetime.fromtimestamp(self.quotes[p.symbol].next_ms / 1000, UTC)
            lines.append(f"{p.symbol} {p.side.upper()} {risk.leverage}× · marca {risk.mark:.10g}")
            if not self.book.cross:
                price = risk.projected_price()
                threshold = f"{price:.10g}" if price > 0 else "sin umbral positivo"
                lines.append(f"Liquidación estimada   {threshold} · mantenimiento {risk.maintenance:.4f} USDT")
            lines.append(
                f"Financiación acumulada   {p.meta.get('funding_usdt', 0):+.8f} USDT · próxima {when:%d/%m %H:%M} UTC"
            )
        return lines

    def entry_size(self, symbol: str, side: str, meta: dict, requested: float) -> float:
        """La exposición y las comisiones de los dos lados deben caber en el saldo libre."""
        contract = self.book.contracts.get(symbol)
        mark = self.mark(symbol)
        when = now_ms()
        if not mark or not contract or self.quotes[symbol].next_ms <= when:
            meta["size_error"] = "La marca o el horario del contrato están pendientes de actualización."
            return 0.0
        price, leverage = meta["entry"], meta["leverage"]
        qty, reason = contract.entry(requested, price, mark, leverage)
        if not qty:
            meta["size_error"] = reason
            return 0.0
        risk = Margin(side, qty, price, mark, leverage, meta["fee_rate"], 0, contract)
        cost = risk.opening_fee + risk.initial(self.book.cross)
        if self.book.cross:
            cost -= min(0.0, risk.pnl)
        free = self.available()
        if cost > free + 1e-9:
            meta["size_error"] = f"Se requieren {cost:.4f} USDT con comisiones y quedan {free:.4f} USDT libres."
            return 0.0
        if not self.book.cross and risk.breached:
            meta["size_error"] = "La marca ya ha alcanzado el umbral de liquidación."
            return 0.0
        meta.update(
            entry_at_ms=when,
            entry_at=when // 1000,
            margin=self.app.cfg.futures_margin_mode,
            qty_step=contract.step,
            tick_size=contract.tick,
            funding_next_ms=self.quotes[symbol].next_ms,
            funding_count=0,
            funding_usdt=0.0,
            funding_booked=0.0,
        )
        if not self.book.cross:
            meta["initial_liquidation_price"] = risk.projected_price()
        self.through_ms = when
        return qty

    async def _prepare(self, api: PublicFutures, symbol: str, info: dict | None, entry: bool) -> None:
        now = now_ms()
        if now >= self._refresh.get(symbol, 0) or (entry and info is not None):
            try:
                contract = await api.contract(symbol, info)
            except MissingData:
                if entry or symbol not in self.book.contracts:
                    raise
                # Con una posición en curso, mantener el último escalón validado durante el reintento.
                self._refresh[symbol] = now + MINUTE
                log.warning("Se mantiene el último límite de riesgo validado para %s", symbol)
            else:
                self.book.contracts[symbol] = contract
                self._refresh[symbol] = now + HOUR
        if not self.mark(symbol) or self.quotes[symbol].next_ms <= now_ms():
            q = await api.ticker(symbol)
            self.update(symbol, q.mark, q.next_ms, q.at_ms)
        if not self.mark(symbol) or self.quotes[symbol].next_ms <= now_ms():
            raise MissingData("Falta la marca actual o el siguiente horario de financiación")

    async def _history(
        self, api: PublicFutures, positions: list[Position], through: int, until: int
    ) -> tuple[dict[int, dict[str, float]], dict[str, dict[int, Bar]]]:
        """Recupera primero todos los datos. Una respuesta tardía nunca deja media operación aplicada."""
        rates: dict[int, dict[str, float]] = {}
        bars: dict[str, dict[int, Bar]] = {}
        start = (through // MINUTE + 1) * MINUTE
        end = ((until + 1) // MINUTE - 1) * MINUTE
        for symbol in sorted({p.symbol for p in positions}):
            held = [p for p in positions if p.symbol == symbol]
            # Comprobar también cada cambio de hora por posibles cambios de frecuencia durante un corte.
            expected = {
                p.meta["funding_next_ms"]
                for p in held
                if max(p.meta.get("funding_last_ms", 0), p.meta["entry_at_ms"]) < p.meta["funding_next_ms"] <= until
            }
            if expected or through // HOUR < until // HOUR:
                start_ms = min(through + 1, min(expected)) if expected else through + 1
                settled = await api.rates(symbol, start_ms, until)
                if expected - settled.keys():
                    raise MissingData("Tasa liquidada pendiente de publicación")
                for at, rate in settled.items():
                    rates.setdefault(at, {})[symbol] = rate
        times = set(rates)
        if start <= end:
            times.update((start, end))
        if times:
            for symbol in sorted({p.symbol for p in positions}):
                bars[symbol] = await api.bars(symbol, min(times), max(times))
        return rates, bars

    def _apply_window(
        self, through: int, until: int, rates: dict[int, dict[str, float]], bars: dict[str, dict[int, Bar]], live: bool
    ) -> list[dict]:
        """No inventar entradas ni TP/SL perdidos. Solo revisar marca y cobros verificables."""
        events: list[dict] = []
        start = (through // MINUTE + 1) * MINUTE
        end = ((until + 1) // MINUTE - 1) * MINUTE
        for at in sorted(set(range(start, end + 1, MINUTE)) | rates.keys()):
            held = self.book.manager.list_open()
            if not held:
                break
            opening = {p.symbol: bars[p.symbol][at].opening for p in held}
            if at in rates:
                events.extend(self.book.settle(rates[at], opening, at))
            events.extend(self.book.liquidate(opening, at))
            if start <= at <= end:
                # En cruzado con varios símbolos no se suman extremos que pudieron ocurrir a distinta hora.
                closing = {}
                for p in self.book.manager.list_open():
                    bar = bars[p.symbol][at]
                    if self.book.cross and len(held) > 1:
                        closing[p.symbol] = bar.close
                    else:
                        closing[p.symbol] = bar.low if p.side == "long" else bar.high
                events.extend(self.book.liquidate(closing, at + MINUTE - 1))
        if live:
            for _, seen, marks in sorted(self.pending_marks.values(), key=lambda x: x[1]):
                # Los minutos completos ya se revisaron con las velas históricas.
                if seen > through and seen // MINUTE == until // MINUTE:
                    events.extend(self.book.liquidate(marks, seen))
            self.pending_marks.clear()
            self._pending_ms = 0
            events.extend(self.book.liquidate(self.marks(), until))
            for p in self.book.manager.list_open():
                q = self.quotes[p.symbol]
                scheduled = p.meta["funding_next_ms"]
                # Un ticker adelantado al cambio de hora no debe borrar el vencimiento inmediato.
                if until >= scheduled or q.next_ms < scheduled or q.at_ms < scheduled - 5000:
                    p.meta["funding_next_ms"] = q.next_ms
        self.through_ms = until
        return events

    async def _synchronize(self, entry: str | None, info: dict | None) -> tuple[bool, list[dict]]:
        api = PublicFutures(self.app.cfg.bybit_testnet, self.app._session)
        positions = self.book.manager.list_open()
        symbols = sorted({p.symbol for p in positions})
        if entry and entry not in symbols:
            symbols.append(entry)
        async with asyncio.timeout(12):
            for symbol in symbols:
                await self._prepare(api, symbol, info if entry == symbol else None, entry == symbol)
            if not self.active or self.app._closed:
                return False, []
            now = now_ms()
            if any(not self.mark(s) for s in symbols):
                raise MissingData("La marca se retrasó durante la consulta")
            if not positions:
                return True, []
            for p in positions:
                if "entry_at_ms" not in p.meta:
                    # Antes de la migración no existe una cronología fiable de pagos por cantidad.
                    # Conservar el saldo e iniciar la financiación a partir de la primera marca válida.
                    p.meta.update(
                        entry_at_ms=now,
                        margin=self.app.cfg.futures_margin_mode,
                        funding_next_ms=self.quotes[p.symbol].next_ms,
                        qty_step=self.book.contracts[p.symbol].step,
                    )
            through = self.through_ms or min(p.meta["entry_at_ms"] for p in positions)
            # Terminar cada lote en el último milisegundo evita saltar un minuto entre dos lotes.
            until = min(now, (through // MINUTE) * MINUTE + MAX_WINDOW - 1)
            rates, bars = await self._history(api, positions, through, until)
        current = until == now
        events = self._apply_window(through, until, rates, bars, current)
        if not current and not self.book.manager.list_open():
            current = True
            self.pending_marks.clear()
            self.through_ms = now
        if not current:
            self._pending_ms = self._pending_ms or now
        if self.app.paper and (events or not current):
            await self.app.paper.checkpoint(tuple(events))
        return current, events

    async def sync(self, entry: str | None = None, info: dict | None = None) -> bool:
        """Barrera compartida por el reloj, las marcas, los parciales, los cierres y las reversiones."""
        if entry:
            # Bybit publica la tasa liquidada casi a la vez que la vela. Un primer fallo no descarta la entrada.
            for wait in ENTRY_WAITS:
                if self.app._closed or await self._sync(entry, info, last=False):
                    return not self.app._closed
                await asyncio.sleep(wait)
        return await self._sync(entry, info)

    async def _sync(self, entry: str | None, info: dict | None, last: bool = True) -> bool:
        if not self.active:
            return True
        if not entry and not self.book.manager.list_open():
            return True
        notices = []
        events = []
        async with self._lock:
            if self.app._closed or (not entry and now_ms() < self._retry_ms):
                return False
            if self.app.paper:
                await self.app.paper.before_market()
            try:
                ready, events = await self._synchronize(entry, info)
            except (MissingData, TimeoutError) as exc:
                now = now_ms()
                if not self._pending_ms:
                    log.warning("Futuros en espera de datos públicos (%s)", type(exc).__name__)
                ready = False
                if entry and last:
                    notices.append(f"⚠️ Sin entrada simulada en {entry}. Faltan datos válidos del perpetuo USDT.")
                if not entry or self.book.manager.list_open(entry):
                    self._retry_ms = now + 2000
                    self._pending_ms = self._pending_ms or now
                    self._remember_risk(now)
                    if not self._warned and now - self._pending_ms >= MINUTE:
                        self._warned = True
                        notices.append(
                            "⚠️ Futuros en pausa. Faltan marcas, límites de riesgo o tasas liquidadas de Bybit. Reintentando."
                        )
            else:
                if ready:
                    if self._warned:
                        notices.append("✅ Se recuperaron los datos de futuros.")
                    self._pending_ms = self._retry_ms = 0
                    self._warned = False
        if notices or events:
            # Llega aquí con el precio bloqueado. El envío no puede retrasar la siguiente salida.
            await self.app._tell("futuros", lambda: self._notify(events, notices))
        return ready

    async def _notify(self, events: list[dict], notices: list[str]) -> None:
        paper = self.app.paper
        if paper and paper.cid not in paper.tg.chat_ids:
            return
        funding = [e for e in events if e["type"] == "FUNDING"]
        if len(funding) > 5:
            total = math.fsum(e["funding"] for e in funding)
            notices.append(
                f"🏦 {len(funding)} pagos de financiación recuperados · {total:+.8f} USDT. Detalle en /exportar."
            )
        for event in events:
            sym = event["symbol"]
            side = event["side"].upper()
            at = datetime.fromtimestamp(event["effective_ms"] / 1000, UTC)
            if event["type"] == "FUNDING":
                if len(funding) <= 5:
                    notices.append(
                        f"🏦 {sym} {side} · {at:%d/%m %H:%M} UTC\n"
                        f"Financiación {event['funding']:+.8f} USDT · tasa {event['funding_rate']:+.6%}\n"
                        f"Cantidad {event['qty']:.10g} · marca {event['mark']:.10g}"
                    )
            elif event["type"] == "LIQ_PARTIAL":
                notices.append(
                    f"⚠️ Liquidación parcial de {sym} {side} · {at:%d/%m %H:%M} UTC\n"
                    f"Marca {event['mark']:.10g} · quedan {event['qty_remain']:.10g}"
                )
            else:
                if paper:
                    paper.tg.record_trade(paper.cid, event)
                notices.append(
                    f"🚨 Liquidación de {sym} {side} · {at:%d/%m %H:%M} UTC\n"
                    f"Marca {event['mark']:.10g} · quiebra estimada {event['exit']:.10g}\n"
                    f"Resultado neto {event['pnl_net']:+.8f} USDT"
                )
        if notices:
            notices.append(f"Saldo ficticio {self.app._paper_get_balance():,.4f} USDT")
            for offset in range(0, len(notices), 12):
                message = "🛡 Futuros simulados\n" + "\n\n".join(notices[offset : offset + 12])
                if paper:
                    await paper.alert(message)
                else:
                    await self.app.notifier.send_text(message)

    async def watch(self) -> None:
        """El reloj de financiación sigue funcionando aunque no se negocie o falte el socket."""
        while not self.app._closed:
            await asyncio.sleep(1)
            if self.active and self.book.manager.list_open():
                await self.sync()
