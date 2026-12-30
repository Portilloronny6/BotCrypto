"""Averigua qué pasó con una orden real sin confirmar o con una posición que se redujo fuera del bot.

Solo consulta. Nunca envía otra orden para comprobarlo.
"""

import asyncio
import logging
import math
import time
from typing import TYPE_CHECKING, Any

from bot.positions import exits
from bot.rest.executions import quote_fees, reduction

if TYPE_CHECKING:
    from bot.app import App

log = logging.getLogger(__name__)
FINAL = frozenset({"Filled", "PartiallyFilledCanceled", "Cancelled", "Rejected", "Deactivated"})
WAITS = (1.0, 2.0, 3.0, 5.0, 10.0, 20.0, 30.0, 60.0)
# Bybit puede tardar en listar una orden. Antes de este plazo, no encontrarla no demuestra nada.
MISSING_AFTER = 45.0
ALERT_AFTER = 300.0
# Una orden ajena puede llegar en varias ejecuciones. Se espera a la última para contarla una vez.
SETTLE = 1.0
RECHECK = 2.0
# Lecturas seguidas con el inventario intacto que descartan una reducción de la parte del bot.
INTACT_READS = 3
# Con la posición reducida, espera máxima a que Bybit publique las ejecuciones antes de estimar el precio.
ESTIMATE_AFTER = 30.0


class OrderRecovery:
    """Hasta resolver la orden, el símbolo no admite otra. Después la posición vuelve a gestionarse sola."""

    def __init__(self, app: "App"):
        self.app = app
        self._session: float | None = None

    @staticmethod
    def note(tracked: dict, action: str, qty: float, **known: Any) -> None:
        """Guarda lo necesario para reconocer la orden y terminar de contabilizarla."""
        now = time.monotonic()
        tracked["unsure"] = {
            "action": action,
            "qty": qty,
            "since": now,
            "next": now + WAITS[0],
            "tries": 0,
            "alerted": False,
            **known,
        }

    async def run(self) -> None:
        await self._run_unsure()
        await self._run_outside()

    async def _run_unsure(self) -> None:
        app = self.app
        for sym, tracked in list(app._x_lock.items()):
            pending = tracked.get("unsure")
            if not pending or time.monotonic() < pending["next"]:
                continue
            if app._closed or not app.cfg.execute_orders or not app.trader:
                return
            try:
                await app._complete(self._resolve(sym, tracked, pending))
            except Exception as exc:
                log.warning("Orden de %s todavía sin resolver (%s)", sym, type(exc).__name__)
            if tracked.get("unsure") is pending:
                pending["tries"] += 1
                pending["next"] = time.monotonic() + WAITS[min(pending["tries"], len(WAITS) - 1)]
                if not pending["alerted"] and time.monotonic() - pending["since"] >= ALERT_AFTER:
                    pending["alerted"] = True
                    await self._say(sym, f"⚠️ Sigo sin poder confirmar una orden de {sym}. Revisa la posición en Bybit.")

    def seen(self, row: dict) -> None:
        """Anota una ejecución contraria a la posición. Puede ser de una orden del bot que aún no tiene acuse."""
        tracked = self.app._x_lock.get(str(row.get("symbol") or "").upper())
        if not tracked or row.get("category", tracked["market"]) != tracked["market"]:
            return
        if row.get("side") != ("Sell" if tracked["side"] == "BUY" else "Buy"):
            return
        if self._keep(tracked, reduction(row, tracked["market"])):
            self.check(tracked)

    @staticmethod
    def _keep(tracked: dict, fill: dict | None) -> bool:
        fills = tracked.setdefault("fills", {})
        if fill is None or fill["id"] in fills or fill["id"] in tracked.get("booked", ()):
            return False
        fills[fill["id"]] = fill
        return True

    @staticmethod
    def check(tracked: dict, *, always: bool = False) -> None:
        """Pide comparar el inventario con Bybit. `always` lo hace aunque no se haya visto ninguna ejecución ajena."""
        now = time.monotonic()
        check = tracked.setdefault("check", {"always": False, "short_since": None})
        check.update(next=now + SETTLE, reads=0, always=check["always"] or always)

    @staticmethod
    def outside(tracked: dict | None) -> list[dict]:
        """Ejecuciones contrarias que no proceden de ninguna orden del bot, desde la más reciente."""
        fills = (tracked or {}).get("fills") or {}
        own = (tracked or {}).get("sent", ())
        return sorted((f for f in fills.values() if f["order_id"] not in own), key=lambda f: f["at"], reverse=True)

    @staticmethod
    def _forget(tracked: dict) -> None:
        """Lo ya contado o descartado no se vuelve a atribuir a otra reducción."""
        tracked.setdefault("booked", set()).update(tracked.pop("fills", {}))
        tracked.pop("check", None)

    def _spend(self, tracked: dict, used: dict[str, float]) -> None:
        """Descuenta lo contabilizado. Una ejecución que llegó durante la consulta sigue pendiente de contar."""
        for key, part in used.items():
            fill = tracked["fills"][key]
            left = round(fill["qty"] - part, 12)
            if left > 0:
                fill.update(qty=left, fee=None if fill["fee"] is None else fill["fee"] * left / fill["qty"])
            else:
                del tracked["fills"][key]
                tracked.setdefault("booked", set()).add(key)
        if self.outside(tracked):
            self.check(tracked)
        else:
            self._forget(tracked)

    def _reconnected(self) -> bool:
        """Bybit no repite las ejecuciones ocurridas durante un corte del canal privado."""
        worker = self.app._private_exec_worker
        if worker is None or not worker.is_connected() or worker.last_connect_at == self._session:
            return False
        self._session = worker.last_connect_at
        return True

    async def _run_outside(self) -> None:
        app = self.app
        if self._reconnected():
            for tracked in app._x_lock.values():
                self.check(tracked, always=True)
        for sym, tracked in list(app._x_lock.items()):
            check = tracked.get("check")
            if not check or "unsure" in tracked or time.monotonic() < check["next"]:
                continue
            if app._closed or not app.cfg.execute_orders or not app.trader:
                return
            check["next"] = time.monotonic() + RECHECK
            try:
                await app._complete(self._inspect(sym, tracked, check))
            except Exception as exc:
                check["next"] = time.monotonic() + 5 * RECHECK
                log.warning("No se pudo comprobar la posición de %s (%s)", sym, type(exc).__name__)

    async def _inspect(self, sym: str, tracked: dict, check: dict) -> None:
        """Contabiliza lo que falta en Bybit de la cantidad del bot, con el precio y la comisión reales."""
        app = self.app
        async with app._price_locks.setdefault(sym, asyncio.Lock()):
            async with app._order_locks.setdefault(sym, asyncio.Lock()):
                # Con el turno de órdenes no queda ninguna propia en camino. Las demás ejecuciones son ajenas.
                if app._x_lock.get(sym) is not tracked or tracked.get("check") is not check or "unsure" in tracked:
                    return
                if not check["always"] and not self.outside(tracked):
                    self._forget(tracked)
                    return
                missing = await self._missing(sym, tracked)
                if not missing:
                    check["short_since"] = None
                    check["reads"] += 1
                    if check["reads"] >= INTACT_READS:
                        self._forget(tracked)  # El usuario redujo una parte que no era del bot.
                    return
                fill = await self._evidence(sym, tracked, missing)
                if fill is None:
                    check["short_since"] = check["short_since"] or time.monotonic()
                    price = app.last_prices.get(sym)
                    if time.monotonic() - check["short_since"] < ESTIMATE_AFTER or not price:
                        return
                    fill = {"qty": missing, "price": price, "fee": None, "reason": "EXTERNAL_CLOSE"}
                notices = self._closed(sym, tracked, {"before": tracked["qty"]}, fill)
        log.warning("%s se redujo fuera del bot en %s a %s (%s)", sym, missing, fill["price"], fill["reason"])
        if not notices:
            # Sin registro automático de posiciones no hay un cierre que comunicar por la vía habitual.
            await self._say(sym, f"⚠️ {sym} se redujo fuera del bot en {missing:g} a {fill['price']:g}.")
        await app._deliver(sym, notices)

    async def _missing(self, sym: str, tracked: dict) -> float:
        """Parte de la cantidad del bot que ya no está en la cuenta."""
        trader = self.app.trader
        assert trader is not None
        held = await asyncio.to_thread(trader.still_held, sym, tracked["side"], tracked["qty"])
        return 0.0 if math.isclose(held, tracked["qty"]) else max(0.0, round(tracked["qty"] - held, 12))

    async def _evidence(self, sym: str, tracked: dict, qty: float) -> dict | None:
        """Precio medio, comisión y motivo de la cantidad reducida. None si faltan ejecuciones por conocer."""
        trader = self.app.trader
        assert trader is not None
        if fill := self._cover(tracked, qty):
            return fill
        rows = await asyncio.to_thread(trader.get_reductions, sym, tracked["side"], tracked.get("order_id"))
        for row in rows:
            fill = reduction(row, tracked["market"])
            # Si la entrada aún no aparece en la lista, esta llega hasta los cierres de operaciones anteriores.
            if fill and fill["at"] >= tracked.get("sent_ms", 0):
                self._keep(tracked, fill)
        return self._cover(tracked, qty)

    def _cover(self, tracked: dict, qty: float) -> dict | None:
        left, quote, fee = qty, 0.0, 0.0
        used: dict[str, float] = {}
        last = None
        for fill in self.outside(tracked):
            part = min(left, fill["qty"])
            if part <= 0:
                continue
            last = last or fill
            used[fill["id"]] = part
            quote += fill["price"] * part
            fee = None if fee is None or fill["fee"] is None else fee + fill["fee"] * part / fill["qty"]
            left = round(left - part, 12)
        if last is None or left > qty * 1e-9:
            return None
        known = {"at": last["at"], "reason": last["reason"], "used": used}
        return {"qty": qty, "price": quote / qty, "fee": fee, **known}

    async def explain(self, sym: str, tracked: dict) -> dict:
        """Ejecuciones que cerraron una posición que el bot ya encontró vacía. Quien llama tiene el turno de órdenes."""
        for delay in (0, 0.3, 0.7):
            await asyncio.sleep(delay)
            try:
                if fill := await self._evidence(sym, tracked, tracked["qty"]):
                    return fill
            except Exception as exc:
                log.warning("No se pudo leer el cierre externo de %s (%s)", sym, type(exc).__name__)
        return {}

    async def _say(self, sym: str, text: str) -> None:
        notifier = self.app.notifier
        await self.app._tell(sym, lambda: notifier.send_text(text))

    async def _resolve(self, sym: str, tracked: dict, pending: dict) -> None:
        app = self.app
        notices: list = []
        entry = None
        # Mismo orden que un precio, primero el bloqueo de precio y después el de órdenes.
        async with app._price_locks.setdefault(sym, asyncio.Lock()):
            async with app._order_locks.setdefault(sym, asyncio.Lock()):
                if app._x_lock.get(sym) is not tracked or tracked.get("unsure") is not pending:
                    return
                fill = pending.get("fill") or await self._lookup(sym, tracked, pending)
                if fill is None:
                    return
                if pending["action"] == "OPEN":
                    entry = self._opened(sym, tracked, pending, fill)
                else:
                    notices = self._closed(sym, tracked, pending, fill)
        if entry is not None:
            await self._announce(sym, tracked, entry)
        await app._deliver(sym, notices)

    async def _lookup(self, sym: str, tracked: dict, pending: dict) -> dict | None:
        """Devuelve la ejecución final, con cantidad cero si no hubo, o None si todavía no se sabe."""
        trader = self.app.trader
        assert trader is not None
        market, order_id = tracked["market"], pending.get("order_id")
        row = await asyncio.to_thread(trader.find_order, sym, market, order_id=order_id, link_id=pending.get("link_id"))
        if row:
            tracked.setdefault("sent", set()).add(row.get("orderId"))
            if row.get("orderStatus") not in FINAL:
                return None
            qty = float(row.get("cumExecQty") or 0)
            if qty == 0:
                return {"qty": 0.0}
            price = float(row.get("avgPrice") or 0)
            if not all(math.isfinite(v) and v > 0 for v in (qty, price)):
                return None
            fee, base = quote_fees(sym, price, row.get("cumFeeDetail") or {})
            return {"qty": qty, "price": price, "fee": fee, "base_fee": base, "order_id": row.get("orderId")}
        # Con acuse de Bybit la orden existe, aunque tarde en aparecer.
        if order_id or time.monotonic() - pending["since"] < MISSING_AFTER:
            return None
        if await self._untouched(sym, tracked, pending):
            return {"qty": 0.0}
        if pending["action"] == "OPEN":
            return None
        # La orden no llegó, pero otra redujo la posición. Suele ser el stop de Bybit durante un corte de red.
        missing = await self._missing(sym, tracked)
        return await self._evidence(sym, tracked, missing) if missing else None

    async def _untouched(self, sym: str, tracked: dict, pending: dict) -> bool:
        """Además de no encontrar la orden, el inventario debe seguir como antes de enviarla."""
        trader = self.app.trader
        assert trader is not None
        opening = pending["action"] == "OPEN"
        if tracked["market"] == "linear":
            legs = await asyncio.to_thread(trader.get_positions_map, sym)
            leg = legs["long" if tracked["side"] == "BUY" else "short"]
            size = leg["size"] if leg else 0.0
            return size == 0 if opening else size >= pending["before"] * (1 - 1e-9)
        if opening:
            return True
        return await asyncio.to_thread(trader.get_spot_available_base, sym) >= pending["before"] * 0.999

    def _opened(self, sym: str, tracked: dict, pending: dict, fill: dict) -> dict | None:
        app = self.app
        del tracked["unsure"]
        if not fill["qty"]:
            app._release_entry(sym)
            log.info("La entrada de %s no llegó a ejecutarse. El símbolo queda libre.", sym)
            return None
        details = {
            "category": tracked["market"],
            "symbol": sym,
            "side": tracked["side"],
            "action": "OPEN",
            "orderType": "Market",
            "order_id": fill.get("order_id") or pending.get("order_id"),
            "executed": True,
            "qty": fill["qty"],
            "price": fill["price"],
        }
        if pending.get("quote") is not None:
            details["quote_usdt"] = float(pending["quote"])
        if fill.get("fee") is not None:
            details["fee_open"] = fill["fee"]
        if tracked["market"] == "spot" and fill.get("base_fee"):
            details["base_fee"] = fill["base_fee"]
        app._accept_entry(tracked, details, pending["filters"], pending.get("quote"))
        return {**pending["signal"], "order": app._build_order_msg(details)}

    async def _announce(self, sym: str, tracked: dict, signal: dict) -> None:
        """Una entrada confirmada tarde se registra igual que las demás, con sus reglas de salida."""
        app, tf = self.app, tracked["interval"]
        app._set_symbol_entry_lock(sym, tracked["side"])
        if not app._resolve_subscribers(sym, tf):
            await self._say(sym, f"⚠️ Bybit confirmó tarde una entrada en {sym} y ya no hay un plan que la gestione.")
            return
        await app._notify_signal_to_users(
            sym, tf, signal, app._resolve_subscribers(sym, tf), app.strategies.get((sym, tf))
        )

    def _closed(self, sym: str, tracked: dict, pending: dict, fill: dict) -> list:
        app, tf = self.app, tracked["interval"]
        left = max(0.0, round(pending["before"] - fill["qty"], 12))
        if math.isclose(pending["before"], fill["qty"]):
            left = 0.0
        tracked.pop("unsure", None)
        if fill.get("used"):
            self._spend(tracked, fill["used"])
        elif fill.get("reason"):
            self._forget(tracked)
        notices: list = []
        for cid, manager in list(app.pm_by_user.items()):
            position = manager.get_open(sym, tf)
            if position is None or not position.meta.get("live"):
                continue
            meta = position.meta
            meta.pop("execution_unconfirmed", None)
            if not fill["qty"]:
                exits.settled(meta)  # La orden no existió. El siguiente precio puede repetir la salida.
            elif left > 0:
                label = "EXTERNO" if fill.get("reason") else pending.get("label") or "PARCIAL"
                event = manager.book_partial(
                    position, meta, label, fill["price"], fill["qty"], left, fee=fill.get("fee")
                )
                meta["qty"] = meta["qty_remain"] = left
                notices.append((cid, event))
            else:
                due = meta.pop("exit_due", None) or {}
                if fill.get("fee") is not None:
                    meta["fees_close"] = fill["fee"]
                at = (
                    max(int(fill["at"] // 1000), int(meta.get("entry_at") or 0)) if fill.get("at") else int(time.time())
                )
                closed = manager.close(sym, tf, exit_price=fill["price"], closed_at=at)
                if closed:
                    closed.update(due)
                    own = app._close_reason(closed["side"], due) if due else "TRAIL_STOP"
                    closed["reason"] = fill.get("reason") or own
                    app._set_reentry_guard(sym, tf, "BUY" if closed["side"] == "long" else "SELL")
                    notices.append((cid, closed))
        if left > 0:
            tracked.update(state="open", qty=left)
        else:
            app._release_entry(sym)
        return notices
