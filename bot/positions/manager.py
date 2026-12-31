import math
import time
from collections import deque
from decimal import Decimal

from bot.paper.margin import multiple
from bot.positions import exits
from bot.spot import is_spot_usdt, partial_sale

from .models import Position

type Counters = dict[str, int | float]
type SymbolStats = dict[str, dict[str, Counters]]
type TradeStats = dict[str, SymbolStats]


class PositionManager:
    """Registra posiciones activas y consolida estadísticas de resultados."""

    def __init__(self, *, history_limit: int = 0):
        """Inicializa contenedores de posiciones abiertas y métricas agregadas."""
        self.positions: dict[str, list[Position]] = {}
        # Estadísticas: {symbol: {tf: {side: {pos, neg, even}}}}
        # side ∈ {"long","short"}; tf es la temporalidad (p.ej. "1m")
        self.stats: TradeStats = {}
        self.recent_closes: deque[dict] = deque(maxlen=history_limit)

    def add(self, symbol: str, side: str, tp: float | None, sl: float | None, meta: dict | None = None) -> Position:
        """Crea y almacena una nueva posición abierta con metadatos opcionales."""
        p = Position(symbol=symbol.upper(), side=side, tp=tp, sl=sl, meta=meta if meta is not None else {})
        self.positions.setdefault(p.symbol, []).append(p)
        return p

    def has_open(self, symbol: str, interval: str) -> bool:
        """Determina si existe una posición abierta para el símbolo y timeframe dados."""
        symbol = symbol.upper()
        for p in self.positions.get(symbol, []):
            if p.open and (p.meta or {}).get("interval") == interval:
                return True
        return False

    def get_open(self, symbol: str, interval: str) -> Position | None:
        """Recupera la posición abierta asociada al par y timeframe solicitados."""
        symbol = symbol.upper()
        for p in self.positions.get(symbol, []):
            if p.open and (p.meta or {}).get("interval") == interval:
                return p
        return None

    def list_open(self, symbol: str | None = None) -> list[Position]:
        """Devuelve una lista de posiciones abiertas, opcionalmente filtradas por símbolo."""
        if symbol is not None:
            symbol = symbol.upper()
            return [p for p in self.positions.get(symbol, []) if p.open]
        # todas
        out: list[Position] = []
        for lst in self.positions.values():
            out.extend([p for p in lst if p.open])
        return out

    # Motor de TPs parciales y trailing. Devuelve eventos para actuar (parciales/close)
    def on_price(
        self,
        symbol: str,
        last: float,
        bid: float | None = None,
        ask: float | None = None,
        *,
        execution_enabled: bool | None = None,
    ) -> list[dict]:
        """Actualiza trailing, parciales y genera eventos según el último precio."""
        symbol = symbol.upper()
        events: list[dict] = []
        if not math.isfinite(last) or last <= 0:
            return events
        for p in list(self.positions.get(symbol, [])):
            if not p.open:
                continue
            start_event = len(events)
            meta = dict(p.meta or {})
            if exits.on_hold(meta):
                continue
            if execution_enabled is not None and bool(meta.get("live")) != execution_enabled:
                continue
            if meta.get("stop_hit"):
                events.append(self._stop_event(p, meta, last))
                continue
            if exits.is_momentum(meta):
                events.extend(self._follow_momentum(p, meta, last, bid if p.side == "long" else ask))
                continue
            side = p.side
            # Datos base
            try:
                entry = float((meta or {}).get("entry") or 0.0)
            except Exception:
                entry = 0.0
            if entry <= 0:
                continue
            try:
                qty_init = float(meta.get("qty_init") or meta.get("qty") or 0.0)
            except Exception:
                qty_init = 0.0
            # Si no conocemos qty, igual podemos notificar, pero no ejecutaremos parciales reales
            qty_remain = float((meta or {}).get("qty_remain", qty_init if qty_init > 0 else 0.0))
            market = str((meta or {}).get("category") or "spot").lower()
            # Config por posición (permitir overrides por meta; si no, defaults razonables)
            tp1_pct = float((meta or {}).get("tp1_pct") or (meta or {}).get("TP1_PCT") or 0.02)
            tp2_pct = float((meta or {}).get("tp2_pct") or (meta or {}).get("TP2_PCT") or 0.05)
            tp1_frac = float(meta.get("tp1_frac", 0.5))
            tp2_frac = float(meta.get("tp2_frac", 0.25))
            trailing_type = str((meta or {}).get("trailing_type") or "percent").lower()
            trail_pct = float((meta or {}).get("trail_pct") or 0.015)
            chand_k = float((meta or {}).get("chandelier_k") or 3.0)
            atr_entry = None
            # Importante: los umbrales de TP/Trailing se calculan sobre el cambio de precio base.
            # No ajustar por leverage aquí; el leverage sólo es para presentación (por ejemplo, en Telegram).
            # Mantener tp1_pct, tp2_pct y trail_pct como porcentajes base relativos al precio de entrada.
            try:
                atr_entry = float((meta or {}).get("atr") or (meta or {}).get("atr_entry") or 0.0) or None
            except Exception:
                atr_entry = None
            # Estados
            tp1_done = bool((meta or {}).get("tp1_done", False))
            tp2_done = bool((meta or {}).get("tp2_done", False))
            peak = float((meta or {}).get("peak", entry))  # para long
            trough = float((meta or {}).get("trough", entry))  # para short
            # Calcular retorno relativo
            ret = (last - entry) / entry if entry > 0 else 0.0
            # Si un salto alcanza los dos objetivos, cada uno toma su fracción del tamaño inicial.
            progress = ret if side == "long" else -ret
            targets = []
            if not tp1_done and progress >= tp1_pct:
                tp1_done = True
                targets.append(("TP1", tp1_frac))
            if tp1_done and not tp2_done and progress >= tp2_pct:
                tp2_done = True
                targets.append(("TP2", tp2_frac))
            for label, fraction in targets:
                qty = min(qty_remain, qty_init * fraction) if qty_init > 0 else 0.0
                if fraction <= 0 or (qty_init > 0 and qty <= 0):
                    continue
                if qty_init > 0 and is_spot_usdt(market, symbol):
                    sale = partial_sale(meta.get("spot_lot") or {}, qty_init, qty_remain, fraction, last, entry)
                    if sale is None:
                        # El objetivo se alcanzó y activa el seguimiento. No se
                        # registra una venta, una comisión ni una ganancia ficticia.
                        meta[f"{label.lower()}_held"] = True
                        continue
                    qty, qty_remain = sale
                elif market == "linear" and meta.get("qty_step"):
                    # Reducir solo lotes negociables. Un TP no puede crear polvo ni liberar margen inexistente.
                    step = float(meta["qty_step"])
                    minimum = float(meta.get("min_qty") or 0)
                    if qty < qty_remain and not math.isclose(qty, qty_remain):
                        qty = multiple(Decimal(str(qty_init)) * Decimal(str(fraction)), step)
                    else:
                        qty = qty_remain
                    rest = qty_remain - qty
                    if qty <= 0 or qty < minimum or 0 < rest < minimum and not math.isclose(rest, minimum):
                        # Bybit rechazaría la orden. El tramo sigue abierto con el trailing activo.
                        meta[f"{label.lower()}_held"] = True
                        continue
                    qty_remain = float(Decimal(str(qty_remain)) - Decimal(str(qty)))
                else:
                    qty_remain = max(0.0, qty_remain - qty)
                events.append(self.book_partial(p, meta, label, last, qty, qty_remain))

            # 2) Actualizar picos para trailing y calcular stop según régimen solicitado
            had_tp1 = bool((meta or {}).get("tp1_done", False))
            try:
                prev_trail = float(meta["trail_stop"]) if meta.get("trail_stop") is not None else None
            except Exception:
                prev_trail = None
            try:
                ema55_entry = float((meta or {}).get("ema55_entry") or 0.0) or None
            except Exception:
                ema55_entry = None
            try:
                be_level = float((meta or {}).get("be_level") or 0.0) or None
            except Exception:
                be_level = None

            if side == "long":
                if last > peak:
                    peak = last
                # Leer parámetros configurables desde meta (con defaults)
                try:
                    ema_pre = float((meta or {}).get("ema55_pre_tp1_pct", 0.005))
                except Exception:
                    ema_pre = 0.005
                try:
                    be_off = float((meta or {}).get("be_offset_pct", 0.002))
                except Exception:
                    be_off = 0.002
                try:
                    clamp_pre = float((meta or {}).get("entry_clamp_pre_tp1_pct", 0.0005))
                except Exception:
                    clamp_pre = 0.0005
                trail_stop = None
                reached_tp1 = bool(tp1_done or had_tp1)
                # Pre-TP1: TSL fijo desde EMA55 - ema_pre
                if (not had_tp1) and (not tp1_done) and (ema55_entry is not None):
                    trail_stop = float(ema55_entry) * (1.0 - float(ema_pre))
                else:
                    # Post-TP1 (o sin ema55 disponible): usar trailing por % y anclar a BE
                    be_lvl = (
                        float(entry) * (1.0 + float(be_off))
                        if tp1_done
                        else (be_level if be_level is not None else None)
                    )
                    if trailing_type == "percent":
                        trail_stop = peak * (1.0 - float(trail_pct))
                    elif trailing_type == "chandelier" and atr_entry is not None and atr_entry > 0:
                        trail_stop = peak - float(chand_k) * float(atr_entry)
                    # Clamp al BE para no aflojar
                    if be_lvl is not None:
                        trail_stop = max(float(trail_stop), float(be_lvl)) if trail_stop is not None else float(be_lvl)
                    # Si acabamos de alcanzar TP1, forzar BE exacto
                    if (not had_tp1) and tp1_done:
                        trail_stop = float(entry) * (1.0 + float(be_off))
                # Clamp de seguridad pre-TP1: nunca permitir trail por encima de la entrada (margen configurable)
                try:
                    if (not had_tp1) and (not tp1_done) and (trail_stop is not None):
                        trail_stop = min(float(trail_stop), float(entry) * (1.0 - float(clamp_pre)))
                except Exception:
                    pass
                # Evaluar STOP/UPDATE
                if trail_stop is not None:
                    # Usar BID para evaluar stop en LONG cuando esté disponible (evita prints del last)
                    cmp_price = float(bid) if (bid is not None) else float(last)
                    spot_pre_tp1 = (market != "linear") and (not reached_tp1)
                    # STOP
                    if (not spot_pre_tp1) and cmp_price <= trail_stop:
                        ev = {
                            "symbol": p.symbol,
                            "type": "TRAIL_STOP",
                            "side": side,
                            "price": float(last),
                            "qty": float(qty_remain),
                            "qty_remain": 0.0,
                            "market": market,
                            "meta": meta,
                        }
                        events.append(ev)
                    else:
                        eps = 1e-9
                        if prev_trail is not None and (trail_stop - prev_trail) > eps:
                            # Si justo se alcanzó TP1, marcar BE
                            if (not had_tp1) and tp1_done:
                                try:
                                    meta = dict(meta)
                                    meta["be_locked"] = True
                                    try:
                                        be_off = float((meta or {}).get("be_offset_pct", 0.002))
                                    except Exception:
                                        be_off = 0.002
                                    meta["be_level"] = float(entry) * (1.0 + float(be_off))
                                except Exception:
                                    pass
                            # timestamp
                            try:
                                meta = dict(meta)
                                meta["trail_updated_at"] = int(time.time())
                            except Exception:
                                pass
                            evu = {
                                "symbol": p.symbol,
                                "type": "TRAIL_UPDATE",
                                "side": side,
                                "price": float(last),
                                "trail": float(trail_stop),
                                "prev_trail": float(prev_trail),
                                "market": market,
                                "meta": meta,
                            }
                            events.append(evu)
            else:  # short
                if last < trough:
                    trough = last
                # Leer parámetros configurables desde meta (con defaults)
                try:
                    ema_pre = float((meta or {}).get("ema55_pre_tp1_pct", 0.005))
                except Exception:
                    ema_pre = 0.005
                try:
                    be_off = float((meta or {}).get("be_offset_pct", 0.002))
                except Exception:
                    be_off = 0.002
                try:
                    clamp_pre = float((meta or {}).get("entry_clamp_pre_tp1_pct", 0.0005))
                except Exception:
                    clamp_pre = 0.0005
                trail_stop = None
                reached_tp1 = bool(tp1_done or had_tp1)
                if (not had_tp1) and (not tp1_done) and (ema55_entry is not None):
                    # Pre-TP1: TSL fijo desde EMA55 + ema_pre
                    trail_stop = float(ema55_entry) * (1.0 + float(ema_pre))
                else:
                    # Post-TP1: trailing % anclado a BE (no aflojar por encima de BE)
                    be_lvl = (
                        float(entry) * (1.0 - float(be_off))
                        if tp1_done
                        else (be_level if be_level is not None else None)
                    )
                    if trailing_type == "percent":
                        trail_stop = trough * (1.0 + float(trail_pct))
                    elif trailing_type == "chandelier" and atr_entry is not None and atr_entry > 0:
                        trail_stop = trough + float(chand_k) * float(atr_entry)
                    # Para short, no permitir aflojar por encima de BE; mantener el mínimo con BE
                    if be_lvl is not None:
                        trail_stop = min(float(trail_stop), float(be_lvl)) if trail_stop is not None else float(be_lvl)
                    # Si acabamos de alcanzar TP1, forzar BE exacto
                    if (not had_tp1) and tp1_done:
                        trail_stop = float(entry) * (1.0 - float(be_off))
                # Clamp de seguridad pre-TP1: nunca permitir trail por debajo de la entrada (margen configurable)
                try:
                    if (not had_tp1) and (not tp1_done) and (trail_stop is not None):
                        trail_stop = max(float(trail_stop), float(entry) * (1.0 + float(clamp_pre)))
                except Exception:
                    pass
                if trail_stop is not None:
                    # Usar ASK para evaluar stop en SHORT cuando esté disponible
                    cmp_price = float(ask) if (ask is not None) else float(last)
                    spot_pre_tp1 = (market != "linear") and (not reached_tp1)
                    if (not spot_pre_tp1) and cmp_price >= trail_stop:
                        ev = {
                            "symbol": p.symbol,
                            "type": "TRAIL_STOP",
                            "side": side,
                            "price": float(last),
                            "qty": float(qty_remain),
                            "qty_remain": 0.0,
                            "market": market,
                            "meta": meta,
                        }
                        events.append(ev)
                    else:
                        eps = 1e-9
                        if prev_trail is not None and (prev_trail - trail_stop) > eps:
                            # Si justo se alcanzó TP1, marcar BE
                            if (not had_tp1) and tp1_done:
                                try:
                                    meta = dict(meta)
                                    meta["be_locked"] = True
                                    try:
                                        be_off = float((meta or {}).get("be_offset_pct", 0.002))
                                    except Exception:
                                        be_off = 0.002
                                    meta["be_level"] = float(entry) * (1.0 - float(be_off))
                                except Exception:
                                    pass
                            try:
                                meta = dict(meta)
                                meta["trail_updated_at"] = int(time.time())
                            except Exception:
                                pass
                            evu = {
                                "symbol": p.symbol,
                                "type": "TRAIL_UPDATE",
                                "side": side,
                                "price": float(last),
                                "trail": float(trail_stop),
                                "prev_trail": float(prev_trail),
                                "market": market,
                                "meta": meta,
                            }
                            events.append(evu)

            # Si se cruzó TP1 en este tick y aún no marcamos BE, establecer flags BE
            if (not had_tp1) and tp1_done:
                try:
                    try:
                        be_off = float((meta or {}).get("be_offset_pct", 0.002))
                    except Exception:
                        be_off = 0.002
                    if side == "long":
                        be_val = float(entry) * (1.0 + float(be_off))
                    else:
                        be_val = float(entry) * (1.0 - float(be_off))
                    meta = dict(meta)
                    meta["be_locked"] = True
                    meta["be_level"] = float(be_val)
                except Exception:
                    pass

            # Persistir estado en meta
            meta = dict(meta)
            meta["tp1_done"] = tp1_done
            meta["tp2_done"] = tp2_done
            meta["peak"] = peak
            meta["trough"] = trough
            if trail_stop is not None:
                meta["trail_stop"] = float(trail_stop)
            if qty_init > 0:
                meta["qty_init"] = qty_init
                meta["qty_remain"] = qty_remain
                # Mantener qty alineada al remanente para cálculos de fees/pnl en cierre
                meta["qty"] = qty_remain
            p.meta = meta
            # No sobrescribir los eventos de otra temporalidad del mismo símbolo.
            for event in events[start_event:]:
                event["meta"] = meta
                event["reference"] = p.reference
        return events

    def _follow_momentum(self, p: Position, meta: dict, last: float, quote: float | None) -> list[dict]:
        """Salida sin objetivos parciales. El stop protege desde la entrada, también en spot."""
        previous = meta.get("trail_stop")
        stop = exits.advance(meta, p.side, last)
        if stop != previous:
            meta["trail_updated_at"] = int(time.time())
        p.meta = meta
        price = quote if quote is not None else last
        if price > stop if p.side == "long" else price < stop:
            return []
        return [self._stop_event(p, meta, last)]

    @staticmethod
    def _stop_event(p: Position, meta: dict, last: float) -> dict:
        """Cierre de lo que queda. También repite un stop ya tocado cuya orden no llegó a completarse."""
        p.meta = meta
        return {
            "symbol": p.symbol,
            "reference": p.reference,
            "type": "TRAIL_STOP",
            "side": p.side,
            "price": float(last),
            "qty": float(meta.get("qty_remain") or meta.get("qty") or 0),
            "qty_remain": 0.0,
            "market": str(meta.get("category") or "spot").lower(),
            "meta": meta,
        }

    @staticmethod
    def book_partial(
        p: Position, meta: dict, label: str, price: float, qty: float, remaining: float, fee: float | None = None
    ) -> dict:
        """Contabiliza un único tramo, tanto para un objetivo como para una reducción forzosa."""
        entry = float(meta["entry"])
        gross = (price - entry) * qty * (1 if p.side == "long" else -1)
        rate = max(0.0, float(meta.get("fee_rate") or 0.0))
        opening, closing = entry * qty * rate, price * qty * rate if fee is None else float(fee)
        for key, amount in (
            ("partial_pnl_bruto", gross),
            ("partial_fees_open", opening),
            ("partial_fees_close", closing),
            ("partial_fees_total", opening + closing),
            ("partial_qty_filled", qty),
        ):
            meta[key] = float(meta.get(key) or 0.0) + amount
        meta["partial_count"] = int(meta.get("partial_count") or 0) + int(qty > 0)
        if meta.get("extra_margin") and qty > 0:
            meta["extra_margin"] *= remaining / (qty + remaining)
        return {
            "symbol": p.symbol,
            "reference": p.reference,
            "type": "LIQ_PARTIAL" if label == "LIQ_PARTIAL" else "TP_PARTIAL",
            "side": p.side,
            "label": label,
            "price": price,
            "qty": qty,
            "qty_remain": remaining,
            "market": str(meta.get("category") or "spot").lower(),
            "meta": meta,
            "pnl_part_bruto": gross,
            "fees_part_open": opening,
            "fees_part_close": closing,
            "fees_part_total": opening + closing,
        }

    @staticmethod
    def reconcile_partial(ev: dict) -> None:
        """Ajusta el parcial proyectado al tamaño y precio realmente ejecutados."""
        meta = ev["meta"]
        order = ev.get("order") or {}
        qty = float(order.get("qty") or 0) if order.get("executed") else 0.0
        price = float(order.get("price") or ev["price"])
        entry = float(meta["entry"])
        rate = float(meta.get("fee_rate") or 0)
        difference = ev["qty"] - qty
        meta["qty_remain"] = meta["qty"] = max(0.0, meta["qty_remain"] + difference)
        meta["partial_qty_filled"] -= difference
        if not qty and ev["qty"] > 0:
            meta["partial_count"] -= 1
        gross = (price - entry) * qty * (1 if ev["side"] == "long" else -1)
        opening = entry * qty * rate
        closing = float(order["fee_close"]) if order.get("fee_close") is not None else price * qty * rate
        for key, event_key, actual in (
            ("partial_pnl_bruto", "pnl_part_bruto", gross),
            ("partial_fees_open", "fees_part_open", opening),
            ("partial_fees_close", "fees_part_close", closing),
            ("partial_fees_total", "fees_part_total", opening + closing),
        ):
            meta[key] += actual - ev[event_key]
            ev[event_key] = actual
        ev.update(qty=qty, price=price, qty_remain=order.get("remaining", ev["qty_remain"] + difference))

    def close(self, symbol: str, interval: str, exit_price: float, closed_at: int | None = None) -> dict | None:
        """Cierra la posición abierta para symbol+interval y retorna evento de cierre.

        Calcula PnL bruto y neto (descontando comisiones estimadas) y clasifica el resultado.
        Comisiones = (entry*qty + exit*qty) * fee_rate. Si falta qty o fee_rate, se asume 0.
        """
        symbol = symbol.upper()
        p = self.get_open(symbol, interval)
        if not p:
            return None
        p.open = False
        meta = p.meta or {}
        entry = float(meta.get("entry") or 0.0)
        side = p.side
        # PnL bruto por unidad (precio)
        if side == "long":
            pnl_bruto = float(exit_price) - entry
        else:
            pnl_bruto = entry - float(exit_price)
        # El remanente cero es válido cuando los parciales cubrieron el 100%.
        qty_init = float(meta.get("qty_init") or meta.get("qty") or 0)
        qty_effective = float(meta.get("qty_remain", meta.get("qty", qty_init)) or 0)
        qty_remain_before = qty_effective
        offline = qty_effective <= 0 and qty_init <= 0
        if offline:
            qty_effective = 1.0
        try:
            fee_rate = float((meta or {}).get("fee_rate") or 0.0)
        except Exception:
            fee_rate = 0.0
        if offline:
            fee_rate = 0.0
        # Preferir tarifas reales si ya están en meta (acumuladas por WS) y son > 0
        real_fee_open = 0.0
        real_fee_close = 0.0
        try:
            rfo = (meta or {}).get("fees_open")
            if rfo is not None:
                real_fee_open = float(rfo)
        except Exception:
            real_fee_open = 0.0
        try:
            rfc = (meta or {}).get("fees_close")
            if rfc is not None:
                real_fee_close = float(rfc)
        except Exception:
            real_fee_close = 0.0
        est_open = float(entry * qty_effective * fee_rate) if (qty_effective > 0 and fee_rate > 0) else 0.0
        est_close = float(float(exit_price) * qty_effective * fee_rate) if (qty_effective > 0 and fee_rate > 0) else 0.0
        # La comisión real de apertura ya incluye la cantidad inicial completa.
        fee_open = (
            real_fee_open if meta.get("fees_open") is not None else est_open + float(meta.get("partial_fees_open") or 0)
        )
        fee_close = (real_fee_close if meta.get("fees_close") is not None else est_close) + float(
            meta.get("partial_fees_close") or 0
        )
        fees_total = float(fee_open + fee_close)
        # PnL bruto del último tramo (qty remanente)
        pnl_total_bruto = float(pnl_bruto * qty_effective)
        # Sumar PnL ya realizado en parciales si existe
        partial_pnl_bruto = 0.0
        try:
            ppb = (meta or {}).get("partial_pnl_bruto")
            if ppb is not None:
                partial_pnl_bruto = float(ppb)
        except Exception:
            partial_pnl_bruto = 0.0
        pnl_bruto_acumulado = float(pnl_total_bruto + partial_pnl_bruto)
        pnl_ex_fees = float(pnl_bruto_acumulado - fees_total)
        # Funding firmado según el flujo recibido de Bybit.
        funding = 0.0
        try:
            f = (meta or {}).get("funding_usdt")
            if f is not None:
                funding = float(f)
        except Exception:
            funding = 0.0
        # PnL neto final incluyendo funding (change ≈ cashFlow + funding - fee)
        pnl_neto = float(pnl_ex_fees + funding)
        # actualizar estadísticas por símbolo/TF/lado (acumular neto para "número real")
        tf = str((meta or {}).get("interval") or interval or "ALL")
        side_key = "long" if side == "long" else "short"
        bucket = (
            self.stats.setdefault(symbol, {})
            .setdefault(tf, {})
            .setdefault(side_key, {"pos": 0, "neg": 0, "even": 0, "pnl": 0.0})
        )
        # Clasificar por PnL NETO final (con funding). Usa un epsilon para valores casi cero.
        eps = 1e-9
        if pnl_neto > eps:
            bucket["pos"] += 1
            outcome = "POS"
        elif pnl_neto < -eps:
            bucket["neg"] += 1
            outcome = "NEG"
        else:
            bucket["even"] += 1
            outcome = "EVEN"
        # acumular PnL NETO total por símbolo/TF/lado
        try:
            bucket["pnl"] = float(bucket.get("pnl", 0.0)) + float(pnl_neto)
        except Exception:
            # fallback por si valores corruptos
            bucket["pnl"] = float(pnl_neto)
        # actualizar meta con info de fees/funding y cantidades
        meta = dict(meta)
        if closed_at is not None:
            meta["exit_at"] = closed_at
        # mantener en meta las elegidas (reales si había)
        meta["fees_open"] = round(fee_open, 8)
        meta["fees_close"] = round(fee_close, 8)
        meta["fees_total"] = round(fees_total, 8)
        # Replicar funding aplicado en meta para auditoría
        if "funding_usdt" not in meta:
            meta["funding_usdt"] = round(funding, 8)
        if offline:
            meta["offline"] = True
        # Actualizar cantidades para reflejar el cierre total
        try:
            meta["qty_closed"] = float(qty_effective)
            meta["qty"] = float(qty_effective)
            meta["qty_remain_before"] = float(qty_remain_before)
            meta["qty_remain"] = 0.0
        except Exception:
            pass
        # evento de salida
        event = {
            "symbol": symbol,
            "reference": p.reference,
            "type": "CLOSE",
            "side": side,
            "entry": round(entry, 8),
            "exit": float(exit_price),
            # Conservamos pnl (bruto) para compatibilidad y añadimos pnl_net final
            "pnl": round(pnl_total_bruto, 6),
            "pnl_net": round(pnl_neto, 8 if "entry_at_ms" in meta else 6),
            "fees": round(fees_total, 8),
            "funding": round(funding, 8),
            "outcome": outcome,
            "qty": float(qty_effective),
            "qty_closed": float(qty_effective),
            "meta": meta,
        }
        if offline:
            event["offline"] = True
        p.meta = meta
        # El historial se consulta por separado. El ticker solo necesita posiciones activas.
        self.positions[symbol].remove(p)
        if not self.positions[symbol]:
            del self.positions[symbol]
        self.recent_closes.appendleft(event)
        return event

    def get_stats(self, symbol: str | None = None) -> TradeStats:
        """Devuelve estadísticas de Pos/Neg/Even por símbolo, TF y lado.

        Estructura: {symbol: {tf: {side: {pos,neg,even}}}}
        - side ∈ {"long","short"}
        """

        def _safe_bucket(d: SymbolStats) -> SymbolStats:
            """Limpia estructuras anidadas convirtiendo valores a tipos numéricos estándar."""
            out: SymbolStats = {}
            for tf, sides in (d or {}).items():
                tf_dict: dict[str, Counters] = {}
                if isinstance(sides, dict):
                    for side, vals in sides.items():
                        if not isinstance(vals, dict):
                            continue
                        tf_dict[side] = {
                            "pos": int(vals.get("pos", 0)),
                            "neg": int(vals.get("neg", 0)),
                            "even": int(vals.get("even", 0)),
                            "pnl": float(vals.get("pnl", 0.0)),
                        }
                out[str(tf)] = tf_dict
            return out

        if symbol is not None:
            sym = symbol.upper()
            return {sym: _safe_bucket(self.stats.get(sym, {}))}
        return {s: _safe_bucket(v) for s, v in self.stats.items()}
