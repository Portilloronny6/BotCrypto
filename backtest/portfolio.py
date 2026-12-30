"""Libro temporal de operaciones, flujos de caja y capital a mercado en USDT."""

import json
from dataclasses import dataclass
from decimal import Decimal

import numpy as np
from numba import njit

from bot.spot import entry_usdt, partial_sale

from .execution import DIR, ENTER, EXIT, GAP, LAST, LIQUIDATION, OPEN, P1, P2, PRICE, RAW, T1, T2, TREND, WHY, WIDTH
from .spec import CACHE, DATA, DAY, INITIAL, Q1, Q2, SIZE, START, SYMBOLS

SYMBOL = WIDTH
STAKE, BEFORE, FEES, SLIPPAGE, FUND, NET, TURNOVER, INVALID, SMALL_TP, FINAL_FILL, PART1, PART2 = range(12)
SMALL_OPEN = 12
METRICS = 13


class InsufficientSpotCash(ValueError):
    """Requiere repetir los filtros sin bloquear el par de una operación no financiada."""


@dataclass
class Market:
    closes: np.ndarray
    calendar: np.ndarray
    offsets: np.ndarray
    filters: np.ndarray
    lots: tuple[dict, ...] = ()
    start: int = START  # Inicio UTC de la primera columna de cierres diarios.


def read_market(market, symbols=SYMBOLS):
    instruments = json.loads((DATA / f"instruments-{market}.json").read_text())
    closes = []
    events = []
    filters = []
    offsets = [0]
    for s in symbols:
        with np.load(CACHE / market / s / "valuation.npz", allow_pickle=False) as pack:
            closes.append(pack["closes"])
            f = pack["funding"][:, [0, 3]]
            offsets.append(offsets[-1] + len(f))
            events.append(f)
        lot = instruments[s]["lotSizeFilter"]
        filters.append(
            [
                float(lot.get("minOrderAmt") or lot.get("minNotionalValue") or 0),
                float(lot.get("basePrecision") or lot.get("qtyStep") or 0),
                float(lot.get("minOrderQty") or 0),
            ]
        )
    return Market(
        np.asarray(closes),
        np.ascontiguousarray(np.concatenate(events)),
        np.asarray(offsets),
        np.asarray(filters),
        tuple(instruments[s]["lotSizeFilter"] for s in symbols),
    )


def spot_allocation(trades, market, commission, slip, size):
    """Dimensiona al abrir y decide los parciales solo al cruzar el objetivo.

    El precio decide cuándo se activa el seguimiento aun si no se puede vender.
    La cuenta posterior reconstruye de nuevo cada flujo y verifica el saldo.
    """
    slots = np.zeros((len(trades), 3))
    if not len(trades):
        return slots, INITIAL
    if (trades[:, DIR] != 1).any() or not market.lots:
        raise ValueError("Se requieren compras spot y filtros de instrumento")
    keys = []
    ids = []
    for column, phase in ((ENTER, 2), (T1, 3), (T2, 4), (EXIT, 5)):
        valid = trades[:, column] >= 0
        if column == EXIT:
            valid &= trades[:, WHY] != OPEN
        selected = np.flatnonzero(valid)
        ids.append(selected)
        k = trades[selected, column].astype(np.int64) * 10 + phase
        if column == EXIT:
            k[np.isin(trades[selected, WHY], [TREND, GAP])] -= 4
        keys.append(k)
    keys = np.concatenate(keys)
    ids = np.concatenate(ids)
    # Las entradas y parciales coincidentes conservan el orden de los símbolos.
    seq = np.argsort(keys, kind="stable")
    balance = INITIAL
    committed = 0.0
    size_d = Decimal(str(size))
    remaining = np.zeros(len(trades))
    for ix in seq:
        i = ids[ix]
        row = trades[i]
        phase = int(keys[ix] % 10)
        lot = market.lots[int(row[SYMBOL])]
        entry = float(row[PRICE])
        if phase == 2:
            amount = entry_usdt(Decimal(str(balance)) * size_d, lot)
            if float(amount) > balance - committed + 1e-9:
                raise InsufficientSpotCash("Efectivo libre por debajo del importe de la compra")
            slots[i, 0] = float(amount)
            committed += float(amount)
            remaining[i] = float(amount / Decimal(str(entry)))
            continue
        qty = slots[i, 0] / entry
        if phase in (3, 4):
            price = float(row[P1 if phase == 3 else P2])
            sale = partial_sale(lot, float(qty), float(remaining[i]), Q1 if phase == 3 else Q2, price, entry)
            if sale is None:
                continue
            sold, remaining[i] = sale
            slots[i, phase - 2] = sold / qty
        else:
            sold = remaining[i]
            price = float(row[LAST])
        fill = price * (1 - slip)
        committed -= sold * entry
        balance += sold * (fill - entry - commission * (entry + fill))
    return slots, float(balance)


@njit(cache=True)
def _prepare(trades, calendar, offsets, commission, slip, funding, allocation):
    # Cada cartera procesa todos los eventos de todos los símbolos con un único reloj.
    # No se superponen dos operaciones del mismo par. Se visita cada pago como máximo una vez.
    n = len(trades)
    cap = n * 4 + len(calendar)
    keys = np.empty(cap, np.int64)
    ids = np.empty(cap, np.int64)
    cash = np.empty(cap)
    profits = np.zeros((n, METRICS))
    k = 0
    for i in range(n):
        trade = trades[i]
        m = profits[i]
        si = int(trade[SYMBOL])
        side = trade[DIR]
        opened = int(trade[ENTER])
        closed = int(trade[EXIT])
        entry = trade[PRICE]
        m[PART1] = allocation[i, 1] if len(allocation) else (Q1 if trade[T1] >= 0 else 0.0)
        m[PART2] = allocation[i, 2] if len(allocation) else (Q2 if trade[T2] >= 0 else 0.0)
        if len(allocation):
            m[STAKE] = allocation[i, 0]
        keys[k] = opened * 10 + 2
        ids[k] = i
        cash[k] = 0
        k += 1
        if funding:
            ix = offsets[si]
            last_idx = offsets[si + 1]
            ix += np.searchsorted(calendar[ix:last_idx, 0], opened, side="right")
            while ix < last_idx and calendar[ix, 0] <= closed:
                t = int(calendar[ix, 0])
                # Un parcial ejecutado dentro del minuto de liquidación aún paga financiación.
                remaining = 1.0 - m[PART1] * (0 <= trade[T1] < t) - m[PART2] * (0 <= trade[T2] < t)
                cost = -side * remaining * calendar[ix, 1] / entry
                m[FUND] += cost
                keys[k] = t * 10
                ids[k] = i
                cash[k] = cost
                k += 1
                ix += 1
        remaining = 1.0
        for leg in range(3):
            if leg == 0 or leg == 1:
                if trade[T1 if leg == 0 else T2] < 0:
                    continue
                q = m[PART1] if leg == 0 else m[PART2]
                if not q:
                    continue
                t = int(trade[T1 if leg == 0 else T2])
                price = trade[P1 if leg == 0 else P2]
                remaining -= q
                phase = 3 + leg
            else:
                q = remaining
                t = closed
                price = trade[LAST]
                phase = 1 if trade[WHY] == TREND or trade[WHY] == GAP else 5
            fill = price if leg == 2 and trade[WHY] == LIQUIDATION else price * (1 - side * slip)
            fee = commission * q * (1 + fill / entry)
            m[BEFORE] += q * side * (price - trade[RAW]) / entry
            m[FEES] += fee
            m[SLIPPAGE] += q * side * ((entry - trade[RAW]) + (price - fill)) / entry
            m[TURNOVER] += q * (1 + fill / entry)
            m[FINAL_FILL] = fill
            if leg == 2 and trade[WHY] == OPEN:
                continue
            keys[k] = t * 10 + phase
            ids[k] = i
            cash[k] = q * side * (fill / entry - 1) - fee
            k += 1
        m[NET] = m[BEFORE] - m[FEES] - m[SLIPPAGE] + m[FUND]
    return keys[:k], ids[:k], cash[:k], profits


@njit(cache=True)
def _settle(trades, keys, indices, ids, cash, metrics, start, days, size, leverage):
    balance = INITIAL
    # Guardar el saldo directamente evita cancelar el depósito contra una pérdida
    # casi total en el estrés de alta rotación con apalancamiento.
    realized = np.empty(days)
    current = 0
    active = 0
    peak = 0
    active_minutes = 0
    prior = start
    for k in indices:
        index = ids[k]
        phase = keys[k] % 10
        t = keys[k] // 10
        day = (t - start) // DAY
        while current < day:
            realized[current] = balance
            current += 1
        if active > 0:
            active_minutes += t - prior
        prior = t
        if phase == 2:
            if not metrics[index, STAKE]:
                metrics[index, STAKE] = balance * size * leverage
            active += 1
            peak = max(peak, active)
        else:
            if phase == 1 or phase == 5:
                active -= 1
            delta = cash[k] * metrics[index, STAKE]
            balance += delta
            if balance <= 0 or active < 0:
                raise ValueError("Saldo agotado o cronología inválida")
    realized[current:] = balance
    if active > 0:
        active_minutes += start + days * DAY - prior
    return realized, peak, active_minutes


@njit(cache=True)
def _feasible(qty, price, lot):
    nominal, step, threshold = lot
    rounded = np.floor(qty / step + 1e-10) * step if step else qty
    return rounded >= threshold and rounded * price + 1e-10 >= nominal


@njit(cache=True)
def _marks(trades, metrics, close, filters, start, days, commission, slip):
    floating = np.zeros(days)
    gross_exposure = np.zeros(days)
    active_exposure = 0.0
    for i in range(len(trades)):
        trade = trades[i]
        st = metrics[i, STAKE]
        asset = int(trade[SYMBOL])
        side = trade[DIR]
        opened, closed = int(trade[ENTER]), int(trade[EXIT])
        entry = trade[PRICE]
        qty = st / entry
        t1, t2 = trade[T1], trade[T2]
        x1, x2 = metrics[i, PART1], metrics[i, PART2]
        lot = filters[asset]
        if not _feasible(qty, entry, lot):
            metrics[i, INVALID] = 1
        if (x1 > 0 and not _feasible(qty * x1, trade[P1], lot)) or (x2 > 0 and not _feasible(qty * x2, trade[P2], lot)):
            metrics[i, SMALL_TP] = 1
        remaining = 1.0 - x1 - x2
        if not _feasible(qty * remaining, trade[LAST], lot):
            metrics[i, SMALL_OPEN if trade[WHY] == OPEN else SMALL_TP] = 1
        # Duración ponderada por fracción (resolución de un minuto).
        duration = float(closed - opened + 1)
        if t1 >= 0:
            duration -= x1 * (closed - t1)
        if t2 >= 0:
            duration -= x2 * (closed - t2)
        active_exposure += duration * st / INITIAL
        upto = days if trade[WHY] == OPEN else (closed - start) // DAY
        for d in range((opened - start) // DAY, upto):
            boundary = start + (d + 1) * DAY
            remaining = 1.0 - x1 * (0 <= t1 < boundary) - x2 * (0 <= t2 < boundary)
            # Neto de un cierre hipotético al final del día. La parte ya realizada no se repite.
            price = close[asset, d] * (1.0 - side * slip)
            floating[d] += st * remaining * (side * (price / entry - 1) - commission * (1 + price / entry))
            gross_exposure[d] += remaining * st
    return floating, gross_exposure, active_exposure


@dataclass
class Book:
    trades: np.ndarray
    metrics: np.ndarray
    curve: np.ndarray
    balance: np.ndarray
    exposure: np.ndarray
    peak: int
    active_minutes: int
    invested: float


def account(
    trades, market, start, stop, fee, slip, leverage=1, funding=True, size=SIZE, *, spot_min=False, allocation=None
):
    days = (stop - start) // DAY
    if start % DAY or stop % DAY or stop <= start:
        raise ValueError("Se requieren días UTC completos")
    if len(trades) and (trades[:, ENTER].min() < start or trades[:, EXIT].max() >= stop):
        raise ValueError("Operación fuera del período")
    if market.start % DAY or start < market.start:
        raise ValueError("El calendario de precios no cubre el inicio")
    prices = market.closes[:, (start - market.start) // DAY : (stop - market.start) // DAY]
    if prices.shape[1] != days:
        raise ValueError("Faltan cierres diarios")
    if spot_min and (funding or leverage != 1):
        raise ValueError("El mínimo de compra solo se aplica a spot")
    slots, settled = spot_allocation(trades, market, fee, slip, size) if spot_min else (np.empty((0, 3)), None)
    if allocation is not None:
        if spot_min or allocation.shape != (len(trades), 3) or not np.isfinite(allocation).all():
            raise ValueError("Asignación de contratos inválida")
        if np.any(allocation[:, 0] <= 0) or np.any(allocation[:, 1:] < 0) or np.any(allocation[:, 1:].sum(axis=1) >= 1):
            raise ValueError("Importes o fracciones de contratos inválidos")
        slots = allocation
    keys, ids, events, metrics = _prepare(
        trades, market.calendar, market.offsets, float(fee), float(slip), funding, slots
    )
    indices = np.argsort(keys, kind="stable")
    balance, peak, active_minutes = _settle(
        trades, keys, indices, ids, events, metrics, start, days, float(size), int(leverage)
    )
    floating, exposure, invested = _marks(trades, metrics, prices, market.filters, start, days, float(fee), float(slip))
    if settled is not None and not np.isclose(balance[-1], settled, rtol=1e-10, atol=1e-7):
        raise ArithmeticError("El saldo al dimensionar las compras spot no concilia con los flujos")
    curve = balance + floating
    final = INITIAL + np.sum(metrics[:, STAKE] * metrics[:, NET])
    if not np.isfinite(curve).all() or not np.isclose(curve[-1], final, rtol=1e-10, atol=1e-7):
        raise ArithmeticError(f"El cierre del libro no concilia con la suma de las operaciones: {curve[-1]} vs {final}")
    return Book(trades, metrics, curve, balance, exposure, peak, active_minutes, invested / (stop - start))
