"""Ejecuciones spot sobre las transacciones públicas, con el gestor de posiciones del bot."""

import json
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal

import numpy as np

from bot.positions.manager import PositionManager
from bot.spot import entry_usdt

from . import execution as ex
from . import portfolio as pf
from . import signals as sg
from . import ticks
from .btc_data import MARKET, SYMBOL
from .download import read
from .spec import BE, DAY, FEES, INITIAL, Q1, Q2, SIZE, TP1, TP2, TRAIL, stamp

FEE = FEES[MARKET]


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Archive:
    """Lee un día a la vez. Ningún precio anterior al cierre de señal sirve de ejecución."""

    def __init__(self, session, *, sample_ms=None, minutes=None):
        self.session = session
        self.sample_ms = sample_ms
        self.sources = {}
        self.below_entry = {}
        if minutes is not None:
            # Solo se resume un día entero previo a TP1 cuando ni el máximo del
            # día llega al primer precio observado. En tal caso el máximo del
            # capital permanece intacto y el mínimo basta para medir la caída.
            days = minutes.reshape(-1, DAY, minutes.shape[1])
            self.below_entry = {int(a[0, 0]): (float(a[:, 2].max()), float(a[:, 3].min())) for a in days}

    async def day(self, start):
        date = stamp(start)[:10]
        await ticks.collect(self.session, MARKET, SYMBOL, date)
        path = ticks.DIR / MARKET / SYMBOL / f"{date}.npz"
        if not path.exists():
            raise FileNotFoundError(f"Falta el archivo de transacciones para {date}")
        info = json.loads(path.with_suffix(".json").read_text())
        data = read(path)
        ms = np.rint(data[:, 0] * 1000).astype(np.int64)
        if (
            len(data) != info["n"]
            or info["invalid"]
            or info["url"] != ticks.url(MARKET, SYMBOL, date)
            or not len(ms)
            or ms[0] < 0
            or ms[-1] >= DAY * 60_000
            or np.any(np.diff(ms) < 0)
            or not np.isfinite(data).all()
            or np.any(data[:, 1] <= 0)
        ):
            raise ValueError(f"Transacciones inválidas para {date}")
        self.sources[date] = info
        if self.sample_ms:
            # Último cruce de cada intervalo no vacío. Es una sensibilidad de muestreo,
            # el archivo de transacciones no contiene el bid ni los mensajes del ticker.
            last = np.r_[np.diff(ms // self.sample_ms) != 0, True]
            return ms[last] + start * 60_000, data[last, 1]
        return ms + start * 60_000, data[:, 1]


@dataclass
class Fill:
    trade: np.ndarray
    trace: np.ndarray | None
    details: dict
    net: float


async def follow(archive, root, row, opposite, end, balance, lot, setting, close_daily):
    """Primera transacción tras la señal y salida en el precio que activa al gestor."""
    ready = int(row[sg.TIME]) + setting.delay
    if ready >= end:
        raise ValueError("La entrada tendría lugar después del corte")
    day = ready // DAY * DAY
    manager = PositionManager()
    trade = np.zeros(ex.WIDTH + 1)
    trade[ex.T1] = trade[ex.T2] = -1
    trade[ex.DIR] = 1
    trade[ex.DECISION] = row[sg.TIME]
    trade[ex.A0 : ex.A2 + 1] = row[sg.LEVEL : sg.ADX2 + 1]
    details = {}
    pieces = []
    position = None
    trend = end
    reason = ex.OPEN
    partial_net = partial_slip = 0.0
    count = 0
    bounds = getattr(archive, "below_entry", {})
    quiet = 0
    while day < end:
        if position is not None and trade[ex.T1] < 0 and day + DAY < end and day in bounds:
            high, low = bounds[day]
            if high < trade[ex.RAW]:
                pieces.append(np.array([low]))
                quiet += 1
                day += DAY
                continue
        ms, price = await archive.day(day)
        start = np.searchsorted(ms, ready * 60_000)
        ms, price = ms[start:], price[start:]
        if not len(price):
            raise ValueError("Sin transacciones para ejecutar la entrada o la salida")
        if position is None:
            opened = int(ms[0])
            entry = float(price[0]) * (1 + setting.slip)
            amount = entry_usdt(Decimal(str(balance)) * Decimal(str(SIZE)), lot)
            qty = float(amount / Decimal(str(entry)))
            trade[ex.ENTER] = opened // 60_000
            trade[ex.RAW], trade[ex.PRICE] = price[0], entry
            details["entrada_utc"] = iso(opened)
            meta = dict(
                category=MARKET,
                interval=root,
                entry=entry,
                qty=qty,
                qty_init=qty,
                qty_remain=qty,
                spot_lot=lot,
                tp1_pct=TP1,
                tp2_pct=TP2,
                tp1_frac=Q1,
                tp2_frac=Q2,
                trail_pct=TRAIL,
                be_offset_pct=BE,
                fee_rate=FEE,
                ema55_entry=row[sg.EMA],
            )
            position = manager.add(SYMBOL, "long", None, None, meta)
        # Hasta TP1 ningún giro o stop puede cerrar spot. El primer cruce también fija
        # un máximo nuevo, por lo que podemos saltar los precios previos en el gestor.
        i = 0
        if trade[ex.T1] < 0:
            hits = np.flatnonzero((price - entry) / entry >= TP1)
            i = hits[0] if len(hits) else len(price)
        last = len(price) - 1
        for j in range(i, len(price)):
            now = int(ms[j] // 60_000)
            if now >= trend:
                last, reason = j, ex.TREND
                break
            events = manager.on_price(SYMBOL, float(price[j]))
            for label, t, p in (("tp1", ex.T1, ex.P1), ("tp2", ex.T2, ex.P2)):
                if trade[t] < 0 and position.meta[label + "_done"]:
                    trade[t], trade[p] = now, price[j]
                    details[label + "_utc"] = iso(ms[j])
                    details[label + "_indice"] = count + quiet + j
                    if t == ex.T1:
                        k = np.searchsorted(opposite, now, side="right")
                        if k < len(opposite):
                            trend = int(opposite[k]) + setting.delay
            for event in events:
                if event["type"] == "TP_PARTIAL":
                    px = float(price[j])
                    partial_net += event["qty"] * (px * (1 - setting.slip) * (1 - FEE) - entry * (1 + FEE))
                    partial_slip += event["qty"] * px * setting.slip * (1 - FEE)
                elif event["type"] == "TRAIL_STOP":
                    last, reason = j, ex.POSTTRAIL
            if reason:
                break
        pieces.append(price[: last + 1])
        count += last + 1
        if close_daily and not reason:
            reason = ex.DAY_END
        if reason or day + DAY == end:
            break
        day += DAY
    exit_ms = int(ms[last])
    trade[ex.EXIT] = exit_ms // 60_000
    trade[ex.WHY], trade[ex.LAST] = reason, price[last]
    trace = np.concatenate(pieces)
    trade[ex.MAE] = min(0.0, trace.min() / entry - 1)
    trade[ex.MFE] = max(0.0, trace.max() / entry - 1)
    details.update(
        salida_o_corte_utc=iso(exit_ms), segundos=(exit_ms - opened) / 1000, transacciones=count, dias_sin_cruce=quiet
    )
    final = float(price[last]) * (1 - setting.slip)
    net = partial_net + position.meta["qty_remain"] * (final * (1 - FEE) - entry * (1 + FEE))
    if reason:
        settled = manager.close(SYMBOL, root, final, exit_ms)
        if abs(settled["pnl_net"] - partial_slip - net) > 5.001e-7:
            raise ArithmeticError("El neto no coincide con PositionManager")
    return Fill(trade, trace, details, net)


def drawdown(fills, book, slip):
    """Mayor caída del capital con costes de salida, valorando cada transacción durante la posición."""
    peak = capital = INITIAL
    worst = 0.0
    for fill, m in zip(fills, book.metrics, strict=True):
        if abs(fill.net - m[pf.NET] * m[pf.STAKE]) > 1e-8:
            raise ArithmeticError("El neto de la posición no concilia con el libro spot")
        if fill.trace is None:
            capital += fill.net
            continue
        marked = fill.trace * (1 - slip) / fill.trade[ex.PRICE] * (1 - FEE) - (1 + FEE)
        pnl = marked.copy()
        for key, part in (("tp1_indice", pf.PART1), ("tp2_indice", pf.PART2)):
            if m[part]:
                i = fill.details[key]
                pnl[i:] += m[part] * (marked[i] - marked[i:])
        equity = capital + pnl * m[pf.STAKE]
        high = np.maximum(peak, np.maximum.accumulate(equity))
        worst = max(worst, float(np.max(1 - equity / high)))
        peak, capital = high[-1], equity[-1]
        if abs(pnl[-1] * m[pf.STAKE] - fill.net) > 1e-8:
            raise ArithmeticError("La trayectoria de precios no concilia con el libro spot")
    if abs(book.curve[-1] - capital) > 1e-8:
        raise ArithmeticError("El capital final no coincide con las transacciones")
    # No publicar una caída por transacción si parte del libro se estimó con OHLC.
    return None if any(f.trace is None for f in fills) else worst


async def replay(archive, market, root, opportunities, opposite, setting, *, close_daily=False, minute_fills=None):
    """Rehace entradas y bloqueos desde cero, sin reutilizar las salidas por velas."""
    start = market.start
    end = start + market.closes.shape[1] * DAY
    last_exit = -2
    balance = INITIAL
    fills, decisions = [], []
    prefix = dict(minute_fills or {})
    for row in opportunities:
        when = int(row[sg.TIME])
        if when <= last_exit:
            status = "ocupada"
        elif row[sg.TOUCH] <= last_exit:
            status = "reentrada"
        else:
            status = "entrada"
            fill = prefix.pop(when, None)
            if fill is None:
                fill = await follow(archive, root, row, opposite, end, balance, market.lots[0], setting, close_daily)
            balance += fill.net
            last_exit = int(fill.trade[ex.EXIT])
            fills.append(fill)
        decisions.append(dict(entrada=root, senal_utc=stamp(when), resultado=status))
    if prefix:
        raise ArithmeticError("Faltan entradas del tramo inicial de velas de un minuto")
    trades = np.array([f.trade for f in fills]).reshape(-1, ex.WIDTH + 1)
    if len(trades) and trades[-1, ex.WHY] == ex.OPEN:
        # Si queda saldo en BTC, valorar con la última transacción del archivo.
        # El cierre oficial de la vela puede diferir en algunos céntimos.
        market = replace(market, closes=market.closes.copy())
        market.closes[0, -1] = trades[-1, ex.LAST]
    book = pf.account(trades, market, start, end, FEE, setting.slip, funding=False, spot_min=True)
    return book, decisions, [f.details for f in fills], drawdown(fills, book, setting.slip)
