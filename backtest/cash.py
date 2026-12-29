"""Reproduce las señales spot que compiten por un importe de efectivo limitado."""

import heapq
from decimal import Decimal

import numpy as np

from bot.spot import MIN_SPOT_ENTRY_USDT, entry_usdt, partial_sale

from . import execution as e
from . import portfolio as p
from . import signals as sg
from .series import history
from .spec import INITIAL, PLANS, Q1, Q2, RULES, SIZE


def available_signals(rows, rule, start, end, ex):
    lo, hi, lo_dep, hi_dep, slope = RULES[rule]
    keep = (rows[:, sg.TIME] > start) & (rows[:, sg.TIME] + ex.delay < end) & (rows[:, sg.AGE] >= ex.warm)
    if slope:
        keep &= rows[:, sg.SLOPE] != 0
    for j in (sg.LEVEL, sg.ADX1, sg.ADX2):
        x = rows[:, j]
        lower, upper = (lo, hi) if j == sg.LEVEL else (lo_dep, hi_dep)
        if lower:
            keep &= np.isnan(x) | (x > lower)
        if upper < 100:
            keep &= np.isnan(x) | (x <= upper)
    return np.flatnonzero(keep)


def receipts(trade, amount, lot, fee, slip):
    """Produce el momento de liberación del capital, coste de compra y resultado de cada tramo."""
    entry = float(trade[e.PRICE])
    qty = float(amount / Decimal(str(entry)))
    left = qty
    for when, px, ratio, phase in [(e.T1, e.P1, Q1, 3), (e.T2, e.P2, Q2, 4), (e.EXIT, e.LAST, None, 5)]:
        t = int(trade[when])
        price = float(trade[px])
        if ratio is not None:
            if t < 0:
                continue
            sale = partial_sale(lot, qty, left, ratio, price, entry)
            if sale is None:
                continue
            sold, left = sale
        else:
            if trade[e.WHY] == e.OPEN:
                continue
            if trade[e.WHY] in (e.TREND, e.GAP):
                phase = 1
            sold = left
        fill = price * (1 - slip)
        yield t * 10 + phase, sold * entry, sold * (fill - entry - fee * (entry + fill))


class CashReplay:
    """Ruta excepcional de los escenarios de estrés. No reutiliza las decisiones de una cartera sin límite."""

    def __init__(self, plan, symbols, market):
        self.plan = plan
        self.symbols = symbols
        self.market = market
        self.cache = {}
        self.activity = {}

    def sources(self, lag):
        if lag not in self.cache:
            loaded = []
            for sym in self.symbols:
                h = history("spot", sym)
                self.activity[sym] = h.first_active()
                frames = {tf: sg.features(h.frames[tf], tf) for tf in PLANS[self.plan]}
                sig = sg.build(self.plan, frames, lag=lag)
                rows = sig.rows[sig.rows[:, sg.SIDE] > 0]
                loaded.append((rows, sig.down_times, h.minutes, h.begin))
                del h, sig, frames
            self.cache[lag] = loaded
        return self.cache[lag]

    def run(self, counts, rule, ex, fee, start, end, only=None, single=False):
        sources = self.sources(ex.lag)
        assets = range(len(self.symbols)) if only is None else list(only)
        idx = []
        clocks = []
        labels = []
        counts = counts.copy()
        counts[:, 2:] = 0
        for i, asset in enumerate(assets):
            rows = sources[asset][0]
            take = available_signals(rows, rule, start, end, ex)
            if len(take) != counts[i, 0]:
                raise ArithmeticError("El universo previo a aplicar el saldo de efectivo no coincide")
            idx.append(take)
            when = rows[take, sg.TIME].astype(np.int64) + ex.delay
            if ex.wait_volume:
                # El libro reserva capital al ejecutar y mantiene el bloqueo desde la señal.
                when = self.activity[self.symbols[asset]][when - sources[asset][3]]
            clocks.append(when)
            labels.append(np.full(len(take), i, dtype=np.int16))
        fills = np.concatenate(clocks)
        order = np.argsort(fills, kind="stable")
        selected = np.concatenate(idx)
        parts = np.concatenate(labels)
        trades = [[] for _ in assets]
        locks = [-2] * len(assets)
        receipts_due = []
        balance, committed = INITIAL, 0.0
        size = Decimal(str(SIZE))
        empty_mark = np.empty((0, 2))
        for j in order:
            i = int(parts[j])
            asset = int(assets[i])
            rows, opposite, quotes, begin = sources[asset]
            signal = rows[selected[j]]
            t = int(signal[sg.TIME])
            filled_at = int(fills[j])
            due = filled_at * 10 + 2
            while receipts_due and receipts_due[0][0] < due:
                _, _, released, pnl = heapq.heappop(receipts_due)
                balance += pnl
                committed -= released
            if balance - committed + 1e-9 < MIN_SPOT_ENTRY_USDT and not receipts_due:
                break
            if t <= locks[i]:
                counts[i, 2] += 1
                continue
            if signal[sg.TOUCH] <= locks[i]:
                counts[i, 3] += 1
                continue
            lot = self.market.lots[asset]
            amount = entry_usdt(Decimal(str(balance)) * size, lot)
            if float(amount) > balance - committed + 1e-9:
                continue
            if not np.isfinite(quotes[t + ex.delay - begin, 0]) or filled_at >= end:
                counts[i, 4] += 1
                continue
            record = np.empty(e.WIDTH + 1)
            e.barrier_path(
                record,
                signal,
                quotes,
                begin,
                end,
                opposite,
                empty_mark,
                0.0,
                False,
                1,
                ex.protect,
                ex.slip,
                ex.path,
                ex.delay,
                filled_at,
            )
            record[p.SYMBOL] = asset
            if single:
                record[[e.T1, e.T2]] = -1
                record[[e.P1, e.P2]] = 0
            committed += float(amount)
            for time, release, delta in receipts(record, amount, lot, fee, ex.slip):
                heapq.heappush(receipts_due, (time, i, release, delta))
            locks[i] = int(record[e.EXIT])
            counts[i, 5] += 1
            trades[i].append(record)
        while receipts_due:
            balance += heapq.heappop(receipts_due)[3]
        result = np.asarray([t for group in trades for t in group]).reshape(-1, e.WIDTH + 1)
        book = p.account(result, self.market, start, end, fee, ex.slip, funding=False, spot_min=True)
        if abs(balance - book.balance[-1]) > 1e-7:
            raise ArithmeticError("El libro de efectivo libre y el de resultados no concilian")
        return book, counts
