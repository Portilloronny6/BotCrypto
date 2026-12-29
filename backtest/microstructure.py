"""Diagnóstico fijo de ejecución. Las entradas de control no son señales de la estrategia."""

import argparse
import json
from pathlib import Path

import numpy as np
from numba import njit

from .download import load, read
from .evaluate import write
from .execution import LAST, P1, P2, T1, T2, WHY, WIDTH, barrier_path
from .spec import BASE_SLIP, BE, DAY, EMA_PRE, FEES, Q1, Q2, REPORT, TP1, TP2, TRAIL, minute
from .ticks import DATES, DIR, PAIRS


@njit(cache=True)
def observed(prices, side, linear):
    """Entrada de control a la primera transacción, EMA inicial igual a la apertura observada."""
    entry = prices[0] * (1 + side * BASE_SLIP)
    stop = prices[0] * (1 - side * EMA_PRE)
    peak = entry
    t1 = t2 = False
    p1 = p2 = 0.0
    reason = 0
    last = entry
    for p in prices:
        r = side * (p - entry) / entry
        new_first = not t1 and r >= TP1
        if new_first:
            t1 = True
            p1 = p
        if t1 and not t2 and r >= TP2:
            t2 = True
            p2 = p
        if side * (p - peak) > 0:
            peak = p
        if t1:
            stop = entry * (1 + side * BE)
            if not new_first:
                follow = peak * (1 - side * TRAIL)
                stop = max(stop, follow) if side == 1 else min(stop, follow)
        last = p
        if (linear or t1) and side * (p - stop) <= 0:
            reason = 2 if t1 else 1
            break
    return t1, t2, reason, last, p1, p2


def net(op, side, fee, t1, t2, last, p1, p2):
    entry = op * (1 + side * BASE_SLIP)
    exit_ = (Q1 * p1 + Q2 * p2 + (1 - Q1 * t1 - Q2 * t2) * last) * (1 - side * BASE_SLIP)
    return 10000 * (side * (exit_ / entry - 1) - fee * (1 + exit_ / entry))


def one_day(m, s, day, series):
    path = DIR / m / s / f"{day}.npz"
    ticks = read(path)
    secs = ticks[:, 0]
    prices = np.ascontiguousarray(ticks[:, 1])
    offsets = np.searchsorted(secs, np.arange(DAY + 1) * 60)
    valid = np.diff(offsets) > 0
    bars = np.full((DAY, 4), np.nan)
    nonflat = matched = 0
    for i in np.flatnonzero(valid):
        p = prices[offsets[i] : offsets[i + 1]]
        hi, lo = np.argmax(p), np.argmin(p)
        bars[i] = p[0], p[hi], p[lo], p[-1]
        if p[hi] > p[lo]:
            nonflat += 1
            matched += int((lo < hi) == (p[-1] >= p[0]))
    meta = json.loads(path.with_suffix(".json").read_text())
    row = dict(
        mercado=m,
        par=s,
        dia=day,
        ticks=len(ticks),
        con_operaciones=int(valid.sum()),
        no_planas=nonflat,
        orden_acertado=matched,
        comparables=0,
        ohlc_distintos=0,
        url=meta["url"],
        sha256=meta["sha256"],
    )
    if series is not None:
        base = minute(day)
        _, ix, jx = np.intersect1d(series[:, 0], np.flatnonzero(valid) + base, assume_unique=True, return_indices=True)
        a = series[ix, 1:5]
        b = bars[np.flatnonzero(valid)[jx]]
        row.update(comparables=len(a), ohlc_distintos=int((~np.isclose(a, b, rtol=1e-10, atol=0)).any(axis=1).sum()))
    observations = []
    empty = np.empty(0, dtype=np.int64)
    mark = np.full((DAY, 2), np.nan)
    for t in range(0, DAY - 59, 15):
        if not valid[t : t + 60].all():
            continue
        prices1 = prices[offsets[t] : offsets[t + 60]]
        op = bars[t, 0]
        for side in [1] if m == "spot" else [1, -1]:
            t1, t2, reason, last, p1, p2 = observed(prices1, side, m == "linear")
            benchmark = net(op, side, FEES[m], t1, t2, last, p1, p2)
            signal = np.array([t, side, op, -1.0, 30.0, 30.0, 30.0, 1.0, 200.0, 1.0])
            for seq in range(4):
                rec = np.zeros(WIDTH)
                barrier_path(
                    rec, signal, bars, 0, t + 60, empty, mark, 0.005, m == "linear", 1, False, BASE_SLIP, seq, 0
                )
                hit1, hit2 = rec[T1] >= 0, rec[T2] >= 0
                pnl = net(op, side, FEES[m], hit1, hit2, rec[LAST], rec[P1], rec[P2])
                observations.append(
                    dict(
                        mercado=m,
                        par=s,
                        dia=day,
                        minuto=t,
                        lado=side,
                        recorrido=seq,
                        tp1_distinto=int(hit1 != t1),
                        tp2_distinto=int(hit2 != t2),
                        cierre_distinto=int(rec[WHY] != reason),
                        resultado_distinto=int(hit1 != t1 or hit2 != t2 or rec[WHY] != reason),
                        neto_ticks_pb=benchmark,
                        neto_velas_pb=pnl,
                        diferencia_pb=pnl - benchmark,
                    )
                )
    return row, observations


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=REPORT)
    parser.add_argument("--preliminar", action="store_true")
    args = parser.parse_args()
    overview = []
    frames = []
    for m in ["spot", "linear"]:
        for s in PAIRS:
            native = None if args.preliminar else load(m, s, "1m")
            for day in DATES:
                row, obs = one_day(m, s, day, native)
                overview.append(row)
                frames.extend(obs)
            print(m, s, len(overview), len(frames), flush=True)
    write(args.out / "validacion_ticks.parquet", overview)
    write(args.out / "recorridos.parquet", frames)
    print("OHLC", sum(o["comparables"] for o in overview), sum(o["ohlc_distintos"] for o in overview))
    print("Orden", sum(o["orden_acertado"] for o in overview), sum(o["no_planas"] for o in overview))
    for k in range(4):
        rows = [r for r in frames if r["recorrido"] == k]
        x = np.array([r["diferencia_pb"] for r in rows])
        print(
            k,
            len(x),
            sum(r["resultado_distinto"] for r in rows),
            np.mean(x),
            np.mean(np.abs(x)),
            np.quantile(np.abs(x), 0.95),
        )


if __name__ == "__main__":
    main()
