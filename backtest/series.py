"""Verifica continuidad y concilia los OHLC nativos con todos sus minutos completos."""

import hashlib
import json
from dataclasses import dataclass

import numpy as np

from .download import jobs_for, load, location, validate
from .spec import DATA, DAY, END, INTERVAL_MINUTES, START, TF, aligned, stamp


def complete(market, symbol, tf):
    return all((location(market, symbol, tf) / f"{lo:09d}.npz").is_file() for *_, lo, _ in jobs_for(market, symbol, tf))


def checked(market, symbol, tf):
    if not complete(market, symbol, tf):
        raise ValueError(f"{market} {symbol} {tf} todavía incompleto")
    a = load(market, symbol, tf)
    if not len(a):
        raise ValueError(f"Serie vacía en {market} {symbol} {tf}")
    step = TF[tf.removeprefix("mark")]
    validate(a, aligned(int(a[0, 0]), step), aligned(END, step), step)
    if a[-1, 0] + step != aligned(END, step):
        raise ValueError(f"Falta el último cierre de {symbol} {tf}")
    return a


def gaps(a, step):
    return [(int(a[i, 0] + step), int(a[i + 1, 0])) for i in np.flatnonzero(np.diff(a[:, 0]) > step)]


def aggregate(minutes, step):
    """Una vela agregada requiere cada uno de sus minutos en orden y sin duplicados."""
    first = aligned(int(minutes[0, 0]) + step - 1, step)
    last = aligned(int(minutes[-1, 0]) + 1, step)
    data = minutes[np.searchsorted(minutes[:, 0], first) : np.searchsorted(minutes[:, 0], last)]
    if not len(data):
        return np.empty((0, minutes.shape[1]))
    boundaries = np.flatnonzero(((data[:, 0] - first) % step) == 0)
    boundaries = boundaries[boundaries + step <= len(data)]
    ok = data[boundaries + step - 1, 0] == data[boundaries, 0] + step - 1
    starts = boundaries[ok]
    ends = starts + step - 1
    out = np.empty((len(starts), data.shape[1]))
    if not len(starts):
        return out
    out[:, :2] = data[starts, :2]
    # Reduce solo ventanas completas, dejando fuera rangos con minutos ausentes.
    idx = np.empty(2 * len(starts), dtype=int)
    idx[0::2] = starts
    idx[1::2] = ends + 1
    idx = idx[:-1] if idx[-1] == len(data) else idx
    out[:, 2] = np.maximum.reduceat(data[:, 2], idx)[::2]
    out[:, 3] = np.minimum.reduceat(data[:, 3], idx)[::2]
    out[:, 4] = data[ends, 4]
    if data.shape[1] > 5:
        out[:, 5] = np.add.reduceat(data[:, 5], idx)[::2]
    return out


def reconcile(native, minutes, step):
    agg = aggregate(minutes, step)
    common, i, j = np.intersect1d(native[:, 0], agg[:, 0], assume_unique=True, return_indices=True)
    pct = np.abs(agg[j, 1:5] / native[i, 1:5] - 1)
    mismatch = np.any(pct > 1e-10, axis=1)
    add = agg[~np.isin(agg[:, 0], native[:, 0], assume_unique=True)]
    combined = native
    if len(add):
        combined = np.concatenate((native, add))
        combined = combined[combined[:, 0].argsort()]
    return combined, dict(
        compared=len(common),
        mismatch=int(mismatch.sum()),
        maxdiff=float(pct.max(initial=0)),
        repaired=len(add),
        first_disagreement=stamp(common[mismatch][0]) if mismatch.any() else "",
    )


def inspect(a, tf):
    step = INTERVAL_MINUTES[tf.removeprefix("mark")]
    missing = gaps(a, step)
    digest = hashlib.sha256(memoryview(np.ascontiguousarray(a))).hexdigest()
    return dict(
        raw=len(a),
        used=len(a),
        first=stamp(a[0, 0]),
        end=stamp(a[-1, 0] + step),
        internal_missing=sum((y - x) // step for x, y in missing),
        sha256=digest,
        sha256_used=digest,
    )


@dataclass
class History:
    market: str
    symbol: str
    frames: dict
    minutes: np.ndarray
    begin: int
    mark: np.ndarray
    funding: np.ndarray
    risk: float
    audit: dict

    def first_active(self):
        """Índice de ejecución. No se usa para formar ni descartar señales."""
        a = self.frames["1m"]
        when = a[(a[:, 0] >= self.begin) & (a[:, 5] > 0), 0].astype(np.int64)
        next_time = np.full(len(self.minutes), self.begin + len(self.minutes), dtype=np.int64)
        next_time[when - self.begin] = when
        np.minimum.accumulate(next_time[::-1], out=next_time[::-1])
        return next_time

    def closes(self):
        dates = np.arange(START + DAY, END + DAY, DAY)
        source = self.frames["1m"]
        pos = np.searchsorted(source[:, 0], dates) - 1
        return np.where(pos >= 0, source[pos, 4], np.nan)

    def opens(self):
        dates = np.arange(START, END, DAY)
        source = self.frames["1m"]
        pos = np.searchsorted(source[:, 0], dates)
        return np.where(source[pos, 0] == dates, source[pos, 1], np.nan)


def dense(a, begin, stop, columns):
    idx = a[:, 0].astype(np.int64) - begin
    keep = (idx >= 0) & (idx < stop - begin)
    arr = np.full((stop - begin, len(columns)), np.nan)
    for j, col in enumerate(columns):
        arr[idx[keep], j] = a[keep, col]
    return arr


def history(market, symbol):
    raw = checked(market, symbol, "1m")
    first = max(START, int(raw[0, 0]))
    audit = {"1m": inspect(raw, "1m")}
    frames = {"1m": raw}
    for tf, step in TF.items():
        if tf == "1m":
            continue
        a = checked(market, symbol, tf)
        info = inspect(a, tf)
        a, check = reconcile(a, raw, step)
        validate(a, int(a[0, 0]), END, step)
        frames[tf] = a
        audit[tf] = (
            info
            | check
            | {
                "unfilled": sum((y - x) // step for x, y in gaps(a, step)),
                "used": len(a),
                "sha256_used": hashlib.sha256(memoryview(np.ascontiguousarray(a))).hexdigest(),
            }
        )
    minutes = dense(raw, first, END, [1, 2, 3, 4])
    risk = 0.0
    mark = np.empty((0, 2))
    funding = np.empty((0, 4))
    if market == "linear":
        risk = float(json.loads((DATA / "risk-linear.json").read_text())[symbol]["maintenanceMargin"])
        m = checked(market, symbol, "mark1m")
        hourly = checked(market, symbol, "mark1h")
        audit["mark1m"] = inspect(m, "mark1m")
        audit["mark1h"] = inspect(hourly, "mark1h")
        mark = dense(m, first, END, [3, 2])
        f = load(market, symbol, "funding")
        if not (np.diff(f[:, 0]) > 0).all() or not (f[:, 0] % 1 == 0).all():
            raise ValueError("Tasas no ordenadas en minutos exactos")
        time, rate = f.T
        price = np.full(len(f), np.nan)
        for source in (m, hourly):
            times, ix, jx = np.intersect1d(time, source[:, 0], assume_unique=True, return_indices=True)
            take = np.isnan(price[ix])
            price[ix[take]] = source[jx[take], 1]
        ok = np.isfinite(price)
        if not ok[time >= first].all():
            raise ValueError(f"No hay marca en un pago de {symbol}")
        funding = np.column_stack([time, rate, price, price * rate])[ok]
        audit["funding"] = dict(
            raw=len(f),
            used=len(funding),
            first=stamp(time[0]),
            end=stamp(time[-1]),
            no_mark=int((~ok).sum()),
            max_gap_hours=float(np.diff(time).max() / 60),
            sha256=hashlib.sha256(f.tobytes()).hexdigest(),
            sha256_used=hashlib.sha256(memoryview(np.ascontiguousarray(funding))).hexdigest(),
        )
    return History(market, symbol, frames, minutes, first, mark, funding, risk, audit)
