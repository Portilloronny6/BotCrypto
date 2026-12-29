"""Simula cada par de forma aislada y conserva la cronología para la cartera conjunta."""

import argparse
import hashlib
import json
import os
import time
from pathlib import Path

import numpy as np

from . import signals as sg
from .execution import PRICE, WIDTH, experiments, replay, settings
from .series import history
from .spec import BASE_SLIP, CACHE, FEES, MAIN, MARKETS, MODES, PERIODS, PLANS, RULES, SIDES, SYMBOLS, TF, WARM, minute

WINDOWS = {
    **PERIODS,
    **{str(year): (minute(f"{year}-01-01"), minute(f"{year + 1}-01-01")) for year in range(2022, 2025)},
}
FIELDS = ("senales", "rachas", "ocupada", "reentrada", "sin_dato", "entradas")
KEY = ("actual", "sin_rango")


def file_for(market, symbol, plan, period, scenario):
    return CACHE / market / symbol / plan / f"{period}-{scenario}.npz"


def atomic_npz(file, **args):
    file.parent.mkdir(exist_ok=True, parents=True)
    tmp = file.with_suffix(".partial")
    with tmp.open("wb") as out:
        np.savez_compressed(out, **args)
    os.replace(tmp, file)


def atomic_json(path, data):
    tmp = path.with_suffix(".partial")
    tmp.write_text(json.dumps(data, ensure_ascii=False, allow_nan=False), encoding="utf-8")
    os.replace(tmp, path)


def fingerprint():
    obj = hashlib.sha256()
    for name in ("spec", "series", "signals", "execution", "build"):
        obj.update(Path(__file__).with_name(name + ".py").read_bytes())
    obj.update(json.dumps(PLANS, sort_keys=True).encode())
    return obj.hexdigest()


def variants(plan, period, scenario):
    if scenario == "base":
        if period == "comun":
            return MAIN
        return tuple(RULES)
    if period not in ("completo", "prueba") or (plan == "Pruebas-1m" and scenario == "confirmacion_previa"):
        return ()
    if scenario in ("futuros_10x", "proteccion_previa", "desl_0", "desl_5", "historia_200"):
        return MAIN
    return KEY


def funnel(sig, side, start, stop):
    t, age, bias, root_color, root_slope, root_band, all_colors, all_slope = sig.funnel.T
    valid = (t > start) & (t < stop) & (age >= WARM)
    valid_dir = valid & ((bias == side) if side else (bias != 0))
    n = int(valid.sum())
    counts = {"cierres_validos": n, "primer_cierre": int(t[valid.argmax()]) if n else 0, "emas": int(valid_dir.sum())}
    for key, mask in zip(
        ("color_raiz", "pendiente_raiz", "rango_raiz", "colores_mtf", "pendientes_mtf"),
        (root_color, root_slope, root_band, all_colors, all_slope),
        strict=True,
    ):
        counts[key] = int(np.count_nonzero(mask[valid_dir]))
    rows = sig.rows
    keep = (rows[:, sg.TIME] > start) & (rows[:, sg.TIME] < stop) & (rows[:, sg.SLOPE] != 0)
    if side:
        keep &= rows[:, sg.SIDE] == side
    levels = rows[keep, sg.LEVEL : sg.ADX2 + 1]
    low = (levels <= 23).any(axis=1)
    high = (levels > 34).any(axis=1)
    bad = (levels <= 23) | (levels > 34)
    root = bad[:, 0]
    dep = bad[:, 1:].any(axis=1)
    for k, m in (
        ("bajo", low & ~high),
        ("alto", high & ~low),
        ("mixto", low & high),
        ("pasa", ~(low | high)),
        ("falla_raiz", root & ~dep),
        ("falla_confirmacion", dep & ~root),
        ("fallan_ambas", root & dep),
    ):
        counts[k] = int(m.sum())
    return counts


def forward(h, sig, side, step, start, stop):
    """Diagnóstico de oportunidad, sin gestión de salida. Toma la primera vela de cada racha."""
    rows = sig.rows
    ok = (rows[:, sg.TIME] > start) & (rows[:, sg.TIME] < stop) & (rows[:, sg.SLOPE] == 1)
    if side:
        ok &= rows[:, sg.SIDE] == side
    rows = rows[ok]
    if not len(rows):
        return []
    run = np.r_[True, (np.diff(rows[:, sg.TIME]) != step) | (np.diff(rows[:, sg.SIDE]) != 0)]
    rows = rows[run]
    t = rows[:, sg.TIME].astype(np.int64)
    by = rows[:, sg.SIDE]
    levels = rows[:, sg.LEVEL : sg.ADX2 + 1]
    group = (levels <= 23).any(axis=1).astype(int) + 2 * (levels > 34).any(axis=1).astype(int)
    rate = FEES[h.market]
    ft = h.funding[:, 0]
    accum = np.r_[0.0, np.cumsum(h.funding[:, 3])]
    out = []
    for bars in (1, 4, 12):
        exit_t = t + bars * step
        sel = (t >= h.begin) & (exit_t < stop)
        direction = by[sel]
        op = h.minutes[t[sel] - h.begin, 0] * (1 + direction * BASE_SLIP)
        cl = h.minutes[exit_t[sel] - h.begin, 0] * (1 - direction * BASE_SLIP)
        cash = accum[np.searchsorted(ft, exit_t[sel], side="right")] - accum[np.searchsorted(ft, t[sel], side="right")]
        net = direction * (cl - op - cash) / op - rate * (1 + cl / op)
        for k, key in enumerate(("pasa", "bajo", "alto", "mixto")):
            a = net[(group[sel] == k) & np.isfinite(net)]
            out.append(dict(velas=bars, grupo=key, n=len(a), suma=float(a.sum()), positivas=int((a > 0).sum())))
    return out


def pack(h, plan, sig, period, scenario, ex, first_active):
    start, stop = WINDOWS[period]
    names = variants(plan, period, scenario)
    step = TF[PLANS[plan][0]]
    first, last = np.searchsorted(sig.rows[:, sg.TIME], [start, stop])
    rows = sig.rows[first:last]
    cache = np.zeros((len(rows), WIDTH))
    ids = []
    counters = []
    lens = [0]
    for mode in MODES[h.market]:
        for rule in names:
            idx, count = replay(
                rows,
                sig.up_times,
                sig.down_times,
                h.minutes,
                h.begin,
                start,
                stop,
                step,
                SIDES[mode],
                RULES[rule],
                h.mark,
                h.risk,
                h.market == "linear",
                settings(ex),
                cache,
                first_active if ex.wait_volume else None,
            )
            if count[0] != sum(count[2:]) or len(idx) != count[5]:
                raise RuntimeError("Las entradas y rechazos no cuadran")
            ids.append(idx)
            counters.append(count)
            lens.append(lens[-1] + len(idx))
    avail = np.flatnonzero(cache[:, PRICE] > 0)
    mapping = np.full(len(rows), -1, dtype=np.int32)
    mapping[avail] = np.arange(len(avail), dtype=np.int32)
    indices = mapping[np.concatenate(ids)]
    if (indices < 0).any():
        raise RuntimeError("Referencia de operación no calculada")
    atomic_npz(
        file_for(h.market, h.symbol, plan, period, scenario),
        rows=cache[avail],
        ids=indices,
        offsets=np.asarray(lens),
        counts=np.asarray(counters),
        rules=np.array(names),
        modes=np.array(MODES[h.market]),
    )


def process(market, symbol, force=False):
    base = CACHE / market / symbol
    base.mkdir(parents=True, exist_ok=True)
    done = base / "meta.json"
    version = fingerprint()
    if done.exists() and not force and json.loads(done.read_text())["version"] == version:
        print("Ya calculado", market, symbol, flush=True)
        return
    done.unlink(missing_ok=True)
    start = time.monotonic()
    h = history(market, symbol)
    first_active = h.first_active()
    print(
        market,
        symbol,
        "OHLC",
        len(h.minutes),
        "reparadas",
        sum(v.get("repaired", 0) for v in h.audit.values()),
        "huecos",
        h.audit["1m"]["internal_missing"],
        flush=True,
    )
    atomic_npz(base / "valuation.npz", closes=h.closes(), opens=h.opens(), funding=h.funding)
    stats = []
    forward_results = []
    feats = {tf: sg.features(a, tf) for tf, a in h.frames.items() if tf != "1m"}
    for plan, tf_list in PLANS.items():
        if tf_list[0] == "1m":
            feats = {"1m": sg.features(h.frames["1m"], "1m")}
        for lag in (False, True):
            if lag and len(tf_list) == 1:
                continue
            sig = sg.build(plan, feats, lag=lag)
            if not lag:
                for period, (a, b) in WINDOWS.items():
                    for mode in MODES[market]:
                        key = {"plan": plan, "periodo": period, "modo": mode}
                        stats.append(key | funnel(sig, SIDES[mode], a, b))
                        if period in ("completo", "prueba"):
                            forward_results.extend(key | v for v in forward(h, sig, SIDES[mode], TF[tf_list[0]], a, b))
            for scenario, ex in experiments(market).items():
                if ex.lag != lag:
                    continue
                for period in WINDOWS:
                    if variants(plan, period, scenario):
                        pack(h, plan, sig, period, scenario, ex, first_active)
            del sig
        print("Cálculo", market, symbol, plan, round(time.monotonic() - start, 1), "s", flush=True)
    atomic_json(
        done, dict(version=version, market=market, symbol=symbol, audit=h.audit, funnel=stats, forward=forward_results)
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--markets", nargs="+", choices=MARKETS, default=MARKETS)
    parser.add_argument("--symbols", nargs="+", choices=SYMBOLS, default=SYMBOLS)
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--ready", action="store_true", help="Procesa solo pares ya descargados")
    args = parser.parse_args()
    from .series import complete

    for s in args.symbols:
        for m in args.markets:
            if args.ready and (not complete(m, s, "1m") or (m == "linear" and not complete(m, s, "mark1m"))):
                continue
            process(m, s, args.force)


if __name__ == "__main__":
    main()
