"""Reproduce los contratos lineales en pasos enteros, con calendario y saldo compartidos."""

import argparse
import hashlib
import json
import time
from pathlib import Path

import numpy as np
from numba import njit

from . import execution as e
from . import portfolio as p
from . import signals as sg
from .build import KEY, WINDOWS, atomic_json, atomic_npz, fingerprint
from .evaluate import save_ledger, write
from .inference import read
from .metrics import describe
from .series import history
from .spec import BASE_SLIP, CACHE, DATA, END, FEES, INITIAL, MODES, PLANS, Q1, Q2, REPORT, SIDES, SIZE, START, SYMBOLS

HERE = CACHE / "contratos"
FEE = FEES["linear"]
TOUCH, REFERENCE = e.WIDTH + 1, e.WIDTH + 2
WIDTH = e.WIDTH + 3
PERIODS = ("completo", "prueba")
LEVERAGES = (1, 10)
POLICIES = ("tres_tramos", "retener")


def version():
    return hashlib.sha256(fingerprint().encode() + Path(__file__).read_bytes()).hexdigest()


@njit(cache=True)
def paths(rows, up, down, quotes, begin, until, mark, mmr, leverage):
    """Conservar cada oportunidad, incluso las que bloquearía una orden fraccionaria."""
    data = np.empty((len(rows), WIDTH))
    for i, row in enumerate(rows):
        j = int(row[sg.TIME]) - begin
        if j < 1 or not np.isfinite(quotes[j, 0]) or not np.isfinite(quotes[j - 1, 3]):
            raise ValueError("Falta un precio de referencia lineal")
        opposite = down if row[sg.SIDE] > 0 else up
        e.barrier_path(data[i], row, quotes, begin, until, opposite, mark, mmr, True, leverage, 0, BASE_SLIP, 0, 0)
        data[i, p.SYMBOL] = 0
        data[i, TOUCH] = row[sg.TOUCH]
        data[i, REFERENCE] = quotes[j - 1, 3]
    return data


def prepare(symbol):
    tgt = HERE / symbol
    metadata = tgt / "meta.json"
    original = json.loads((CACHE / "linear" / symbol / "meta.json").read_text())
    if original["version"] != fingerprint():
        raise ValueError("Reconstruye primero el motor de señales")
    current = {"version": version(), "fuente": original["audit"]}
    if metadata.exists() and json.loads(metadata.read_text()) == current:
        return
    metadata.unlink(missing_ok=True)
    started = time.monotonic()
    h = history("linear", symbol)
    if current["fuente"] != h.audit:
        raise ValueError("Los históricos cambiaron después de ejecutar el motor")
    features = {tf: sg.features(a, tf) for tf, a in h.frames.items() if tf != "1m"}
    for plan, intervals in PLANS.items():
        if intervals[0] == "1m":
            features = {"1m": sg.features(h.frames["1m"], "1m")}
        sig = sg.build(plan, features)
        rows = sig.rows
        ok = (rows[:, sg.TIME] > START) & (rows[:, sg.TIME] < END) & (rows[:, sg.SLOPE] == 1)
        rows = np.ascontiguousarray(rows[ok])
        for lev in LEVERAGES:
            data = paths(rows, sig.up_times, sig.down_times, h.minutes, h.begin, END, h.mark, h.risk, lev)
            atomic_npz(tgt / f"{plan}-{lev}.npz", rows=data)
            del data
        del sig, rows
    atomic_json(metadata, current)
    print("Oportunidades lineales", symbol, round(time.monotonic() - started, 1), "s", flush=True)


@njit(cache=True)
def split_lots(usd, ref, raw, lot):
    """Conteo en unidades de qtyStep. No se aumenta el presupuesto para lograr el mínimo."""
    minimum, step, floor, maximum = lot
    units = int(np.floor(usd / ref / step))
    qty = units * step
    if units <= 0 or qty + 1e-12 < floor or (maximum and qty > maximum + 1e-12):
        return 0, 0, 0
    if qty * min(ref, raw) + 1e-12 < minimum:
        return 0, 0, 0
    min_units = max(1, int(np.ceil(floor / step - 1e-10)))
    first = int(np.floor(units * Q1 + 1e-10))
    second = int(np.floor(units * Q2 + 1e-10))
    if first < min_units or units - first < min_units:
        first = 0
    if second < min_units or units - first - second < min_units:
        second = 0
    return units, first, second


@njit(cache=True)
def cash_events(row, asset, calendar, offsets, qty, sold1, sold2, changes, start):
    """Calendario de importes en USDT disponibles antes de las próximas entradas."""
    sign = row[e.DIR]
    op, end = int(row[e.ENTER]), int(row[e.EXIT])
    entry = row[e.PRICE]
    a = offsets[asset]
    stop = offsets[asset + 1]
    a += np.searchsorted(calendar[a:stop, 0], op, side="right")
    while a < stop and calendar[a, 0] <= end:
        t = int(calendar[a, 0])
        remaining = qty - sold1 * (0 <= row[e.T1] < t) - sold2 * (0 <= row[e.T2] < t)
        changes[t - start] -= sign * calendar[a, 1] * remaining
        a += 1
    for leg in range(3):
        if leg == 0:
            size, price, when = sold1, row[e.P1], int(row[e.T1]) + 1
        elif leg == 1:
            size, price, when = sold2, row[e.P2], int(row[e.T2]) + 1
        else:
            if row[e.WHY] == e.OPEN:
                continue
            size, price = qty - sold1 - sold2, row[e.LAST]
            when = end if row[e.WHY] == e.TREND or row[e.WHY] == e.GAP else end + 1
        if not size:
            continue
        fill = price if leg == 2 and row[e.WHY] == e.LIQUIDATION else price * (1 - sign * BASE_SLIP)
        changes[when - start] += size * (sign * (fill - entry) - FEE * (entry + fill))


@njit(cache=True)
def choose(rows, seq, filters, calendar, offsets, start, stop, leverage, strict):
    """Una reserva por símbolo. Solo las operaciones aceptadas crean bloqueos o aportan flujos."""
    balance = INITIAL
    changes = np.zeros(stop - start + 1)
    active = np.full(len(filters), -2, dtype=np.int64)
    lock = np.full((len(filters), 2), -2, dtype=np.int64)
    alloc = np.empty((len(seq), 3))
    selected = np.empty(len(seq), dtype=np.int64)
    cursor = n = busy = reentry = rejected = small = 0
    for idx in seq:
        row = rows[idx]
        asset, t = int(row[p.SYMBOL]), int(row[e.ENTER])
        side = 0 if row[e.DIR] == 1 else 1
        if t <= active[asset]:
            busy += 1
            continue
        if row[TOUCH] <= lock[asset, side]:
            reentry += 1
            continue
        while cursor <= t - start:
            balance += changes[cursor]
            cursor += 1
        if balance <= 0:
            raise ArithmeticError("Saldo insuficiente para seguir simulando contratos")
        f = filters[asset]
        units, q1, q2 = split_lots(balance * SIZE * leverage, row[REFERENCE], row[e.RAW], f)
        if not units:
            rejected += 1
            continue
        if strict and not (q1 and q2):
            small += 1
            continue
        # Hasta aquí solo se usaron las condiciones conocidas al entrar.
        q1 = q1 if row[e.T1] >= 0 else 0
        q2 = q2 if row[e.T2] >= 0 else 0
        active[asset] = lock[asset, side] = int(row[e.EXIT])
        selected[n] = idx
        alloc[n] = (units * f[1] * row[e.PRICE], q1 / units, q2 / units)
        n += 1
        cash_events(row, asset, calendar, offsets, units * f[1], q1 * f[1], q2 * f[1], changes, start)
    return selected[:n].copy(), alloc[:n].copy(), balance + changes[cursor:].sum(), (busy, reentry, rejected, small)


def candidates(rows, mode, period, rule, only=None):
    start, stop = WINDOWS[period]
    mask = (rows[:, e.ENTER] > start) & (rows[:, e.ENTER] < stop)
    if mode != "BOTH":
        mask &= rows[:, e.DIR] == SIDES[mode]
    if only is not None:
        mask &= rows[:, p.SYMBOL] == only
    if rule == "actual":
        for j in (e.A0, e.A1, e.A2):
            x = rows[:, j]
            mask &= np.isnan(x) | ((x > 23) & (x <= 34))
    elif rule != "sin_rango":
        raise ValueError("El diagnóstico de lotes solo compara la presencia del rango")
    ids = np.flatnonzero(mask)
    return ids[np.argsort(rows[ids, e.ENTER], kind="stable")]


def run_book(rows, seq, market, start, end, lev, policy):
    caps = np.array([float(x.get("maxMktOrderQty") or x.get("maxOrderQty") or 0) for x in market.lots])
    lots = np.column_stack((market.filters, caps))
    selected, slots, expected, rejection = choose(
        rows, seq, lots, market.calendar, market.offsets, start, end, lev, policy == "tres_tramos"
    )
    if len(selected) + sum(rejection) != len(seq):
        raise ArithmeticError("Conteo de señales de contratos incompatible")
    # La liquidación de la cartera es independiente del cálculo de importes anterior.
    # Se ordena por activo para conservar el mismo formato de los libros principales.
    ix = np.argsort(selected)
    trades = np.ascontiguousarray(rows[selected[ix], : e.WIDTH + 1])
    book = p.account(trades, market, start, end, FEE, BASE_SLIP, lev, allocation=slots[ix])
    if not np.isclose(book.balance[-1], expected, atol=1e-7, rtol=1e-10):
        raise ArithmeticError("La cuenta ajustada a lotes no concilia")
    stats = describe(book)
    # Las marcas de mínimos del diagnóstico fraccionario usan importe para el cierre.
    # En reduceOnly se exige la cantidad mínima pero no el importe mínimo.
    for k in (
        "entradas_fuera_minimo",
        "salidas_fuera_minimo",
        "alguna_fuera_minimo",
        "abiertas_bajo_minimo",
        "neto_abiertas_bajo_minimo",
    ):
        del stats[k]
    stats["senales"] = len(seq)
    stats.update(zip(("ocupada", "reentrada", "rechazo_entrada", "rechazo_tramos"), rejection, strict=True))
    return book, stats


def collect(symbols, plan, lev):
    blocks = []
    for i, symbol in enumerate(symbols):
        with np.load(HERE / symbol / f"{plan}-{lev}.npz", allow_pickle=False) as file:
            data = file["rows"]
        data[:, p.SYMBOL] = i
        blocks.append(data)
    return np.concatenate(blocks)


def run(out):
    cfg = json.loads((out / "ejecucion.json").read_text())
    symbols = cfg["simbolos"]
    market = p.read_market("linear", symbols)
    ref = {
        tuple(r[k] for k in ("plan", "modo", "periodo", "regla", "universo")): r["senales"]
        for r in read(out / "resumen.parquet")
        if r["mercado"] == "linear" and r["escenario"] == "base"
    }
    summary = []
    curves = {}
    scopes = {"cartera": None}
    if symbols[0] == "BTCUSDT":
        scopes["BTC"] = 0
    for plan in cfg["planes"]:
        for lev in LEVERAGES:
            rows = collect(symbols, plan, lev)
            for scope, only in scopes.items():
                for period in PERIODS:
                    for mode in MODES["linear"]:
                        for rule in KEY:
                            seq = candidates(rows, mode, period, rule, only)
                            if len(seq) != ref[plan, mode, period, rule, scope]:
                                raise AssertionError("El universo previo al filtro de lotes ha cambiado")
                            for policy in POLICIES:
                                labels = dict(
                                    mercado="linear",
                                    modo=mode,
                                    plan=plan,
                                    periodo=period,
                                    regla=rule,
                                    universo=scope,
                                    apalancamiento=lev,
                                    politica=policy,
                                )
                                book, stat = run_book(rows, seq, market, *WINDOWS[period], lev, policy)
                                summary.append(labels | stat)
                                name = "|".join(map(str, labels.values()))
                                curves[name] = book.curve
                                if scope == "cartera" and policy == "tres_tramos":
                                    save_ledger(
                                        out / "operaciones_lotes" / f"{name.replace('|', '-')}.parquet", book, symbols
                                    )
                                del book
            print("Carteras ajustadas", plan, lev, len(summary), flush=True)
            del rows
    write(out / "contratos.parquet", summary)
    atomic_npz(out / "contratos.npz", **curves)
    atomic_json(
        out / "lotes.json",
        {
            "version": version(),
            "carteras": len(summary),
            "filtros": json.loads((DATA / "instruments-linear.json").read_text()),
        },
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=REPORT)
    parser.add_argument("--ready", action="store_true", help="Prepara oportunidades sin calcular las carteras")
    args = parser.parse_args()
    if args.ready:
        symbols = [s for s in SYMBOLS if (CACHE / "linear" / s / "meta.json").exists()]
    else:
        symbols = json.loads((args.out / "ejecucion.json").read_text())["simbolos"]
    for symbol in symbols:
        prepare(symbol)
    if not args.ready:
        run(args.out)


if __name__ == "__main__":
    main()
