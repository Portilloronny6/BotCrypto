"""Descompone el cambio de entradas, el peso de cada par y la viabilidad por tamaño."""

import argparse
import json
import time
from pathlib import Path

import numpy as np

from . import execution as e
from . import portfolio as p
from .build import KEY, WINDOWS, fingerprint
from .evaluate import assemble, load_packs, write
from .inference import key, read
from .metrics import div, performance
from .spec import BASE_SLIP, FEES, INITIAL, MODES, Q1, Q2, REPORT, SIZE, stamp

CAPITALS = (1000, 2500, 3000, 5000, 10000)
BANDS = (15, 18, 20, 23, 28, 34, 40, 50)


def code(trades):
    """Clave completa de coincidencia. El par, la decisión y el sentido deben ser idénticos."""
    return (trades[:, e.DECISION].astype(np.int64) * 1024 + trades[:, p.SYMBOL].astype(np.int64)) * 2 + (
        trades[:, e.DIR] == 1
    )


def groups(trades):
    adx = trades[:, e.A0 : e.A2 + 1]
    low = adx <= 23
    high = adx > 34
    where = low | high
    kind = low.any(axis=1).astype(int) + 2 * high.any(axis=1)
    frame = where[:, 0].astype(int) + 2 * where[:, 1:].any(axis=1)
    return kind, frame


def subset(book, sel):
    t, m = book.trades[sel], book.metrics[sel]
    open_ = t[:, e.WHY] == e.OPEN
    pnl = m[:, p.STAKE] * m[:, p.NET]
    n = len(pnl)
    return dict(
        entradas=n,
        ganadoras=int(np.count_nonzero(pnl > 1e-10)),
        abiertas=int(open_.sum()),
        neto=pnl.sum(),
        neto_abiertas=pnl[open_].sum(),
        nominal=m[:, p.STAKE].sum(),
        media_nominal=div(pnl.sum(), m[:, p.STAKE].sum()),
        mediana_nominal=np.median(m[:, p.NET]) if n else None,
        duracion_media_h=div((t[:, e.EXIT] - t[:, e.ENTER] + 1).sum(), n * 60),
        tp1=int((t[:, e.T1] >= 0).sum()),
        tp2=int((t[:, e.T2] >= 0).sum()),
        comisiones=(m[:, p.FEES] @ m[:, p.STAKE]) if n else 0.0,
        acierto_marcado=div(int((pnl > 1e-10).sum()), n),
    )


def decompose(a, b):
    ca, cb = code(a.trades), code(b.trades)
    if len(np.unique(ca)) != len(ca) or len(np.unique(cb)) != len(cb):
        raise AssertionError("Múltiples entradas con la misma clave")
    _, ia, ib = np.intersect1d(ca, cb, assume_unique=True, return_indices=True)
    # Con idéntica apertura, la regla de ADX no puede afectar los umbrales de salida.
    if not np.array_equal(a.trades[ia, : e.A0], b.trades[ib, : e.A0]):
        raise AssertionError("Operaciones comunes con recorridos distintos")
    # Los mínimos pueden cambiar las fracciones si las carteras ya tienen saldos diferentes.
    identical = (a.metrics[ia, p.PART1 : p.PART2 + 1] == b.metrics[ib, p.PART1 : p.PART2 + 1]).all(axis=1)
    if not np.allclose(a.metrics[ia[identical], p.NET], b.metrics[ib[identical], p.NET], rtol=0, atol=1e-12):
        raise AssertionError("Operaciones comunes con las mismas fracciones y retornos unitarios distintos")
    left = np.ones(len(ca), bool)
    right = np.ones(len(cb), bool)
    left[ia] = False
    right[ib] = False
    kind, frame = groups(b.trades)
    if kind[ib].any() or groups(a.trades)[0].any():
        raise AssertionError("La regla original incluye señales fuera del rango")
    shared_a = subset(a, ia)
    shared_b = subset(b, ib)
    out = [dict(grupo="coincidentes", impacto=shared_b["neto"] - shared_a["neto"]) | shared_b]
    displaced = subset(a, left)
    out.append(dict(grupo="desplazadas", impacto=-displaced["neto"]) | displaced)
    for i, group in enumerate(("reordenadas", "bajo", "alto", "mixto")):
        selected = subset(b, right & (kind == i))
        out.append(dict(grupo=group, impacto=selected["neto"]) | selected)
    if not np.isclose(sum(row["impacto"] for row in out), b.curve[-1] - a.curve[-1], atol=1e-7):
        raise ArithmeticError("No concilia la atribución por entrada")
    bins = []
    root = np.searchsorted(np.array(BANDS), b.trades[:, e.A0], side="left")
    for number, name in enumerate(("pasa", "solo_raiz", "solo_confirmacion", "ambas")):
        bins.append(dict(criterio="intervalo", grupo=name) | subset(b, frame == number))
    for number, (lo, hi) in enumerate(zip((0, *BANDS), (*BANDS, 100), strict=True)):
        bins.append(dict(criterio="adx_raiz", grupo=f"{lo}_{hi}") | subset(b, root == number))
    return out, bins


def order_check(trades, metrics, market, spot, capital):
    """Diagnóstico estático. No usa los precios futuros para permitir ni rechazar una entrada."""
    lots = market.filters[trades[:, p.SYMBOL].astype(int)]
    minimum, step, floor = lots.T
    entry = trades[:, e.PRICE]
    stake = metrics[:, p.STAKE] * (capital / INITIAL)
    if np.any(step <= 0):
        raise ValueError("Paso de cantidad inviable")

    def rounded(x):
        return np.floor(x / step + 1e-10) * step

    def passes(q, x, reduce=False):
        size_ok = (q > 0) & (q + step * 1e-9 >= floor)
        return size_ok if reduce and not spot else size_ok & (q * x + 1e-10 >= minimum)

    q = rounded(stake / entry)
    valid = passes(q, entry)
    # Hipótesis conservadora para el inventario spot al descontar la comisión en activo base.
    stock = rounded(q * (1.0 - FEES["spot"])) if spot else q
    a = rounded(stock * Q1)
    b = rounded(stock * Q2)
    remain = rounded(stock - a - b)
    sign = trades[:, e.DIR]
    # Viabilidad ex ante a precios objetivo, con el último 20 % a precio de entrada.
    feasible = (
        valid
        & passes(a, entry * (1 + sign * e.TP1), True)
        & passes(b, entry * (1 + sign * e.TP2), True)
        & passes(remain, entry, True)
    )
    one = trades[:, e.T1] >= 0
    two = trades[:, e.T2] >= 0
    short1 = valid & one & ~passes(a, trades[:, e.P1], True)
    short2 = valid & two & ~passes(b, trades[:, e.P2], True)
    left = rounded(stock - one * a - two * b)
    final = valid & (trades[:, e.WHY] != e.OPEN) & ~passes(left, trades[:, e.LAST], True)
    return dict(
        capital=capital,
        nominal_inicial=capital * SIZE,
        entradas=len(trades),
        entrada_inviable=int((~valid).sum()),
        tres_tramos_viables=int(feasible.sum()),
        frac_viable=div(int(feasible.sum()), len(trades)),
        tp1_inviable=int(short1.sum()),
        tp2_inviable=int(short2.sum()),
        final_inviable=int(final.sum()),
        alguna_inviable=int((~valid | short1 | short2 | final).sum()),
    )


def top_positions(book, symbols, limit=8):
    t, m = book.trades, book.metrics
    pnl = m[:, p.NET] * m[:, p.STAKE]
    open_ = t[:, e.WHY] == e.OPEN
    ordered = np.argsort(pnl)
    # Incluye todas las abiertas, aunque no figuren entre los extremos.
    ids = np.unique(np.r_[ordered[:limit], ordered[-limit:], np.flatnonzero(open_)])
    for i in ids:
        yield dict(
            par=symbols[int(t[i, p.SYMBOL])],
            lado="BUY" if t[i, e.DIR] == 1 else "SELL",
            apertura=stamp(t[i, e.ENTER]),
            salida_o_corte=stamp(t[i, e.EXIT]),
            motivo=e.REASONS[int(t[i, e.WHY])],
            precio=t[i, e.PRICE],
            ultimo=m[i, p.FINAL_FILL],
            horas=(t[i, e.EXIT] - t[i, e.ENTER] + 1) / 60,
            adx=t[i, e.A0],
            mae=t[i, e.MAE],
            mfe=t[i, e.MFE],
            neto=pnl[i],
            retorno_nominal=m[i, p.NET],
        )


def leave_one_out(books, market, symbols, start, end, venue, spot_min=False):
    """Recalcula saldos y cantidades por completo. Las posiciones de un par no cambian las señales de otros."""
    for i, s in enumerate(symbols):
        row = {"omitido": s}
        for name, all_trades in zip(KEY, books, strict=True):
            trades = all_trades.trades
            sub = trades[trades[:, p.SYMBOL] != i]
            book = p.account(
                sub, market, start, end, FEES[venue], BASE_SLIP, funding=venue == "linear", spot_min=spot_min
            )
            perf = performance(book.curve)
            row[name] = perf["retorno"]
            row["dd_" + name] = perf["dd"]
        row["delta"] = row["sin_rango"] - row["actual"]
        yield row


def run(out):
    start_time = time.monotonic()
    cfg = json.loads((out / "ejecucion.json").read_text())
    if cfg["version"] != fingerprint():
        raise ValueError("Incompatibilidad de versiones")
    symbols = cfg["simbolos"]
    spot_min = cfg.get("minimo_spot", False)
    summaries = {
        (*key(row), row["periodo"], row["regla"]): row
        for row in read(out / "resumen.parquet")
        if row["universo"] == "cartera" and row["escenario"] == "base" and row["regla"] in KEY
    }
    files = {name: [] for name in ("atribucion", "tramos", "minimos", "extremos", "exclusiones")}
    for m in cfg["mercados"]:
        val = p.read_market(m, symbols)
        for plan in cfg["planes"]:
            for period in ("prueba", "completo"):
                start, end = WINDOWS[period]
                packs = load_packs(m, plan, period, "base", symbols)
                for mode in MODES[m]:
                    common = dict(mercado=m, modo=mode, plan=plan, periodo=period)
                    books = []
                    for rule in KEY:
                        label = common | dict(regla=rule)
                        trades, _ = assemble(packs[mode, rule])
                        book = p.account(
                            trades, val, start, end, FEES[m], BASE_SLIP, funding=m == "linear", spot_min=spot_min
                        )
                        books.append(book)
                        source = summaries[m, mode, plan, period, rule]
                        if source["entradas"] != len(trades) or abs(source["capital_final"] - book.curve[-1]) > 1e-7:
                            raise ValueError("No concilia el libro original")
                        files["extremos"].extend(label | r for r in top_positions(book, symbols))
                        for capital in (int(INITIAL),) if spot_min else CAPITALS:
                            files["minimos"].append(
                                label | order_check(book.trades, book.metrics, val, m == "spot", capital)
                            )
                    attribution, bins = decompose(*books)
                    files["atribucion"].extend(common | r for r in attribution)
                    files["tramos"].extend(common | r for r in bins)
                    files["exclusiones"].extend(
                        common | r for r in leave_one_out(books, val, symbols, start, end, m, spot_min)
                    )
                    del books, book, trades
                del packs
            print("Atribución", m, plan, round(time.monotonic() - start_time, 1), "s", flush=True)
    for stem, rows in files.items():
        write(out / (stem + ".parquet"), rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=REPORT)
    run(parser.parse_args().out)


if __name__ == "__main__":
    main()
