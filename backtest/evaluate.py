"""Consolida carteras, selecciona rangos fuera de 2026 y exporta resultados auditables."""

import argparse
import hashlib
import json
import time
from functools import partial
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from . import execution as e
from . import portfolio as p
from .build import FIELDS, KEY, WINDOWS, atomic_json, atomic_npz, file_for, fingerprint, variants
from .cash import CashReplay
from .metrics import describe, performance
from .spec import BASE_SLIP, CACHE, COMMON, DAY, FEES, GRID, INITIAL, MAIN, MARKETS, PLANS, REPORT, SIZE, START, SYMBOLS


def write(file, rows):
    file.parent.mkdir(exist_ok=True, parents=True)
    table = pa.Table.from_pylist(rows) if isinstance(rows, list) else pa.table(rows)
    pq.write_table(table, file, compression="zstd", compression_level=5)


def load_packs(market, plan, period, scenario, symbols):
    chosen = {}
    for i, s in enumerate(symbols):
        file = file_for(market, s, plan, period, scenario)
        with np.load(file, allow_pickle=False) as pk:
            rows = pk["rows"]
            indexed = np.column_stack([rows, np.full(len(rows), i, dtype=float)])
            ids, offsets, counts = pk["ids"], pk["offsets"], pk["counts"]
            k = 0
            for mode in pk["modes"].tolist():
                for rule in pk["rules"].tolist():
                    chosen.setdefault((mode, rule), []).append((indexed, ids[offsets[k] : offsets[k + 1]], counts[k]))
                    k += 1
    return chosen


def assemble(records):
    parts = [rows[idx] for rows, idx, _ in records]
    return np.concatenate(parts, axis=0), np.stack([c for _, _, c in records], axis=0)


def save_ledger(file, book, symbols):
    t, m = book.trades, book.metrics
    stake = m[:, p.STAKE]

    def moment(v):
        return pa.array(t[:, v].astype(np.int64) * 60, mask=t[:, v] < 0, type=pa.timestamp("s", tz="UTC"))

    labels = np.array(symbols)
    write(
        file,
        dict(
            par=labels[t[:, p.SYMBOL].astype(int)],
            senal_utc=moment(e.DECISION),
            entrada_utc=moment(e.ENTER),
            salida_o_corte_utc=moment(e.EXIT),
            lado=np.where(t[:, e.DIR] == 1, "BUY", "SELL"),
            motivo=np.array(e.REASONS)[t[:, e.WHY].astype(int)],
            apertura=t[:, e.RAW],
            precio_entrada=t[:, e.PRICE],
            nominal=stake,
            cantidad=stake / t[:, e.PRICE],
            t1_utc=moment(e.T1),
            precio_tp1_observado=t[:, e.P1],
            t2_utc=moment(e.T2),
            precio_tp2_observado=t[:, e.P2],
            fraccion_vendida_tp1=m[:, p.PART1],
            fraccion_vendida_tp2=m[:, p.PART2],
            fraccion_final=1 - m[:, p.PART1] - m[:, p.PART2],
            precio_final=m[:, p.FINAL_FILL],
            adx_entrada=t[:, e.A0],
            adx_conf1=t[:, e.A1],
            adx_conf2=t[:, e.A2],
            mae=t[:, e.MAE],
            mfe=t[:, e.MFE],
            retorno_nominal=m[:, p.NET],
            bruto=m[:, p.BEFORE] * stake,
            comision=m[:, p.FEES] * stake,
            deslizamiento=m[:, p.SLIPPAGE] * stake,
            financiacion=m[:, p.FUND] * stake,
            neto=m[:, p.NET] * stake,
            entrada_bajo_minimo=m[:, p.INVALID].astype(bool),
            salida_bajo_minimo=m[:, p.SMALL_TP].astype(bool),
            abierta_bajo_minimo=m[:, p.SMALL_OPEN].astype(bool),
        ),
    )


def filter_counts(totals):
    result = dict(zip(FIELDS, totals.tolist(), strict=True))
    result["sin_capital"] = result["senales"] - int(totals[2:].sum())
    if result["sin_capital"] < 0:
        raise ArithmeticError("Más entradas y bloqueos que señales")
    return result


def per_symbol(book, symbols, counts, labels):
    t, m = book.trades, book.metrics
    result = []
    cursor = 0
    for i, symbol in enumerate(symbols):
        n = int(counts[i, -1])
        a = t[cursor : cursor + n]
        b = m[cursor : cursor + n]
        cursor += n
        if n and not (a[:, p.SYMBOL] == i).all():
            raise ValueError("El orden de símbolos no coincide con los registros")
        net = b[:, p.NET] * b[:, p.STAKE]
        closed = a[:, e.WHY] != e.OPEN
        contribution = b[:, p.STAKE] @ b if n else np.zeros(p.METRICS)
        counters = filter_counts(counts[i])
        result.append(
            labels
            | counters
            | dict(
                par=symbol,
                neto=net.sum(),
                cerradas=int(closed.sum()),
                abiertas=n - int(closed.sum()),
                neto_abiertas=net[~closed].sum(),
                aciertos=int((net[closed] > 1e-10).sum()),
                comisiones=contribution[p.FEES],
                deslizamiento=contribution[p.SLIPPAGE],
                financiacion=contribution[p.FUND],
                tp1=int(np.sum(a[:, e.T1] >= 0)),
                tp2=int(np.sum(a[:, e.T2] >= 0)),
                ventas_tp1=int(np.sum(b[:, p.PART1] > 0)),
                ventas_tp2=int(np.sum(b[:, p.PART2] > 0)),
                peor=net.min() if n else None,
            )
        )
    return result


def stat(labels, book, counters):
    totals = counters.sum(axis=0)
    if len(book.trades) != totals[-1]:
        raise ArithmeticError("Número de entradas incorrecto")
    return labels | filter_counts(totals) | describe(book)


def freeze(train):
    """El único uso de 2025 en la selección es aceptar o rechazar al candidato elegido hasta 2024."""
    if any(row["periodo"] not in ("desarrollo", "validacion") for row in train):
        raise ValueError("Solo se puede seleccionar con datos anteriores a 2026")
    by = {}
    for row in train:
        if row["escenario"] != "base" or row["universo"] != "cartera":
            continue
        key = (row["mercado"], row["modo"], row["plan"])
        by.setdefault(key, {})[(row["periodo"], row["regla"])] = row
    output = []
    for (m, mode, plan), d in by.items():
        scores = []
        for (lo, hi), name in GRID.items():
            r = d["desarrollo", name]
            if r["entradas"] >= 100 and r["pares"] >= 5:
                scores.append((r["retorno"] - r["dd"], name == "actual", -abs(lo - 23) - abs(hi - 34), name))
        if not scores:
            winner, score = None, None
        else:
            score, _, _, winner = max(scores)
        base = d["validacion", "actual"]
        v = d.get(("validacion", winner))
        passed = bool(
            v
            and winner != "actual"
            and v["entradas"] >= 30
            and v["pares"] >= 3
            and v["retorno"] > max(0.0, base["retorno"])
        )
        output.append(
            dict(
                mercado=m,
                modo=mode,
                plan=plan,
                candidatos=len(scores),
                ganador=winner,
                puntuacion=score,
                original_2025=base["retorno"],
                ganador_2025=None if v is None else v["retorno"],
                entradas_2025=v["entradas"] if v else None,
                aceptado=passed,
                congelado=winner if passed else "actual",
            )
        )
    return output


def extra_costs(market, scenario, rule):
    if rule not in KEY:
        return ()
    result = []
    if scenario == "desl_0":
        result.append(("sin_friccion", 0.0, False))
    if scenario == "base":
        result += [("sin_comision", 0.0, True), ("comision_doble", FEES[market] * 2, True)]
        if market == "linear":
            result += [("sin_funding", FEES[market], False), ("taker_5.5pb", 0.00055, True)]
    return result


def one_sale(trades):
    """Escenario spot. Conserva los umbrales de activación y vende todo a la salida del remanente."""
    whole = trades.copy()
    whole[:, [e.T1, e.T2]] = -1
    whole[:, [e.P1, e.P2]] = 0.0
    return whole


def allocate(
    trades,
    counters,
    valuation,
    a,
    b,
    ex,
    market,
    available,
    rule,
    default_fee,
    cost=None,
    funding=True,
    ids=None,
    single=False,
):
    cost = default_fee if cost is None else cost
    sub = trades if ids is None else trades[np.isin(trades[:, p.SYMBOL], ids)]
    counts = counters if ids is None else counters[ids]
    if single:
        sub = one_sale(sub)
    try:
        return p.account(
            sub,
            valuation,
            a,
            b,
            cost,
            ex.slip,
            ex.leverage,
            market == "linear" and funding,
            spot_min=available is not None,
        ), counts
    except p.InsufficientSpotCash:
        if available is None:
            raise
        return available.run(counts, rule, ex, cost, a, b, ids, single)


def study(market, plan, symbols, out, part, selected, valuation, *, spot_min=False):
    """Una unidad de trabajo por perfil. Los libros residen en memoria solo mientras se calculan."""
    dest = out / "detalle" / f"{market}-{plan}-{part}"
    available = CashReplay(plan, symbols, valuation) if spot_min else None
    dest.mkdir(parents=True, exist_ok=True)
    summaries = []
    pairs = []
    daily = {}
    slices = {
        "BTC": np.asarray([0]),
        "cuatro": np.array([i for i, s in enumerate(symbols) if s in COMMON], dtype=int),
    }
    for period, (a, b) in WINDOWS.items():
        if (part == "formacion") != (period in ("desarrollo", "validacion")):
            continue
        for sc, ex in e.experiments(market).items():
            if not variants(plan, period, sc):
                continue
            packs = load_packs(market, plan, period, sc, symbols)
            for (mode, rule), records in packs.items():
                reference = rule in MAIN or rule == selected.get((market, mode, plan))
                labels = dict(
                    mercado=market, modo=mode, plan=plan, periodo=period, escenario=sc, regla=rule, universo="cartera"
                )
                trades, counters = assemble(records)
                fee = FEES[market]

                finance = partial(allocate, trades, counters, valuation, a, b, ex, market, available, rule, fee)
                book, original_counts = finance()
                summaries.append(stat(labels, book, original_counts))
                if sc == "base" or rule in KEY:
                    pairs.extend(per_symbol(book, symbols, original_counts, labels))
                if sc == "base" or (rule in KEY and period in ("completo", "prueba")):
                    name = f"{period}|{mode}|{rule}|{sc}"
                    daily[name] = book.curve
                    if reference:
                        daily[name + "|saldo"] = book.balance
                        daily[name + "|exposicion"] = book.exposure
                if period in ("completo", "prueba") and (
                    (sc == "base" and (rule in KEY or (reference and plan != "Pruebas-1m")))
                    or (sc in ("proteccion_previa", "futuros_10x", "esperar_volumen") and rule in KEY)
                ):
                    save_ledger(
                        out / "operaciones" / f"{market}-{mode}-{plan}-{period}-{sc}-{rule}.parquet", book, symbols
                    )
                if reference and (sc == "base" or (sc in ("proteccion_previa", "futuros_10x") and rule in KEY)):
                    for scope, ids in slices.items():
                        if not ids.size or (scope == "BTC" and symbols[0] != "BTCUSDT"):
                            continue
                        subset, part_counts = finance(ids=ids)
                        summaries.append(stat(labels | {"universo": scope}, subset, part_counts))
                        if rule in KEY and sc == "base":
                            daily[name + "|" + scope] = subset.curve
                if period in ("completo", "prueba"):
                    if market == "spot" and rule in KEY and sc in ("base", "proteccion_previa"):
                        scen = "venta_unica" if sc == "base" else "venta_unica_protegida"
                        single, sale_counts = finance(single=True)
                        summaries.append(stat(labels | {"escenario": scen}, single, sale_counts))
                    for scen, f, include_funding in extra_costs(market, sc, rule):
                        other, cost_counts = finance(f, include_funding)
                        summaries.append(stat(labels | {"escenario": scen}, other, cost_counts))
            del packs
    write(dest / "resumen.parquet", summaries)
    write(dest / "pares.parquet", pairs)
    atomic_npz(dest / "curvas.npz", **daily)
    return summaries


def benchmark(symbols, out):
    """Compra al primer inicio diario disponible. El capital por asignar se queda en efectivo."""
    if not (CACHE / "spot" / symbols[0] / "valuation.npz").exists():
        return
    rows = []
    series = {}
    for period, (start, stop) in WINDOWS.items():
        section = slice((start - START) // DAY, (stop - START) // DAY)
        changes = []
        for s in symbols:
            with np.load(CACHE / "spot" / s / "valuation.npz") as file:
                x = file["opens"][section]
                close = file["closes"][section]
            finite = np.flatnonzero(np.isfinite(x))
            pnl = np.zeros(len(close))
            if len(finite):
                first = finite[0]
                ratio = close[first:] * (1 - BASE_SLIP) / (x[first] * (1 + BASE_SLIP))
                pnl[first:] = ratio - 1 - FEES["spot"] * (1 + ratio)
            changes.append(pnl)
        changes = np.array(changes)
        portfolios = {
            "efectivo": np.zeros(changes.shape[1]),
            "cesta_1": SIZE * changes.sum(axis=0),
            "cesta_100": changes.mean(axis=0),
        }
        if "BTCUSDT" in symbols:
            btc = changes[symbols.index("BTCUSDT")]
            portfolios.update(btc_1=SIZE * btc, btc_100=btc)
        if set(COMMON).issubset(symbols):
            core = changes[[symbols.index(s) for s in COMMON]]
            portfolios.update(cuatro_1=SIZE * core.sum(axis=0), cuatro_100=core.mean(axis=0))
        for key, deltas in portfolios.items():
            curve = INITIAL * (1 + deltas)
            series[period + "|" + key] = curve
            rows.append(dict(periodo=period, referencia=key) | performance(curve))
    write(out / "referencias.parquet", rows)
    atomic_npz(out / "referencias.npz", **series)


def metadata(markets, symbols, out):
    audit = []
    stages = []
    forward = []
    ver = fingerprint()
    for m in markets:
        for s in symbols:
            d = json.loads((CACHE / m / s / "meta.json").read_text())
            if d["version"] != ver:
                raise RuntimeError(f"Resultados de otro motor en {m} {s}")
            key = dict(mercado=m, par=s)
            for name, stats in d["audit"].items():
                row = dict(
                    compared=0,
                    mismatch=0,
                    repaired=0,
                    maxdiff=0.0,
                    unfilled=0,
                    internal_missing=0,
                    no_mark=0,
                    max_gap_hours=0.0,
                    first_disagreement="",
                )
                audit.append(key | dict(serie=name) | row | stats)
            stages.extend(key | v for v in d["funnel"])
            forward.extend(key | v for v in d["forward"])
    write(out / "datos.parquet", audit)
    write(out / "filtros.parquet", stages)
    write(out / "horizontes.parquet", forward)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=REPORT)
    parser.add_argument("--markets", nargs="+", choices=MARKETS, default=MARKETS)
    parser.add_argument("--symbols", nargs="+", choices=SYMBOLS, default=SYMBOLS)
    parser.add_argument("--plans", nargs="+", choices=PLANS, default=PLANS)
    parser.add_argument("--resume", action="store_true", help="Reutiliza perfiles ya evaluados del mismo estudio")
    parser.add_argument(
        "--minimo-spot",
        action="store_true",
        help="Repite en spot10 con el mínimo de 10 USDT y los parciales del bot actualizado",
    )
    args = parser.parse_args()
    t = time.monotonic()
    out, markets, symbols = args.out, args.markets, args.symbols
    if args.minimo_spot:
        markets = ("spot",)
        out = out / "spot10"
    out.mkdir(exist_ok=True, parents=True)
    metadata(markets, symbols, out)
    profile = dict(
        minimo_spot=args.minimo_spot,
        mercados=list(markets),
        simbolos=list(symbols),
        planes=list(args.plans),
        version=fingerprint(),
        analisis=hashlib.sha256(
            Path(__file__).read_bytes()
            + Path(p.__file__).read_bytes()
            + Path(__file__).with_name("cash.py").read_bytes()
            + Path(__file__).with_name("metrics.py").read_bytes()
            + Path(__file__).parents[1].joinpath("bot", "spot.py").read_bytes()
        ).hexdigest(),
    )
    record = out / "ejecucion.json"
    if args.resume and (not record.exists() or json.loads(record.read_text()) != profile):
        raise ValueError("No se pueden mezclar ejecuciones distintas")
    atomic_json(record, profile)
    res = []
    selected = {}
    for part in ["formacion", "evaluacion"]:
        for m in markets:
            val = p.read_market(m, symbols)
            for plan in args.plans:
                dest = out / "detalle" / f"{m}-{plan}-{part}"
                if args.resume and (dest / "curvas.npz").exists():
                    rows = pq.read_table(dest / "resumen.parquet").to_pylist()
                else:
                    rows = study(m, plan, symbols, out, part, selected, val, spot_min=args.minimo_spot)
                res.extend(rows)
                print(part, m, plan, len(rows), round(time.monotonic() - t, 1), "s", flush=True)
        if part == "formacion":
            frozen = freeze(res)
            atomic_json(out / "seleccion.json", frozen)
            selected = {(r["mercado"], r["modo"], r["plan"]): r["congelado"] for r in frozen}
            print("Elección guardada antes de evaluar la prueba de 2026", flush=True)
    write(out / "resumen.parquet", res)
    if "spot" in markets:
        benchmark(symbols, out)
    print("Carteras evaluadas", len(res), flush=True)


if __name__ == "__main__":
    main()
