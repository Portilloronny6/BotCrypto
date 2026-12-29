"""Contrastes emparejados, calendario, regímenes y validación temporal de los filtros."""

import argparse
import json
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq

from .build import atomic_json
from .download import load
from .evaluate import freeze, write
from .metrics import div, performance, returns
from .spec import DAY, GRID, INITIAL, MAIN, MODES, PERIODS, REPORT, START

SEED, REPETITIONS = 29122026, 10000
BLOCKS = (14, 60)
YEARLY = ("2022", "2023", "2024", "validacion", "prueba")
INDEX = ("mercado", "modo", "plan")


def read(path):
    return pq.read_table(path).to_pylist()


def key(row):
    return tuple(row[k] for k in INDEX)


def holm(p):
    """Pruebas bilaterales, algoritmo de Holm. Conserva los empates y el orden de entrada."""
    p = np.asarray(p, float)
    if np.any((p < 0) | (p > 1)) or not np.isfinite(p).all():
        raise ValueError("Valores p imposibles")
    order = np.argsort(p, kind="stable")
    adjusted = np.empty_like(p)
    adjusted[order] = np.minimum(1, np.maximum.accumulate(p[order] * np.arange(len(p), 0, -1)))
    return adjusted


def indices_for(n, block, repeats, seed=SEED):
    """Mismos días simulados para todas las estrategias de cada contraste."""
    if not 0 < block <= n or repeats < 1:
        raise ValueError("Dimensiones inválidas")
    rng = np.random.default_rng([seed, n, block])
    return rng.integers(0, n, size=(repeats, (n + block - 1) // block), dtype=np.int32)


def totals(logs, block, idx):
    """Suma exacta en bloques circulares. El bloque final se recorta al horizonte original."""
    n = len(logs)
    if idx.shape[1] != (n + block - 1) // block:
        raise ValueError("El remuestreo no corresponde al horizonte")
    v = np.r_[0.0, np.cumsum(np.r_[logs, logs[: block - 1]])]
    full, last = divmod(n, block)
    roll = v[block:] - v[:-block]
    sums = roll[idx[:, :full]].sum(axis=1)
    if last:
        starts = idx[:, -1]
        sums += v[starts + last] - v[starts]
    return sums


def log_daily(curve):
    if np.any(curve <= 0) or not np.isfinite(curve).all():
        raise ValueError("Capital no positivo o sin dato")
    return np.diff(np.log(np.r_[INITIAL, curve]))


def paired(a, b, block, idx):
    """El signo siempre indica alternativa menos referencia. Acumula retornos compuestos."""
    if a.shape != b.shape or a.ndim != 1:
        raise ValueError("Las carteras requieren el mismo calendario")
    x, y = log_daily(a), log_daily(b)
    first, second = totals(x, block, idx), totals(y, block, idx)
    gap = (y - x).sum()
    diff = np.exp(second) - np.exp(first)
    centered = (second - first) - gap
    # El nulo es una diferencia logarítmica diaria de media cero.
    different = int(np.sum(np.abs(y - x) > 1e-12))
    varying = bool((y - x).std() > 1e-14)
    p = (np.sum(np.abs(centered) >= abs(gap)) + 1) / (len(idx) + 1) if varying else 1.0
    q1, med, q3 = np.quantile(diff, [0.025, 0.5, 0.975])
    return dict(
        dias=len(a),
        bloques_completos=len(a) // block,
        dias_distintos=different,
        delta=(b[-1] - a[-1]) / INITIAL,
        limite_inf=q1,
        mediana=med,
        limite_sup=q3,
        fraccion_mejora=float(np.mean(diff > 1e-12)),
        p=float(p),
        variacion=varying,
    )


def adjust(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[row["periodo"], row["contraste"], row["bloque"]].append(row)
    for group in groups.values():
        ps = holm([r["p"] for r in group])
        for r, v in zip(group, ps, strict=True):
            r.update(p_holm=v, comparaciones=len(group))
    return rows


def primary(out):
    """Holm para las versiones actuales y control exploratorio frente al efectivo."""
    meta = json.loads((out / "remuestreo.json").read_text())
    revised = json.loads((out / "spot10" / "remuestreo.json").read_text())
    for k in ("semilla", "bloques", "repeticiones"):
        if meta[k] != revised[k]:
            raise ValueError(f"Remuestreos incompatibles, revisar {k}")
    rows = read(out / "spot10" / "incertidumbre.parquet")
    rows += [r for r in read(out / "incertidumbre.parquet") if r["mercado"] == "linear"]
    comparisons = []
    indices = {}
    for r in rows:
        if r["contraste"] != "rango":
            continue
        m, mode, plan = key(r)
        period, block = r["periodo"], r["bloque"]
        base = out / "spot10" if m == "spot" else out
        with np.load(base / "detalle" / f"{m}-{plan}-evaluacion" / "curvas.npz", allow_pickle=False) as pack:
            actual = pack[f"{period}|{mode}|actual|base"]
        if (len(actual), block) not in indices:
            indices[len(actual), block] = indices_for(len(actual), block, meta["repeticiones"], meta["semilla"])
        stat = paired(np.full_like(actual, INITIAL), actual, block, indices[len(actual), block])
        comparisons.append(
            {k: r[k] for k in (*INDEX, "periodo", "bloque")} | dict(contraste="efectivo", regla="actual") | stat
        )
    merged = adjust(rows + comparisons)
    expected = len({key(r) for r in merged})
    if not expected or any(r["comparaciones"] != expected for r in merged):
        raise ArithmeticError("Faltan pruebas en alguna familia")
    write(out / "incertidumbre_conjunta.parquet", merged)
    return expected


def dates(start, n):
    if start % DAY:
        raise ValueError("Corte fuera de la medianoche UTC")
    return (np.arange(n) + start // DAY).astype("datetime64[D]")


def intervals(curve, ts):
    """Rendimientos por calendario sin volver a iniciar la cartera a principios de cada mes."""
    out = []
    for unit in ["M", "Y"]:
        values = ts.astype("datetime64[" + unit + "]")
        bounds = np.r_[0, np.flatnonzero(values[1:] != values[:-1]) + 1, len(values)]
        for lo, hi in zip(bounds[:-1], bounds[1:], strict=True):
            sub = curve[lo:hi]
            origin = curve[lo - 1] if lo else INITIAL
            met = performance(sub, origin)
            out.append(
                dict(
                    frecuencia=unit,
                    fecha=str(values[lo]),
                    dias=int(hi - lo),
                    capital_inicial=origin,
                    capital_final=sub[-1],
                    neto=sub[-1] - origin,
                    retorno=met["retorno"],
                    dd=met["dd"],
                    peor_dia=met["peor_dia"],
                )
            )
    return out


def environment(days):
    """Clasificaciones descriptivas de BTC con datos hasta el día anterior."""
    btc = load("spot", "BTCUSDT", "1d")
    t = START + np.arange(days) * DAY
    close_time = btc[:, 0] + DAY
    ix = np.searchsorted(close_time, t)
    if (
        ix.min() < 90
        or ix.max() >= len(btc)
        or not np.all(close_time[ix] == t)
        or not np.all(close_time[ix - 90] == t - 90 * DAY)
    ):
        raise ValueError("Historial diario de BTC incompleto para clasificar el mercado")
    prices = btc[:, 4]
    momentum = prices[ix] / prices[ix - 90] - 1
    daily = np.diff(np.log(prices))
    vol = np.lib.stride_tricks.sliding_window_view(daily, 30)[ix - 30].std(axis=1, ddof=1) * np.sqrt(365)
    return {
        "BTC_90d": np.select([momentum > 0.10, momentum < -0.10], ["subida", "caida"], default="lateral"),
        "volatilidad_30d": np.where(vol > 0.60, "alta", "moderada"),
    }


def across_states(curve, env):
    daily = returns(curve)
    changes = np.diff(np.r_[INITIAL, curve])
    for name, state in env.items():
        for label in np.unique(state):
            sel = state == label
            yield dict(
                criterio=name,
                segmento=str(label),
                dias=int(sel.sum()),
                neto=changes[sel].sum(),
                media_diaria=daily[sel].mean(),
                peor_dia=daily[sel].min(),
                dias_ganadores=int((daily[sel] > 0).sum()),
            )


def walk_forward(info, data, pairs, curves, mode):
    """Sensibilidad adicional. Reentrena anualmente con carteras reiniciadas y encadenadas."""
    table = {
        (r["periodo"], r["regla"]): r
        for r in data
        if r["modo"] == mode and r["escenario"] == "base" and r["universo"] == "cartera"
    }
    active = defaultdict(set)
    for row in pairs:
        if row["modo"] == mode and row["escenario"] == "base" and row["entradas"]:
            active[row["periodo"], row["regla"]].add(row["par"])
    if not all((y, "actual") in table for y in YEARLY):
        return []
    out = []
    for i in [2, 3, 4]:
        test = YEARLY[i]
        validation = YEARLY[i - 1]
        train = YEARLY[: i - 1]
        pseudo = []
        for rule in GRID.values():
            # Esta prueba secundaria cierra los libros al cambiar de año, incluso en desarrollo.
            pieces = []
            start = INITIAL
            for y in train:
                period = curves[f"{y}|{mode}|{rule}|base"] * (start / INITIAL)
                start = period[-1]
                pieces.append(period)
            stats = performance(np.concatenate(pieces))
            pseudo.append(
                info
                | dict(
                    periodo="desarrollo",
                    regla=rule,
                    escenario="base",
                    universo="cartera",
                    retorno=stats["retorno"],
                    dd=stats["dd"],
                    entradas=sum(table[y, rule]["entradas"] for y in train),
                    pares=len(set().union(*(active[y, rule] for y in train))),
                )
            )
            pseudo.append(table[validation, rule] | dict(periodo="validacion"))
        sel = freeze(pseudo)[0]
        pick = sel["congelado"]
        orig, choice = table[test, "actual"], table[test, pick]
        out.append(
            info
            | dict(
                inicio=2022,
                fin_desarrollo=2020 + i,
                validacion=2021 + i,
                prueba=2022 + i,
                candidatos=sel["candidatos"],
                ganador=sel["ganador"],
                aceptado=sel["aceptado"],
                congelado=pick,
                retorno_actual=orig["retorno"],
                retorno_elegido=choice["retorno"],
                delta=choice["retorno"] - orig["retorno"],
                dd_actual=orig["dd"],
                dd_elegido=choice["dd"],
                entradas=choice["entradas"],
            )
        )
    return out


def aggregate_filters(rows, summary):
    count = defaultdict(lambda: defaultdict(int))
    for row in rows:
        k = (*key(row), row["periodo"])
        d = count[k]
        for name, value in row.items():
            if isinstance(value, int) and name != "primer_cierre":
                d[name] += value
    lookup = {
        (*key(r), r["periodo"], r["regla"]): r
        for r in summary
        if r["escenario"] == "base" and r["universo"] == "cartera"
    }
    output = []
    for k, d in count.items():
        if (*k, "actual") not in lookup:
            continue
        a, b, c = (lookup[*k, rule] for rule in ("actual", "sin_rango", "sin_adx"))
        n = d["pendientes_mtf"]
        omitted = d["bajo"] + d["alto"] + d["mixto"]
        if not (
            a["senales"] == d["pasa"] == n - omitted
            and omitted == d["falla_raiz"] + d["falla_confirmacion"] + d["fallan_ambas"]
            and b["senales"] == n
            and c["senales"] == d["colores_mtf"]
        ):
            raise AssertionError(f"El árbol de filtros no cuadra para {k}")
        output.append(
            dict(zip((*INDEX, "periodo"), k, strict=True))
            | dict(d)
            | dict(
                excluidas=omitted,
                rechazo_rango=div(omitted, n),
                rechazo_pendiente=div(d["colores_mtf"] - n, d["colores_mtf"]),
                rechazo_adx_total=div(d["colores_mtf"] - d["pasa"], d["colores_mtf"]),
                rachas_actual=a["rachas"],
                rachas_sin_rango=b["rachas"],
                entradas_actual=a["entradas"],
                entradas_sin_rango=b["entradas"],
                entradas_sin_adx=c["entradas"],
                ocupada_actual=a["ocupada"],
                ocupada_sin_rango=b["ocupada"],
                reentrada_actual=a["reentrada"],
                reentrada_sin_rango=b["reentrada"],
                delta_entradas=b["entradas"] - a["entradas"],
                delta_neto=b["neto"] - a["neto"],
                delta_retorno=b["retorno"] - a["retorno"],
            )
        )
    return output


def forward_summary(rows):
    groups = defaultdict(lambda: defaultdict(float))
    names = (*INDEX, "periodo", "velas", "grupo")
    for row in rows:
        d = groups[tuple(row[k] for k in names)]
        for x in ["suma", "n", "positivas"]:
            d[x] += row[x]
    return [
        dict(zip(names, k, strict=True))
        | dict(rachas=int(d["n"]), retorno_medio=div(d["suma"], d["n"]), positivas=div(d["positivas"], d["n"]))
        for k, d in groups.items()
    ]


def threshold_stability(rows, selected):
    r = {(x["periodo"], x["regla"]): x for x in rows if x["escenario"] == "base" and x["universo"] == "cartera"}
    out = []
    for (lo, hi), rule in GRID.items():
        base = r["completo", rule]
        x = r["prueba", rule]
        years = [r[p, rule]["retorno"] for p in YEARLY if (p, rule) in r]
        beating = [r[p, rule]["retorno"] > r[p, "actual"]["retorno"] for p in YEARLY if (p, rule) in r]
        out.append(
            dict(
                min_exclusivo=lo,
                max_inclusivo=hi,
                regla=rule,
                seleccion=rule == selected,
                desarrollo=r["desarrollo", rule]["retorno"],
                validacion=r["validacion", rule]["retorno"],
                prueba=x["retorno"],
                dd_prueba=x["dd"],
                entradas_prueba=x["entradas"],
                completo=base["retorno"],
                dd=base["dd"],
                entradas=base["entradas"],
                anos_positivos=sum(v > 0 for v in years),
                anos_mejores=sum(beating),
            )
        )
    return out


def run(out, repetitions=REPETITIONS):
    cfg = json.loads((out / "ejecucion.json").read_text())
    selected = {key(row): row["congelado"] for row in json.loads((out / "seleccion.json").read_text())}
    summary = read(out / "resumen.parquet")
    rows_by = defaultdict(list)
    for row in summary:
        rows_by[key(row)].append(row)
    write(out / "embudo.parquet", aggregate_filters(read(out / "filtros.parquet"), summary))
    write(out / "retorno_posterior.parquet", forward_summary(read(out / "horizontes.parquet")))
    indices = {}
    regimes = []
    calendar = []
    comparisons = []
    walk = []
    grid = []
    labels = None
    for m in cfg["mercados"]:
        for plan in cfg["planes"]:
            catalogs = {}
            data = []
            for part in ["formacion", "evaluacion"]:
                base = out / "detalle" / f"{m}-{plan}-{part}"
                with np.load(base / "curvas.npz") as file:
                    catalogs.update({name: file[name] for name in file.files if name.endswith("|base")})
                data.extend(read(base / "pares.parquet"))
            for direction in MODES[m]:
                id_ = (m, direction, plan)
                info = dict(zip(INDEX, id_, strict=True))
                rows = rows_by[id_]
                pick = selected[id_]
                walk.extend(walk_forward(info, rows, data, catalogs, direction))
                grid.extend(info | s for s in threshold_stability(rows, pick))
                for period in ("prueba", "completo"):
                    lab = info | dict(periodo=period)

                    def curve(rule, d=direction, p=period, book=catalogs):
                        return book[f"{p}|{d}|{rule}|base"]

                    base = curve("actual")
                    n = len(base)
                    ts = dates(PERIODS[period][0], n)
                    for rule in dict.fromkeys((*MAIN, pick)):
                        active = lab | dict(regla=rule)
                        calendar.extend(active | rec for rec in intervals(curve(rule), ts))
                        if period == "completo":
                            if labels is None:
                                labels = environment(n)
                            regimes.extend(active | rec for rec in across_states(curve(rule), labels))
                    for block in BLOCKS:
                        if n < block:
                            continue
                        k = (period, block)
                        if k not in indices:
                            indices[k] = indices_for(n, block, repetitions)
                        for name, rule in [("rango", "sin_rango"), ("adx_completo", "sin_adx"), ("seleccion", pick)]:
                            compared = curve(rule)
                            stat = paired(base, compared, block, indices[k])
                            comparisons.append(lab | dict(contraste=name, regla=rule, bloque=block) | stat)
            print("Contrastes", m, plan, flush=True)
    write(out / "incertidumbre.parquet", adjust(comparisons))
    write(out / "calendario.parquet", calendar)
    write(out / "regimen.parquet", regimes)
    write(out / "rangos.parquet", grid)
    if walk:
        write(out / "progresivo.parquet", walk)
    atomic_json(
        out / "remuestreo.json",
        dict(
            semilla=SEED,
            bloques=BLOCKS,
            repeticiones=repetitions,
            contrastes=len(comparisons),
            familias=len({(r["periodo"], r["contraste"], r["bloque"]) for r in comparisons}),
            fecha_utc=datetime.now(UTC).isoformat(),
        ),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=REPORT)
    parser.add_argument("--repeticiones", type=int, default=REPETITIONS)
    args = parser.parse_args()
    run(args.out, args.repeticiones)


if __name__ == "__main__":
    main()
