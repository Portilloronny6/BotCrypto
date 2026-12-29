"""Empaqueta el informe interactivo del proyecto con todos los datos necesarios para abrirlo sin conexión."""

import argparse
import json
from pathlib import Path

import numpy as np

from .build import KEY, WINDOWS
from .spec import COMMON, INITIAL, PLANS, REPORT, stamp
from .study import BENCH_LABEL, CORE, MODES, OUT, PERIOD_LABEL, PROFILES, RULE_LABEL, SCENARIOS, Study, label

SUMMARY = """entradas cerradas abiertas neto retorno dd senales acierto neto_cerradas neto_abiertas
    bruto comisiones deslizamiento financiacion acierto_marcado tp1 tp2 ventas_tp1 ventas_tp2 abiertas_bajo_minimo
    liquidaciones peor_op horas_mediana horas_p95 horas_max rotacion margen_extra_pb comision_equilibrio_pb
    factor_beneficio pf_marcado exposicion_media tiempo_invertido max_simultaneas pares_positivos pares
    volatilidad cagr sharpe sortino peor_dia cvar_95 max_adverso media_sobre_nominal mediana_op
    saldo_realizado capital_final rachas ocupada reentrada alguna_fuera_minimo dias_bajo_maximo sin_capital
    entradas_fuera_minimo salidas_fuera_minimo nominal_minimo nominal_medio""".split()
LABELS = {"mercado", "modo", "plan", "periodo", "escenario", "universo"}


def compact(row, cols=None):
    if row is None:
        return None
    return {
        k: (round(row[k], 9) if isinstance(row[k], float) else row[k]) for k in (cols or row.keys()) if k not in LABELS
    }


def curve(values):
    return np.round(values - INITIAL, 5).tolist()


def window(st, mode, plan, period):
    def group(name, **conds):
        return [compact(x) for x in st.rows(name, mode, plan, period, **conds)]

    def book(rule, scope="cartera"):
        return compact(st.result(mode, plan, period, rule, scope=scope), SUMMARY)

    comparison = {}
    for scenario, title in SCENARIOS.items():
        rows = []
        for k in KEY:
            source = st.data.get((mode, plan, period, k, scenario, "cartera"))
            if not source:
                break
            rows.append(
                compact(
                    source,
                    [
                        "neto",
                        "dd",
                        "entradas",
                        "liquidaciones",
                        "alguna_fuera_minimo",
                        "sin_capital",
                        "entradas_demoradas",
                        "demora_total_min",
                        "demora_max_min",
                    ],
                )
            )
        if len(rows) == len(KEY):
            comparison[title] = rows
    common = {}
    for scope in ("BTC", "cuatro") if set(COMMON).issubset(st.symbols) else ("BTC",):
        if (mode, plan, period, "actual", "base", scope) in st.data:
            common[scope] = [book(k, scope) for k in KEY]
    if "cuatro" in common and period == "completo" and (mode, plan, "comun", "actual", "base", "cuatro") in st.data:
        common["comun"] = [compact(st.result(mode, plan, "comun", r, scope="cuatro"), SUMMARY) for r in KEY]
    return dict(
        months=[
            compact(x, ["fecha", "retorno"])
            for x in st.rows("calendario", mode, plan, period, frecuencia="M", regla="actual")
        ],
        results={rule: book(rule) for rule in st.labels(mode, plan, period)},
        equity={rule: curve(st.curve(mode, plan, period, rule)) for rule in KEY},
        realized=curve(st.curve(mode, plan, period, "actual", "saldo")),
        filters=compact(st.one("embudo", mode, plan, period)),
        pairs=group("pares"),
        subset=common,
        confidence=group("incertidumbre", contraste="rango"),
        cash=group("incertidumbre", contraste="efectivo"),
        contracts=[
            compact(
                x,
                [
                    "regla",
                    "universo",
                    "apalancamiento",
                    "politica",
                    "senales",
                    "entradas",
                    "rechazo_entrada",
                    "rechazo_tramos",
                    "neto",
                    "dd",
                    "liquidaciones",
                    "ventas_tp1",
                    "ventas_tp2",
                    "tp1",
                    "tp2",
                ],
            )
            | {"universo": x["universo"]}
            for x in st.rows("contratos", mode, plan, period)
        ],
        sizing=group("minimos", regla="actual"),
        location=group("tramos", criterio="intervalo"),
        attribution=group("atribucion"),
        stress=comparison,
        pending=group("extremos", regla="actual", motivo="abierta"),
        small=[st.small_holdings(plan, period, rule) for rule in KEY] if mode == "spot" else [],
        durations=group("duraciones", regla="actual"),
        omissions=group("exclusiones"),
        forward=group("retorno_posterior", velas=4),
    )


def payload(st):
    data = {}
    for mode in st.groups:
        content = {}
        for plan in st.plans:
            selection = st.selection[mode, plan]
            levels = [compact(x) for x in st.rows("rangos", mode, plan)]
            annual = [
                compact(x) for x in st.rows("calendario", mode, plan, "completo", frecuencia="Y") if x["regla"] in KEY
            ]
            content[plan] = {
                "choice": compact(selection),
                "chosenName": label(selection["congelado"]),
                "winnerName": label(selection["ganador"]),
                "levels": levels,
                "starts": [
                    compact(x, ["inicio", "fin", "regla", "universo", "entradas", "neto", "neto_abiertas", "dd"])
                    | {"universo": x["universo"]}
                    for x in st.rows("inicios", mode, plan)
                ],
                "progressive": [
                    compact(x) | {"nombre": label(x["congelado"])} for x in st.rows("progresivo", mode, plan)
                ],
                "annual": annual,
                **{period: window(st, mode, plan, period) for period in CORE},
            }
        data[mode] = content
    periods = {
        p: dict(
            title=PERIOD_LABEL[p],
            start=stamp(WINDOWS[p][0])[:10],
            end=stamp(WINDOWS[p][1] - 1)[:10],
            benchmarks={
                BENCH_LABEL[k]: compact(row, ["retorno", "dd"])
                for (period, k), row in st.benchmarks.items()
                if period == p
            },
        )
        for p in CORE
    }
    return dict(
        symbols=st.symbols,
        plans={p: PROFILES[p] for p in st.plans},
        intervals=PLANS,
        categories={m: MODES[m][2] for m in st.groups},
        rules=RULE_LABEL,
        periods=periods,
        panels=data,
        audit=st.audits[False],
        bootstrap=st.replicates,
        initial=INITIAL,
        candles=sum(r["raw"] for r in st.sources if r["serie"] in ("1m", "15m", "1h", "4h", "12h", "1d", "1w")),
        rates=sum(r["used"] for r in st.sources if r["serie"] == "funding"),
        repaired=sum(r["repaired"] for r in st.sources),
    )


def build(out, dest):
    with Study(out) as study:
        data = payload(study)
    source = Path(__file__).with_name("explorer.html").read_text(encoding="utf-8")
    if source.count("__BOTCRYPTO__") != 1:
        raise ValueError("Plantilla del informe inválida")
    raw = json.dumps(data, ensure_ascii=False, allow_nan=False, separators=(",", ":")).replace("<", "\\u003c")
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(source.replace("__BOTCRYPTO__", raw), encoding="utf-8")
    print(dest, dest.stat().st_size, "bytes")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=REPORT)
    parser.add_argument("--dest", type=Path, default=OUT / "Comparador-Bybit.html")
    args = parser.parse_args()
    build(args.out, args.dest)


if __name__ == "__main__":
    main()
