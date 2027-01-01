"""Cinco años de BTCUSDT spot con una o dos confirmaciones y carteras independientes."""

import argparse
import asyncio
import csv
import json
import ssl
import zipfile
from collections import Counter
from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path

import aiohttp
import certifi
import numpy as np

from bot.spot import MIN_SPOT_ENTRY_USDT

from . import btc_ticks, signals
from . import execution as ex
from . import portfolio as pf
from .btc_data import MARKET, PLANS, SINGLE_PLANS, SYMBOL, TRADES_START, history, window
from .evaluate import stat
from .inference import dates, intervals
from .reference import LIVE_ADX, predictions, reference
from .series import aggregate
from .spec import (
    BASE_SLIP,
    BE,
    DAY,
    FEES,
    INITIAL,
    INTERVAL_MINUTES,
    Q1,
    Q2,
    ROOT,
    SIZE,
    TP1,
    TP2,
    TRAIL,
    WARM,
    stamp,
)

TICK_CASES = ("base", "confirmacion_previa", "retraso_1m", "desl_0", "desl_5", "desl_10", "muestreo_50ms")
OUTPUT = ROOT / "output/backtest/BTC-Intraday"
SINGLE_OUTPUT = OUTPUT.with_name("BTC-Una-confirmacion")
FIELDS = (
    "entrada",
    "confirmaciones",
    "salida",
    "escenario",
    "entradas",
    "cerradas",
    "abiertas",
    "ganadoras",
    "perdedoras",
    "acierto",
    "neto",
    "retorno",
    "capital_final",
    "dd_ticks",
    "dd",
    "bruto",
    "comisiones",
    "deslizamiento",
    "saldo_realizado",
    "neto_cerradas",
    "neto_abiertas",
    "nominal_medio",
    "media_neta_op",
    "senales",
    "rachas",
    "ocupada",
    "reentrada",
    "tp1",
    "tp2",
    "ventas_tp1",
    "ventas_tp2",
    "seguimiento",
    "tendencia",
    "cierre_diario",
    "cruzan_medianoche",
    "max_adverso",
    "alguna_fuera_minimo",
)


def market_for(raw, lot):
    filters = [[float(lot.get(k) or 0) for k in ("minOrderAmt", "basePrecision", "minOrderQty")]]
    return pf.Market(
        raw[DAY - 1 :: DAY, 4][None, :], np.empty((0, 2)), np.array([0, 0]), np.array(filters), (lot,), int(raw[0, 0])
    )


def simulate(raw, market, root, sig, *, close_daily=False, setting=None):
    """Control por velas de un minuto con las mismas reglas del estudio general."""
    setting = setting or ex.Execution()
    first, end = int(raw[0, 0]), int(raw[-1, 0]) + 1
    cache = np.zeros((len(sig.rows), ex.WIDTH))
    ids, counts = ex.replay(
        sig.rows,
        sig.up_times,
        sig.down_times,
        raw[:, 1:5],
        first,
        first,
        end,
        INTERVAL_MINUTES[root],
        1,
        LIVE_ADX,
        np.empty((0, 2)),
        0.0,
        False,
        ex.settings(setting),
        cache,
        None,
        close_daily,
    )
    trades = np.column_stack((cache[ids], np.zeros(len(ids))))
    book = pf.account(trades, market, first, end, FEES[MARKET], setting.slip, funding=False, spot_min=True)
    return book, counts


def verify_frames(raw, frames, audit):
    """Compara cada cierre con StrategyRT y prepara el contraste de discrepancias OHLC."""
    features, flags, reconstructed = {}, {}, {}
    for tf, a in frames.items():
        f = features[tf] = signals.features(a, tf)
        flags[tf] = reference(a, tf)
        differences = int(np.count_nonzero(predictions(f) != flags[tf]))
        if differences:
            raise AssertionError(f"{differences} diferencias con StrategyRT en {tf}")
        audit[tf]["diferencias_estrategia"] = differences
        if audit[tf]["mismatch"]:
            rebuilt = aggregate(raw, INTERVAL_MINUTES[tf])
            before = a[a[:, 0] < rebuilt[0, 0]]
            reconstructed[tf] = signals.features(np.concatenate((before, rebuilt)), tf)
            # El valor absoluto de algún indicador puede variar sin afectar la decisión.
            np.testing.assert_array_equal(predictions(reconstructed[tf])[:, [0, 1, 4]], flags[tf][:, [0, 1, 4]])
            np.testing.assert_array_equal(reconstructed[tf].touch_buy, f.touch_buy)
    return features, flags, reconstructed


def confirmation_steps(dep, decisions, lag):
    """Cuenta filtros acumulativos de una confirmación, sin cambiar el criterio BUY."""
    i = np.searchsorted(dep.end, decisions - int(lag), side="right") - 1
    _, _, low, _, _ = LIVE_ADX
    trend = dep.bias[i] == 1
    slope = dep.slopes[i]
    momentum = trend & (((dep.color[i] == 1) & (slope == 1)) | ((dep.color[i] == 2) & (slope == -1)))
    return dict(
        con_medias=int(trend.sum()),
        con_medias_color_pendiente=int(momentum.sum()),
        adx_bajo=int((momentum & (dep.adx[i] <= low)).sum()),
        adx_alto=0,  # Conserva la columna de los CSV anteriores.
    )


def candidates(root, features, flags, start, end, *, lag=False, plans=PLANS):
    """Cruza cada entrada con la última vela cerrada de cada confirmación."""
    plan = plans[root]
    sig = signals.build(plan, features, lag=lag)
    t = features[root].end
    valid = (t > start) & (t < end) & (features[root].age >= WARM)
    for tf in plan[1:]:
        dep = features[tf]
        ix = np.searchsorted(dep.end, t - int(lag), side="right") - 1
        valid &= (ix >= 0) & (dep.age[np.maximum(ix, 0)] >= WARM)
    decisions = t[valid & (flags[root][:, 0] == 1)]
    checks = []
    for tf in plan[1:]:
        clock = features[tf].end
        ix = np.searchsorted(clock, decisions - int(lag), side="right") - 1
        if (ix < 0).any() or np.any(decisions - int(lag) - clock[ix] >= INTERVAL_MINUTES[tf]):
            raise ValueError(f"Falta una confirmación reciente de {tf}")
        checks.append(flags[tf][ix, 1] == 1)
    times = decisions[np.logical_and.reduce(checks)]
    rows = sig.rows
    band = rows[:, signals.LEVEL : signals.LEVEL + len(plan)]
    ok = (rows[:, signals.TIME] > start) & (rows[:, signals.TIME] < end)
    ok &= (rows[:, signals.SIDE] == 1) & (rows[:, signals.SLOPE] == 1)
    lo, _, lo_dep, _, _ = LIVE_ADX
    passes = band > [lo] + [lo_dep] * len(checks)
    selected = rows[ok & passes.all(axis=1)]
    np.testing.assert_array_equal(times, selected[:, signals.TIME])
    funnel = dict(
        entrada=root,
        cierres_evaluables=int(valid.sum()),
        compras_raiz=len(decisions),
        tf_1=plan[1],
    )
    if len(checks) == 2:
        funnel.update(
            con_primera=int(checks[0].sum()), tf_2=plan[2], con_segunda=int(checks[1].sum()), con_ambas=len(selected)
        )
    else:
        stages = confirmation_steps(features[plan[1]], decisions, lag)
        if stages["con_medias_color_pendiente"] - stages["adx_bajo"] - stages["adx_alto"] != len(selected):
            raise ArithmeticError("El desglose de la confirmación no reproduce las señales BUY")
        funnel.update(
            stages,
            confirmadas=len(selected),
            dias_confirmados=len(np.unique(times // DAY)),
            primer_cierre_evaluable=stamp(t[valid][0]) if valid.any() else None,
        )
    funnel["alineadas_antes_rango_adx"] = int(ok.sum())
    return sig, selected, funnel


def summarize(root, case, close_daily, book, counts, dd_ticks, *, plans=PLANS):
    labels = dict(
        entrada=root,
        confirmaciones=" + ".join(plans[root][1:]),
        salida="diaria" if close_daily else "perfil",
        escenario=case,
    )
    stats = stat(labels, book, np.array([counts]))
    t = book.trades
    stats["dd_ticks"] = dd_ticks
    stats["cierre_diario"] = int(np.count_nonzero(t[:, ex.WHY] == ex.DAY_END))
    stats["cruzan_medianoche"] = int(np.count_nonzero(t[:, ex.ENTER] // DAY != t[:, ex.EXIT] // DAY))
    if stats["sin_capital"] or stats["sin_dato"] or stats["huecos"] or stats["max_simultaneas"] > 1:
        raise ArithmeticError("Error en el historial o en el recuento de operaciones")
    if close_daily and (stats["abiertas"] or stats["cruzan_medianoche"]):
        raise ArithmeticError("Quedan posiciones después del cierre diario")
    if stats["alguna_fuera_minimo"]:
        raise ArithmeticError("El lote impide alguna ejecución, revisa el libro antes de publicar")
    extra = ("abiertas_bajo_minimo", "factor_beneficio", "horas_mediana", "horas_max") if len(plans[root]) == 2 else ()
    return {k: stats[k] for k in FIELDS + extra}


def ledger(root, book, details):
    for t, m, d in zip(book.trades, book.metrics, details, strict=True):
        stake = m[pf.STAKE]
        row = dict(
            entrada=root,
            senal_utc=stamp(t[ex.DECISION]),
            entrada_utc=d["entrada_utc"],
            salida_o_corte_utc=d["salida_o_corte_utc"],
            motivo=ex.REASONS[int(t[ex.WHY])],
            segundos=d["segundos"],
            nominal_usdt=stake,
            precio_entrada=t[ex.PRICE],
            precio_salida=m[pf.FINAL_FILL],
            bruto_usdt=stake * m[pf.BEFORE],
            comision_usdt=stake * m[pf.FEES],
            deslizamiento_usdt=stake * m[pf.SLIPPAGE],
            neto_usdt=stake * m[pf.NET],
            retorno_nominal=m[pf.NET],
            mae=t[ex.MAE],
            mfe=t[ex.MFE],
            tp1_utc=d.get("tp1_utc"),
            tp2_utc=d.get("tp2_utc"),
            fraccion_vendida_tp1=m[pf.PART1],
            fraccion_vendida_tp2=m[pf.PART2],
            adx_entrada=t[ex.A0],
            adx_conf1=t[ex.A1],
            adx_conf2=None if np.isnan(t[ex.A2]) else t[ex.A2],
            transacciones=d["transacciones"],
            modelo=d.get("modelo", "transacciones"),
        )
        if np.isnan(t[ex.A2]):
            row.update(
                dias_sin_cruce=d.get("dias_sin_cruce", 0),
                abierta_bajo_minimo=int(m[pf.SMALL_OPEN]),
                valor_remanente_usdt=stake * (1 - m[pf.PART1] - m[pf.PART2]) * t[ex.LAST] / t[ex.PRICE]
                if t[ex.WHY] == ex.OPEN
                else 0,
            )
        yield row


def save_csv(path, rows):
    with path.open("w", encoding="utf-8-sig", newline="") as out:
        if rows:
            writer = csv.DictWriter(out, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)


def export(out, tables, audit, *, package_name="BTC-Intraday"):
    out.mkdir(exist_ok=True, parents=True)
    paths = [out / "auditoria.json"]
    paths[0].write_text(json.dumps(audit, ensure_ascii=False, allow_nan=False, indent=2), encoding="utf-8")
    for name, rows in tables.items():
        path = out / (name + ".csv")
        save_csv(path, rows)
        paths.append(path)
    with zipfile.ZipFile(out / (package_name + ".zip"), "w", compression=zipfile.ZIP_DEFLATED) as package:
        for path in paths:
            package.write(path, path.name)


def record_base(tables, stats, book, decisions, details, days):
    """Los libros de operaciones y capital excluyen las pruebas de sensibilidad."""
    root = stats["entrada"]
    labels = {"salida": stats["salida"], "entrada": root}
    tables["resumen"].append(stats)
    target = "operaciones_diarias" if stats["salida"] == "diaria" else "operaciones"
    tables[target].extend(labels | row for row in ledger(root, book, details))
    tables["senales"].extend(labels | row for row in decisions)
    tables["calendario"].extend(labels | row for row in intervals(book.curve, days))
    tables["capital"].extend(
        labels | dict(dia_utc=str(day), capital_usdt=c, saldo_usdt=b, nominal_abierto_usdt=v)
        for day, c, b, v in zip(days, book.curve, book.balance, book.exposure, strict=True)
    )
    print(root, labels["salida"], stats["entradas"], "entradas", round(stats["neto"], 7), "USDT", flush=True)


def early_fills(raw, market, root, sig, setting, daily):
    """Las compras anteriores al primer archivo de BTC conservan el modelo de minutos hasta su salida."""
    if market.start >= TRADES_START:
        return {}
    early = sig.rows[:, signals.TIME] + setting.delay < TRADES_START
    if not early.any():
        return {}
    # Limitar las entradas, sin truncar una operación que sigue abierta al empezar el archivo.
    prefix = replace(sig, rows=sig.rows[early])
    book, _ = simulate(raw, market, root, prefix, close_daily=daily, setting=setting)
    result = {}
    for t, m in zip(book.trades, book.metrics, strict=True):
        if t[ex.WHY] in (ex.OPEN, ex.GAP):
            raise ValueError("Hay una operación pendiente al cambiar de velas a transacciones")
        if raw[int(t[ex.ENTER]) - market.start, 5] <= 0 or raw[int(t[ex.EXIT]) - market.start, 5] <= 0:
            raise ValueError("No hay volumen en el minuto de compra o venta")
        details = dict(
            modelo="velas_1m",
            entrada_utc=stamp(t[ex.ENTER]),
            salida_o_corte_utc=stamp(t[ex.EXIT]),
            segundos=int(t[ex.EXIT] - t[ex.ENTER]) * 60,
            tp1_utc=stamp(t[ex.T1]) if t[ex.T1] >= 0 else None,
            tp2_utc=stamp(t[ex.T2]) if t[ex.T2] >= 0 else None,
            transacciones=None,
        )
        result[int(t[ex.DECISION])] = btc_ticks.Fill(t, None, details, m[pf.NET] * m[pf.STAKE])
    return result


async def run_case(archive, raw, market, root, plans, variant, daily, case, setting):
    sig, rows, _ = variant
    prefix = early_fills(raw, market, root, sig, setting, daily)
    book, decisions, details, dd = await btc_ticks.replay(
        archive, market, root, rows, sig.down_times, setting, close_daily=daily, minute_fills=prefix
    )
    status = Counter(x["resultado"] for x in decisions)
    runs = int(bool(len(rows))) + int(np.count_nonzero(np.diff(rows[:, signals.TIME]) != INTERVAL_MINUTES[root]))
    counts = (len(rows), runs, status["ocupada"], status["reentrada"], 0, status["entrada"])
    stats = summarize(root, case, daily, book, counts, dd, plans=plans)
    return stats, book, decisions, details


async def evaluate_plan(tables, archives, raw, market, root, plans, variants, daily, days):
    settings = ex.experiments(MARKET)
    settings["muestreo_50ms"] = settings["base"]
    cases = TICK_CASES
    if len(plans[root]) == 2:
        cases += ("adverso_primero", "favorable_primero")
    previous = None
    for case in cases:
        setting = settings[case]
        source = archives.get(case, archives["base"])
        variant = variants[setting.lag]
        # El orden de máximos y mínimos solo puede cambiar el tramo sin transacciones.
        if setting.path and not np.any(variant[1][:, signals.TIME] < TRADES_START):
            stats = previous | {"escenario": case}
        else:
            stats, book, decisions, details = await run_case(
                source, raw, market, root, plans, variant, daily, case, setting
            )
        tables["sensibilidad"].append(stats)
        if case == "base":
            previous = stats
            record_base(tables, stats, book, decisions, details, days)


def compare_rows(current, old, orders, reference_orders):
    """El plan 1d es nuevo. No extrapolar un segundo filtro semanal ni un saldo de referencia."""
    row = dict(
        entrada=current["entrada"],
        salida=current["salida"],
        una=current["confirmaciones"],
        dos=old["confirmaciones"] if old else None,
    )
    for name in ("senales", "entradas", "cerradas", "abiertas", "neto", "dd"):
        row[name + "_una"] = current[name]
        row[name + "_dos"] = old[name] if old else None
        row[name + "_diferencia"] = current[name] - old[name] if old else None
    actual = {t["senal_utc"]: t["neto_usdt"] for t in orders if t["entrada"] == current["entrada"]}
    prior = {t["senal_utc"]: t["neto_usdt"] for t in reference_orders}
    both = actual.keys() & prior.keys()
    row.update(
        entradas_comunes=len(both) if old else None,
        solo_una=len(actual) - len(both) if old else None,
        solo_dos=len(prior) - len(both) if old else None,
        neto_solo_una=sum(x for t, x in actual.items() if t not in prior) if old else None,
        neto_solo_dos=sum(x for t, x in prior.items() if t not in actual) if old else None,
    )
    return row


async def compare_plans(tables, archive, raw, market, features, flags, end):
    """Vuelve a ejecutar el control y repite ambos diseños a partir del primer archivo."""
    start = market.start
    common = max(start, TRADES_START)
    tail = raw[common - start :]
    segment = market_for(tail, market.lots[0])
    tables["comparacion"] = []
    tables["desde_archivo"] = []
    for current in tables["resumen"]:
        root, daily = current["entrada"], current["salida"] == "diaria"
        old = None
        reference_orders = []
        if root in PLANS:
            pair = candidates(root, features, flags, start, end)
            old, book, _, details = await run_case(
                archive, raw, market, root, PLANS, pair, daily, "base", ex.Execution()
            )
            reference_orders = list(ledger(root, book, details))
            np.testing.assert_array_equal(
                pair[1][:, signals.TIME],
                np.intersect1d(
                    pair[1][:, signals.TIME],
                    candidates(root, features, flags, start, end, plans=SINGLE_PLANS)[1][:, signals.TIME],
                ),
            )
        orders = tables["operaciones_diarias" if daily else "operaciones"]
        tables["comparacion"].append(compare_rows(current, old, orders, reference_orders))
        for plans in (SINGLE_PLANS, PLANS):
            if root not in plans:
                continue
            variant = candidates(root, features, flags, common, end, plans=plans)
            stats, *_ = await run_case(archive, tail, segment, root, plans, variant, daily, "base", ex.Execution())
            tables["desde_archivo"].append(
                dict(
                    inicio_utc=stamp(common),
                    entrada=root,
                    salida=stats["salida"],
                    confirmaciones=stats["confirmaciones"],
                    filtros=len(plans[root]) - 1,
                    **{
                        k: stats[k]
                        for k in (
                            "senales",
                            "entradas",
                            "cerradas",
                            "abiertas",
                            "ganadoras",
                            "perdedoras",
                            "acierto",
                            "neto",
                            "capital_final",
                            "dd",
                            "dd_ticks",
                        )
                    },
                )
            )


async def study(cutoff, out, *, single=False):
    plans = SINGLE_PLANS if single else PLANS
    start, end = window(cutoff)
    raw, frames, lot, audit = await history(start, end, weekly=single)
    market = market_for(raw, lot)
    features, flags, rebuilt = verify_frames(raw, frames, audit)
    days = dates(start, (end - start) // DAY)
    tables = {
        name: []
        for name in (
            "resumen",
            "operaciones",
            "operaciones_diarias",
            "senales",
            "filtros",
            "sensibilidad",
            "capital",
            "calendario",
        )
    }
    connector = aiohttp.TCPConnector(ssl=ssl.create_default_context(cafile=certifi.where()), limit=1)
    async with aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=600)) as session:
        minutes = raw if single else None
        archives = {
            "base": btc_ticks.Archive(session, minutes=minutes),
            "muestreo_50ms": btc_ticks.Archive(session, sample_ms=50, minutes=minutes),
        }
        for root, plan in plans.items():
            variants = {
                lag: candidates(root, features, flags, start, end, lag=lag, plans=plans) for lag in (False, True)
            }
            sig, _, funnel = variants[False]
            tables["filtros"].append(funnel)
            for daily in (False, True):
                control, control_counts = simulate(raw, market, root, sig, close_daily=daily)
                if rebuilt.keys() & set(plan):
                    alternative = signals.build(plan, features | rebuilt)
                    b, n = simulate(raw, market, root, alternative, close_daily=daily)
                    np.testing.assert_array_equal(n, control_counts)
                    np.testing.assert_array_equal(b.trades[:, : ex.A0], control.trades[:, : ex.A0])
                    np.testing.assert_array_equal(b.curve, control.curve)
                await evaluate_plan(tables, archives, raw, market, root, plans, variants, daily, days)
                tables["sensibilidad"].append(
                    summarize(root, "velas_1m", daily, control, control_counts, None, plans=plans)
                )
        if single:
            await compare_plans(tables, archives["base"], raw, market, features, flags, end)
    info = dict(
        par=SYMBOL,
        mercado=MARKET,
        direccion="BUY",
        perfil="Intraday",
        planes=plans,
        inicio_utc=stamp(start),
        fin_exclusivo_utc=stamp(end),
        dias=len(days),
        capital_inicial=INITIAL,
        fraccion=SIZE,
        minimo_usdt=MIN_SPOT_ENTRY_USDT,
        lote=lot,
        comision_por_lado=FEES[MARKET],
        deslizamiento_por_lado=BASE_SLIP,
        tp1=TP1,
        tp2=TP2,
        fraccion_tp1=Q1,
        fraccion_tp2=Q2,
        seguimiento=TRAIL,
        piso_tras_tp1=BE,
        adx=LIVE_ADX,
        archivo_desde_utc=stamp(TRADES_START),
        primer_tramo="Las compras anteriores al archivo usan velas de un minuto hasta su salida.",
        cobertura="dd_ticks queda vacío en las carteras que incluyen ejecuciones por minuto. dd se calcula en todos los cierres diarios.",
        velas=audit,
        reconstruccion_ohlc="Mismas entradas, salidas y capital con los precios agregados de 1m",
        transacciones=archives["base"].sources | archives["muestreo_50ms"].sources,
        unidades="Importes en USDT. Retornos, comisiones por lado y caídas en fracción. dd al cierre diario, dd_ticks por transacción.",
    )
    if single:
        info.update(
            referencia=PLANS,
            dias_sin_cruce="Días enteros antes de TP1 cuyo máximo no alcanza el primer precio de la compra. Se conserva el mínimo para el riesgo.",
            cierre_pendiente="Una posición abierta se valora a mercado con costes hipotéticos. El mínimo de venta puede impedir su liquidación.",
        )
    export(out, tables, info, package_name=SINGLE_OUTPUT.name if single else OUTPUT.name)
    return tables, info


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--corte", type=date.fromisoformat, default=datetime.now(UTC).date(), help="Día UTC excluido")
    parser.add_argument("--confirmaciones", type=int, choices=(1, 2), default=2)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    single = args.confirmaciones == 1
    asyncio.run(study(args.corte, args.out or (SINGLE_OUTPUT if single else OUTPUT), single=single))


if __name__ == "__main__":
    main()
