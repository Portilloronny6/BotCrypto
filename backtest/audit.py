"""Verifica los libros exportados aparte del simulador y cuantifica el riesgo de espera."""

import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq

from .build import KEY, WINDOWS, atomic_json, fingerprint
from .contracts import LEVERAGES, POLICIES
from .contracts import version as lot_version
from .download import load
from .evaluate import freeze, write
from .inference import key, primary, read
from .marks import verify_effects
from .metrics import div
from .rolling import verify as verify_windows
from .series import gaps
from .spec import BASE_SLIP, DAY, FEES, INITIAL, PLANS, REPORT, RULES, SYMBOLS, TF, minute, stamp


def check(ok, name):
    if not ok:
        raise AssertionError(name)


def numeric(a, b, name):
    if not np.allclose(a, b, rtol=1e-8, atol=1e-8):
        raise ArithmeticError(f"{name}, diferencia máxima {np.max(np.abs(np.asarray(a) - np.asarray(b)))}")


def value_bytes(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def ledger_name(row):
    return "-".join((*key(row), row["periodo"], row["escenario"], row["regla"])) + ".parquet"


def day_metrics(table):
    """Episodios por duración y pérdidas abiertas. No convierte las operaciones pendientes en éxitos."""
    op = table["entrada_utc"].to_numpy().astype("datetime64[m]")
    t1 = table["t1_utc"].to_numpy().astype("datetime64[m]")
    cl = table["salida_o_corte_utc"].to_numpy().astype("datetime64[m]")
    isopen = table["motivo"].to_numpy() == "abierta"
    hit = ~np.isnat(t1)
    elapsed = (cl - op).astype(np.int64) + 1
    time_to_tp = (t1 - op).astype(np.int64) + 1
    at_risk = np.where(hit, time_to_tp, elapsed)
    pnl = table["neto"].to_numpy()
    nominal = table["nominal"].to_numpy()
    # Umbrales de tenencia. Las posiciones aún abiertas antes del umbral quedan censuradas.
    out = []
    for minutes in (60, DAY, 7 * DAY, 30 * DAY, 90 * DAY, 365 * DAY):
        captured = hit & (time_to_tp <= minutes)
        unresolved = (~hit) & isopen & (elapsed < minutes)
        pending = (~captured) & (elapsed >= minutes) & (at_risk >= minutes)
        at_end = elapsed >= minutes
        out.append(
            dict(
                horas=minutes // 60,
                entradas=len(op),
                tp1_en_plazo=int(captured.sum()),
                pendientes_de_tp1=int(pending.sum()),
                censuradas=int(unresolved.sum()),
                tp1_sobre_observables=div(captured.sum(), len(op) - unresolved.sum()),
                duracion_al_menos=int(at_end.sum()),
                fraccion_tiempo=div(elapsed[at_end].sum(), elapsed.sum()),
                capital_tiempo=div((nominal[at_end] @ elapsed[at_end]), nominal @ elapsed),
                neto_duracion_larga=float(pnl[at_end].sum()),
                abiertas_largas=int((at_end & isopen).sum()),
            )
        )
    return out


def funding_calendar(symbols):
    """Reconstrucción con las tasas y velas públicas, sin leer los flujos del motor."""
    calendar = {}
    for symbol in symbols:
        rates = load("linear", symbol, "funding")
        # Los sellos de las tasas son UTC. Solo se imputa financiación a posiciones
        # que ya existen justo antes del pago.
        times = rates[:, 0].astype(np.int64)
        px = np.full(len(times), np.nan)
        for tf in ("mark1m", "mark1h"):
            raw = load("linear", symbol, tf)
            look = np.searchsorted(raw[:, 0], times)
            pos = np.flatnonzero((look < len(raw)) & np.isnan(px))
            pos = pos[raw[look[pos], 0] == times[pos]]
            px[pos] = raw[look[pos], 1]
            del raw
        valid = np.isfinite(px)
        check(valid.any() and valid[valid.argmax() :].all(), "Hueco de precio de marca en una tasa")
        amount = px[valid] * rates[valid, 1]
        calendar[symbol] = times[valid], np.r_[0.0, np.cumsum(amount)]
    return calendar


def funding_costs(table, calendar):
    """Verifica el pago por tramo con sumas acumuladas en intervalos (entrada, salida]."""
    pairs = table["par"].to_numpy()
    direction = np.where(table["lado"].to_numpy() == "BUY", 1.0, -1.0)
    units = table["cantidad"].to_numpy()
    stamps = [
        table[k].to_numpy().astype("datetime64[m]").astype(np.int64)
        for k in ("entrada_utc", "salida_o_corte_utc", "t1_utc", "t2_utc")
    ]
    fractions = [table[f"fraccion_vendida_tp{i}"].to_numpy() for i in (1, 2)]
    result = np.zeros(len(table))
    for symbol in np.unique(pairs):
        i = np.flatnonzero(pairs == symbol)
        ts, cumulative = calendar[symbol]
        entry, exit_, p1, p2 = (cumulative[np.searchsorted(ts, t[i], side="right")] for t in stamps)
        integral = exit_ - entry - fractions[0][i] * (exit_ - p1) - fractions[1][i] * (exit_ - p2)
        result[i] = -direction[i] * units[i] * integral
    return result


def check_activity(assets, starts, fills, market, cache):
    """Comprobar el primer minuto negociado con búsqueda directa en el volumen original."""
    for symbol in np.unique(assets):
        symbol = str(symbol)
        if (market, symbol) not in cache:
            a = load(market, symbol, "1m")
            blank = a[a[:, 5] == 0, 0].astype(np.int64)
            for lo, hi in gaps(a, 1):
                blank = np.union1d(blank, np.arange(lo, hi))
            cache[market, symbol] = blank
        missing = cache[market, symbol]
        where = assets == symbol
        left, right = starts[where], fills[where]
        excluded = np.searchsorted(missing, right) - np.searchsorted(missing, left)
        check((right - left == excluded).all(), "Se omitió un minuto con actividad")
        check(not np.isin(right, missing).any(), "Entrada sin volumen en la prueba de espera")


def verify_ledger(file, row, symbols, spot_min, funding=None, lots=None, activity=None):
    """Reconstrucción independiente por cantidades, precios de ejecución e importes exportados."""
    table = pq.read_table(file)
    n = len(table)
    name = file.stem
    check(n == row["entradas"], name + " recuento")
    op = table["entrada_utc"].to_numpy().astype("datetime64[m]")
    signal = table["senal_utc"].to_numpy().astype("datetime64[m]")
    close = table["salida_o_corte_utc"].to_numpy().astype("datetime64[m]")
    a, b = WINDOWS[row["periodo"]]
    begin = op.astype(np.int64)
    decision = signal.astype(np.int64)
    end = close.astype(np.int64)
    check(((decision > a) & (end < b) & (end >= begin) & (begin >= decision)).all(), name + " secuencia temporal")
    check((decision % TF[PLANS[row["plan"]][0]] == 0).all(), name + " cierre raíz")
    assets = table["par"].to_numpy()
    check(set(assets).issubset(symbols), name + " mercados")
    check(((decision[1:] > end[:-1]) | (assets[1:] != assets[:-1])).all(), name + " solapamientos")
    if row.get("escenario") == "esperar_volumen":
        check_activity(assets, decision, begin, row["mercado"], activity)
        check(int((begin > decision).sum()) == row["entradas_demoradas"], name + " esperas")
        check(int((begin - decision).sum()) == row["demora_total_min"], name + " duración total de esperas")
        check(int((begin - decision).max(initial=0)) == row["demora_max_min"], name + " espera máxima")
    else:
        check((op == signal).all(), name + " demora no prevista")
    held = table["motivo"].to_numpy() == "abierta"
    check(int(held.sum()) == row["abiertas"] and (end[held] == b - 1).all(), name + " pendientes")
    buys = table["lado"].to_numpy() == "BUY"
    check((row["modo"] == "BOTH" or (buys == (row["modo"] == "BUY")).all()), name + " lateralidad")
    sign = np.where(buys, 1.0, -1.0)
    stake = table["nominal"].to_numpy()
    qty = table["cantidad"].to_numpy()
    entry = table["precio_entrada"].to_numpy()
    check((qty > 0).all() and (entry > 0).all(), name + " tamaño")
    if spot_min:
        check((stake >= 10 - 1e-10).all(), name + " entrada menor a 10 USDT")
    numeric(entry, table["apertura"].to_numpy() * (1 + sign * BASE_SLIP), name + " ejecución")
    numeric(stake, qty * entry, name + " importe")
    final = table["fraccion_final"].to_numpy()
    weighted = table["precio_final"].to_numpy() * final
    quantity = final.copy()
    last = op
    for target in (1, 2):
        hit = table[f"t{target}_utc"].to_numpy().astype("datetime64[m]")
        frac = table[f"fraccion_vendida_tp{target}"].to_numpy()
        valid = ~np.isnat(hit)
        check(((hit[valid] >= last[valid]) & (hit[valid] <= close[valid])).all(), name + " cronología de parciales")
        check(((frac >= 0) & (frac <= 1) & ((frac == 0) | valid)).all(), name + " fracción")
        check(valid.sum() == row[f"tp{target}"] and (frac > 0).sum() == row[f"ventas_tp{target}"], name + " objetivos")
        weighted += frac * table[f"precio_tp{target}_observado"].to_numpy() * (1 - sign * BASE_SLIP)
        quantity += frac
        last = hit
    numeric(quantity, np.ones(n), name + " cantidades")
    fee = qty * (entry + weighted) * FEES[row["mercado"]]
    fund = table["financiacion"].to_numpy()
    net = sign * qty * (weighted - entry) - fee + fund
    numeric(fee, table["comision"].to_numpy(), name + " comisiones")
    numeric(net, table["neto"].to_numpy(), name + " rendimiento")
    numeric(net.sum(), row["neto"], name + " suma")
    numeric(net[held].sum(), row["neto_abiertas"], name + " abiertas")
    numeric(net[~held].sum(), row["neto_cerradas"], name + " cerradas")
    if row["mercado"] == "spot":
        check((fund == 0).all(), name + " financiación spot")
    elif funding is not None:
        numeric(fund, funding_costs(table, funding), name + " financiación por eventos")
    if lots is not None:
        for symbol in np.unique(assets):
            mask = assets == symbol
            lot = lots[symbol]["lotSizeFilter"]
            step, minimum = float(lot["qtyStep"]), float(lot["minOrderQty"])
            check((qty[mask] >= minimum - 1e-12).all(), name + " cantidad mínima")
            check(
                (qty[mask] * table["apertura"].to_numpy()[mask] >= float(lot["minNotionalValue"]) - 1e-9).all(),
                name + " importe mínimo",
            )
            for fraction in (
                np.ones(n),
                table["fraccion_vendida_tp1"].to_numpy(),
                table["fraccion_vendida_tp2"].to_numpy(),
                final,
            ):
                q = fraction[mask] * qty[mask]
                check(((q == 0) | (q >= minimum - 1e-12)).all(), name + " reducción bajo mínimo")
                check((np.abs(q / step - np.rint(q / step)) < 1e-7).all(), name + " paso de cantidad")
    lower, upper, ld, ud, _ = RULES[row["regla"]]
    for i, tf in enumerate(PLANS[row["plan"]]):
        col = "adx_entrada" if i == 0 else f"adx_conf{i}"
        adx = table[col].to_numpy()
        lo, hi = (lower, upper) if i == 0 else (ld, ud)
        check((np.isfinite(adx) & ((lo == 0) | (adx > lo)) & ((hi == 100) | (adx <= hi))).all(), name + f" ADX {tf}")
    return day_metrics(table)


def validate_indicators(out, info, complete):
    path = out / "validacion_indicadores.json"
    if not path.exists():
        if complete:
            raise FileNotFoundError("Falta la comparación del motor contra StrategyRT")
        return 0
    stats = json.loads(path.read_text())
    rows = [d for d in info if d["serie"] in TF]
    checked = 0
    for row in rows:
        k = "-".join(row[n] for n in ("mercado", "par", "serie"))
        if k not in stats and not complete:
            continue
        r = stats[k]
        check(not sum(r["diffs"]), f"Discrepancias de indicadores en {k}")
        if complete:
            check(row["used"] == r["candles"] and r["sha256"] == row["sha256_used"], f"Muestra parcial en {k}")
        checked += r["candles"]
    return checked


def validate_profiles(out, cfg, summary):
    """Cruce de los recuentos del selector de App con la cartera conjunta."""
    counts = {}
    checked = 0
    fields = ("senales", "ocupada", "reentrada", "entradas")
    for market in cfg["mercados"]:
        for symbol in cfg["simbolos"]:
            doc = json.loads((out / "validacion_perfiles" / f"{market}-{symbol}.json").read_text())
            check(doc["par"] == symbol and doc["mercado"] == market, "Referencia de perfil incompatible")
            seen = set()
            for record in doc["pruebas"]:
                k = (market, record["modo"], record["plan"], record["escenario"])
                check(k not in seen, "Comprobación de perfil duplicada")
                seen.add(k)
                counts.setdefault(k, np.zeros(len(fields), dtype=int))
                counts[k] += [record[field] for field in fields]
                checked += 1
            expected = sum(1 if len(PLANS[p]) == 1 else 2 for p in cfg["planes"])
            check(len(seen) == expected * (3 if market == "linear" else 1), "Perfil sin verificar")
    total = 0
    for row in summary:
        if (
            row["periodo"] == "completo"
            and row["universo"] == "cartera"
            and row["regla"] == "actual"
            and row["escenario"] in ("base", "confirmacion_previa")
        ):
            k = (*key(row), row["escenario"])
            check(
                counts.pop(k).tolist() == [row[field] for field in fields], f"Puertas de entrada incompatibles en {k}"
            )
            total += row["entradas"]
    check(not counts, "Sobran verificaciones sin cartera")
    return dict(perfiles_contrastados=checked, entradas_contrastadas=total)


def validate_ticks(out):
    archive = read(out / "validacion_ticks.parquet")
    trades = read(out / "validacion_gestor.parquet")
    samples = read(out / "recorridos.parquet")
    check(len(archive) == 42 and all(r["comparables"] > 0 for r in archive), "Faltan controles intradía")
    check(len(trades) * 4 == len(samples), "Muestras del gestor y simulador incompatibles")
    check(max(t["diferencia_neta_usdt"] for t in trades) < 5.0001e-7, "Redondeo del gestor")

    def index(row):
        return tuple(row[k] for k in ("mercado", "par", "dia", "minuto", "lado"))

    unique = {index(t) for t in trades}
    check(len(unique) == len(trades), "Ventanas duplicadas")
    for route in range(4):
        check({index(x) for x in samples if x["recorrido"] == route} == unique, "Controles incomparables")
    return dict(transacciones=sum(x["ticks"] for x in archive), ventanas=len(trades), recorridos=len(samples))


def validate_lots(out, cfg, funding):
    meta = json.loads((out / "lotes.json").read_text())
    check(meta["version"] == lot_version(), "Cálculo de lotes desactualizado")
    rows = read(out / "contratos.parquet")
    expected = len(cfg["planes"]) * 3 * len(KEY) * 2 * len(LEVERAGES) * len(POLICIES)
    expected *= 2 if cfg["simbolos"][0] == "BTCUSDT" else 1
    check(meta["carteras"] == len(rows) == expected, "Faltan diagnósticos de contratos")
    total = books = 0
    with np.load(out / "contratos.npz", allow_pickle=False) as pack:
        check(len(pack.files) == expected, "Faltan curvas de lotes")
        seen = set()
        for row in rows:
            sig = (
                *key(row),
                row["periodo"],
                row["regla"],
                row["universo"],
                str(row["apalancamiento"]),
                row["politica"],
            )
            check(sig not in seen, "Escenario de lotes repetido")
            seen.add(sig)
            curve = pack["|".join(sig)]
            check(np.isfinite(curve).all() and (curve > 0).all(), "Capital inválido bajo lotes")
            numeric(curve[-1], INITIAL + row["neto"], "Saldo final bajo lotes")
            check(
                sum(row[k] for k in ("ocupada", "reentrada", "rechazo_entrada", "rechazo_tramos", "entradas"))
                == row["senales"],
                "Señales bajo lotes",
            )
            if row["politica"] == "tres_tramos" and row["universo"] == "cartera":
                file = out / "operaciones_lotes" / ("-".join(sig) + ".parquet")
                verify_ledger(file, row, cfg["simbolos"], False, funding, meta["filtros"])
                total += row["entradas"]
                books += 1
    return dict(carteras_lotes=len(rows), libros_lotes=books, operaciones_lotes=total)


def check_volume(native, minutes, start, end):
    """Un corte sin volumen residual no equivale a disponer de precios de ejecución."""
    t = start - start % 15
    check(end <= t + 15, "El corte abarca más de un cuarto de hora")
    (candle,) = native[native[:, 0] == t]
    covered = minutes[(minutes[:, 0] >= t) & (minutes[:, 0] < t + 15)]
    check(len(covered) == 15 - (end - start), "Debe revisarse la cobertura del intervalo")
    numeric(candle[5], covered[:, 5].sum(), "Volumen pendiente en minutos sin publicar")
    numeric(candle[1:5], [covered[0, 1], covered[:, 2].max(), covered[:, 3].min(), covered[-1, 4]], "OHLC del corte")
    return float(candle[5])


def validate_continuity(out, audit, summary):
    """No rellenar huecos de ejecución ni permitir que una operación se cierre por falta de datos."""
    reviewed = {("spot", "BNBUSDT", minute("2022-03-24 17:15"), minute("2022-03-24 17:18"))}
    found = set()
    report = []
    for r in audit:
        tf = r["serie"]
        if not r["internal_missing"] or tf == "funding":
            continue
        if tf in TF and tf != "1m":
            check(r["repaired"] == r["internal_missing"] and r["unfilled"] == 0, "Faltan cierres de confirmación")
            continue
        m, s = r["mercado"], r["par"]
        check(tf == "1m", f"Faltan marcas en {m} {s} {tf}")
        source = load(m, s, tf)
        cuts = gaps(source, 1)
        check(sum(end - start for start, end in cuts) == r["internal_missing"], "El origen de precios cambió")
        for start, end in cuts:
            found.add((m, s, start, end))
            check((m, s, start, end) in reviewed, f"Falta revisar {m} {s} {stamp(start)} a {stamp(end)}")
            volume = check_volume(load(m, s, "15m"), source, start, end)
            report.append(
                dict(
                    mercado=m,
                    par=s,
                    inicio=stamp(start),
                    fin_exclusivo=stamp(end),
                    minutos=end - start,
                    volumen_15m=volume,
                )
            )
    check(all(r["huecos"] == 0 for r in summary), "Una posición sale por una interrupción de datos")
    rejected = []
    for r in summary:
        if not r["sin_dato"]:
            continue
        key = (r["mercado"], r["plan"], r["universo"], r["escenario"])
        check(
            found
            and key == ("spot", "Pruebas-1m", "cartera", "base")
            and r["regla"] in {f"r28_{hi}" for hi in (30, 34, 40, 45, 50, 100)}
            and r["periodo"] in ("2022", "desarrollo", "completo")
            and r["sin_dato"] == 1,
            f"Nueva señal sin cotización en {key} {r['periodo']} {r['regla']}",
        )
        rejected.append({k: r[k] for k in ("mercado", "plan", "periodo", "escenario", "regla", "sin_dato")})
    atomic_json(out / "control_huecos.json", dict(intervalos=report, omitidas=rejected))
    return dict(
        minutos_ausentes=sum(x["minutos"] for x in report),
        variantes_sin_precio=sum(r["periodo"] == "completo" for r in rejected),
    )


def validate_tables(out, full):
    cfg = json.loads((out / "ejecucion.json").read_text())
    check(cfg["version"] == fingerprint(), "Versión de motor desactualizada")
    spot_min = cfg["minimo_spot"]
    funding = funding_calendar(cfg["simbolos"]) if "linear" in cfg["mercados"] else None
    if full:
        check(cfg["simbolos"] == list(SYMBOLS) and cfg["planes"] == list(PLANS), "Universo o planes incompletos")
        check(cfg["mercados"] == (["spot"] if spot_min else ["spot", "linear"]), "Mercados incompletos")
    summary = read(out / "resumen.parquet")
    training = [r for r in summary if r["periodo"] in ("desarrollo", "validacion")]
    chosen = json.loads((out / "seleccion.json").read_text())
    check(chosen == freeze(training), "Selección no reproducible")
    unique = set()
    files = {}
    for row in summary:
        signature = (*key(row), row["periodo"], row["universo"], row["escenario"], row["regla"])
        check(signature not in unique, f"Repetición {signature}")
        unique.add(signature)
        check(row["cerradas"] + row["abiertas"] == row["entradas"], "Incoherencia de operaciones")
        check(
            sum(row[k] for k in ("entradas", "reentrada", "ocupada", "sin_dato", "sin_capital")) == row["senales"],
            "Incoherencia de filtros",
        )
        numeric(row["capital_final"], INITIAL + row["neto"], "Capital final")
        numeric(row["retorno"], row["neto"] / INITIAL, "Retorno")
        numeric(row["bruto"] + row["financiacion"] - row["comisiones"] - row["deslizamiento"], row["neto"], "Costes")
        if spot_min and row["entradas"]:
            check(row["nominal_minimo"] >= 10, "Entrada pequeña en el resumen")
        if (
            row["universo"] == "cartera"
            and row["periodo"] in ("completo", "prueba")
            and row["escenario"] in ("base", "proteccion_previa", "futuros_10x", "esperar_volumen")
        ):
            files[ledger_name(row)] = row
    details = []
    activity = {}
    ledger_keys = set()
    total = 0
    for path in sorted((out / "operaciones").glob("*.parquet")):
        row = files[path.name]
        extras = verify_ledger(path, row, cfg["simbolos"], spot_min, funding, activity=activity)
        if row["escenario"] == "base" and row["regla"] in KEY:
            labels = {k: row[k] for k in ("mercado", "modo", "plan", "periodo", "regla")}
            details.extend(labels | entry for entry in extras)
        total += row["entradas"]
        ledger_keys.add(path.name)
    check({n for n, r in files.items() if r["regla"] in KEY}.issubset(ledger_keys), "Falta algún libro principal")
    write(out / "duraciones.parquet", details)
    audit = read(out / "datos.parquet")
    checks = dict(
        carteras=len(summary),
        libros=len(ledger_keys),
        filas_operaciones=total,
        series=len(audit),
        coincidencias_elegidas=len(chosen),
        muestras_por_bloque=json.loads((out / "remuestreo.json").read_text())["repeticiones"],
    )
    if full:
        checks.update(validate_continuity(out, audit, summary))
    if full or (out / "inicios.parquet").exists():
        windows = read(out / "inicios.parquet")
        scheduled_market = "spot" if spot_min else "linear"
        checks["inicios"] = len(windows)
        checks["eneros_conciliados"] = verify_windows(windows, summary, scheduled_market, cfg["planes"])
    if not spot_min:
        checks["indicadores"] = validate_indicators(out, audit, full)
        if full or (out / "lotes.json").exists():
            checks.update(validate_lots(out, cfg, funding))
            checks.update(verify_effects(out, cfg["simbolos"]))
        if full:
            checks.update(validate_profiles(out, cfg, summary))
            checks.update(validate_ticks(out))
    check_calendar(out, summary)
    atomic_json(out / "auditoria.json", checks)
    print("Mínimo spot" if spot_min else "Referencia", checks, flush=True)
    return summary


def check_calendar(out, summary):
    levels = {
        (*key(row), row["periodo"], row["regla"]): row["neto"]
        for row in summary
        if row["periodo"] in ("completo", "prueba") and row["escenario"] == "base" and row["universo"] == "cartera"
    }
    for stem, column in (("calendario", "frecuencia"), ("regimen", "criterio")):
        blocks = {}
        for row in read(out / (stem + ".parquet")):
            k = (*key(row), row["periodo"], row["regla"], row[column])
            blocks[k] = blocks.get(k, 0) + row["neto"]
        if stem == "calendario":
            for k in levels:
                if k[-1] in ("actual", "sin_rango"):
                    check(all((*k, unit) in blocks for unit in ("M", "Y")), "Faltan meses o años de la cartera")
        for k, balance in blocks.items():
            numeric(balance, levels[k[:-1]], f"Conciliación de {stem}")
    for row in read(out / "incertidumbre.parquet"):
        check(
            0 <= row["p"] <= row["p_holm"] <= 1 and row["limite_inf"] <= row["limite_sup"],
            "Intervalos o ajuste de Holm incompatibles",
        )
    for row in read(out / "exclusiones.parquet"):
        numeric(row["sin_rango"] - row["actual"], row["delta"], "Diferencia por exclusión")


def compare_versions(ref, changed):
    original = {
        tuple(row[k] for k in ("modo", "plan", "periodo", "universo", "escenario", "regla")): row
        for row in ref
        if row["mercado"] == "spot"
    }
    common = 0
    lacking = 0
    for row in changed:
        alt = original.get(tuple(row[k] for k in ("modo", "plan", "periodo", "universo", "escenario", "regla")))
        if alt is None:
            continue
        if row["sin_capital"]:
            check(alt["senales"] == row["senales"], "Diferencia de señales al agotarse el efectivo")
            check(row["escenario"] != "base", "Efectivo insuficiente en el estudio principal")
            lacking += 1
            continue
        check(
            all(
                alt[f] == row[f]
                for f in ("entradas", "senales", "tp1", "tp2", "cerradas", "abiertas", "reentrada", "ocupada")
            ),
            "Los mínimos han cambiado las señales o las fechas de salida",
        )
        common += 1
    check(common + lacking >= len(original) * 0.95, "Faltan comparaciones spot")
    print("Mismo calendario de señales y posiciones en", common, "comparaciones de tamaño", flush=True)
    print("Escenarios de estrés con rechazo por efectivo insuficiente", lacking, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=REPORT)
    parser.add_argument(
        "--preliminar", action="store_true", help="Permite una muestra de perfiles y series para validar el desarrollo"
    )
    args = parser.parse_args()
    base = validate_tables(args.out, not args.preliminar)
    policy = validate_tables(args.out / "spot10", not args.preliminar)
    compare_versions(base, policy)
    size = primary(args.out)
    if not args.preliminar:
        check(size == 24, "Familia incompleta de hipótesis primarias")
    print("Comparaciones por familia actual", size, flush=True)


if __name__ == "__main__":
    main()
