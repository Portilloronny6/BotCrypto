"""Revisa únicamente extremos de marca incompatibles con la apertura publicada por Bybit."""

import asyncio
import hashlib
import json

import numpy as np

from . import execution as e
from .build import atomic_json
from .download import Public, jobs_for, load, read, validate, write
from .spec import CACHE, DATA, PLANS, stamp


def contradicted(a):
    _, o, h, low, c = a.T
    if not np.isfinite(a).all() or np.any(a[:, 1:] <= 0) or np.any((c < low) | (c > h)):
        raise ValueError("Revisar manualmente las marcas. El cierre no está dentro del intervalo")
    return np.flatnonzero((o > h) | (o < low))


def extend(row, previous, hourly):
    """Incluir la apertura en el rango solo si se confirma de forma independiente."""
    t, o, h, low, c = row
    if previous[0] != t - 1 or previous[4] != o:
        raise ValueError("El cierre anterior no confirma la apertura de la marca")
    if hourly[0] != t - t % 60 or o > hourly[2] or o < hourly[3]:
        raise ValueError("El intervalo horario no confirma la apertura")
    return np.array([t, o, max(h, o), min(low, o), c])


def corroborate(raw, corrected, checks):
    """Un intervalo que reproduce la anomalía de apertura no cuenta como confirmación del rango."""
    if not np.array_equal(checks["1m"], raw):
        raise ValueError("El proveedor actualizó la marca desde la descarga inicial")
    repeated = []
    for step in (3, 5, 15, 30):
        key = f"{step}m"
        if step >= 15 and not repeated and key not in checks:
            continue
        if key not in checks:
            raise ValueError("Falta contrastar también los 15 y 30 minutos")
        t, o, h, low, c = checks[key]
        if t != raw[0] - raw[0] % step or (t == raw[0] and o != raw[1]):
            raise ValueError("Las aperturas de las marcas no concuerdan")
        if low > raw[3] or h < raw[2] or not low <= c <= h:
            raise ValueError("La marca superior contradice la negociación publicada")
        if h < corrected[2] or low > corrected[3]:
            if t != raw[0] or step >= 15:
                raise ValueError("El extremo observado es incompatible con la marca de un intervalo mayor")
            repeated.append(key)
    return repeated


async def review(client, original):
    m, s, tf, _ = original.relative_to(DATA).parts
    if (m, tf) != ("linear", "mark1m"):
        raise ValueError(f"{original} requiere revisión independiente con datos de negociación")
    target = original.with_suffix(".npz")
    if target.exists():
        return
    lo, hi = next((a, b) for *_, a, b in jobs_for(m, s, tf) if a == int(original.stem))
    a = read(original)
    ix = contradicted(a)
    stamps = load(m, s, "mark1h")
    if not len(ix) or ix[0] == 0:
        raise ValueError("El bloque requiere revisión manual")
    log = []
    for i in ix:
        t = int(a[i, 0])
        h = stamps[np.searchsorted(stamps[:, 0], t - t % 60)]
        corrected = extend(a[i], a[i - 1], h)
        checks = {}
        for step in (1, 3, 5, 15, 30):
            anchor = t - t % step
            doc = await client.get(
                "mark-price-kline",
                category=m,
                symbol=s,
                interval=step,
                start=anchor * 60000,
                end=(anchor + step) * 60000 - 1,
                limit=1,
            )
            (line,) = doc["list"]
            values = np.asarray(line, dtype=float)
            values[0] /= 60000
            if values[0] != anchor or doc["symbol"] != s or doc["category"] != m:
                raise ValueError("Respuesta de verificación incompatible")
            checks[f"{step}m"] = values.tolist()
        corroborate(a[i], corrected, checks)
        log.append(
            dict(
                par=s,
                minuto=t,
                utc=stamp(t),
                original=a[i].tolist(),
                observado=corrected.tolist(),
                cierre_anterior=float(a[i - 1, 4]),
                contraste=checks,
            )
        )
        a[i] = corrected
    validate(a, lo, hi, 1)
    atomic_json(
        original.with_suffix(".revision.json"),
        dict(sha256_original=hashlib.sha256(original.read_bytes()).hexdigest(), cambios=log),
    )
    write(target, a)
    print(s, "aperturas de marca reintegradas al rango tras cotejo", len(log))


def revisions():
    rows = []
    for path in sorted(DATA.glob("linear/*/mark1m/*.revision.json")):
        meta = json.loads(path.read_text())
        raw = path.with_suffix("").with_suffix(".revisar")
        if hashlib.sha256(raw.read_bytes()).hexdigest() != meta["sha256_original"]:
            raise ValueError("El bloque original de marcas ha cambiado")
        a, b = read(raw), read(raw.with_suffix(".npz"))
        symbol = path.parents[1].name
        hourly = load("linear", symbol, "mark1h")
        for rec in meta["cambios"]:
            i = np.searchsorted(a[:, 0], rec["minuto"])
            if not i or rec["par"] != symbol or not np.array_equal(a[i], rec["original"]):
                raise ValueError("La revisión no coincide con la fuente")
            h = hourly[np.searchsorted(hourly[:, 0], rec["minuto"] - rec["minuto"] % 60)]
            fixed = extend(a[i], a[i - 1], h)
            if not np.array_equal(fixed, rec["observado"]):
                raise ValueError("La corrección excede la apertura confirmada")
            rec["misma_anomalia"] = corroborate(a[i], fixed, rec["contraste"])
            a[i] = rec["observado"]
            rows.append(rec)
        if not np.array_equal(a, b):
            raise ValueError("Cambios de marcas sin documentar")
    return rows


def affected(rows, lev, maintenance, rec):
    """Compara el umbral de cada candidato solapado con ambas versiones de la marca."""
    t = rec["minuto"]
    live = (rows[:, e.ENTER] <= t) & (rows[:, e.EXIT] >= t)
    live &= (rows[:, e.EXIT] != t) | ~np.isin(rows[:, e.WHY], (e.GAP, e.TREND))
    side, entry = rows[live, e.DIR], rows[live, e.PRICE]
    trigger = entry * (1 - side / lev) / (1 - side * maintenance)

    def liquidated(prices):
        return np.where(side == 1, prices[3] <= trigger, prices[2] >= trigger)

    return int(live.sum()), int(np.count_nonzero(liquidated(rec["original"]) != liquidated(rec["observado"])))


def verify_effects(out, symbols):
    """Incluye rutas repetidas entre escenarios. No se cuenta cada ruta como una operación independiente."""
    records = [r for r in revisions() if r["par"] in symbols]
    limits = json.loads((DATA / "risk-linear.json").read_text())
    for symbol in sorted({r["par"] for r in records}):
        subset = [r for r in records if r["par"] == symbol]
        maintenance = float(limits[symbol]["maintenanceMargin"])
        for r in subset:
            r.update(rutas_superpuestas=0, diferencias_liquidacion=0)
        paths = []
        for plan in PLANS:
            paths.extend(
                (f, 10 if "futuros_10x" in f.name else 1) for f in (CACHE / "linear" / symbol / plan).glob("*.npz")
            )
            paths.extend((CACHE / "contratos" / symbol / f"{plan}-{lev}.npz", lev) for lev in (1, 10))
        for file, lev in paths:
            with np.load(file, allow_pickle=False) as pack:
                rows = pack["rows"]
            for record in subset:
                overlaps, different = affected(rows, lev, maintenance, record)
                record["rutas_superpuestas"] += overlaps
                record["diferencias_liquidacion"] += different
    atomic_json(out / "control_marcas.json", records)
    return dict(
        marcas_revisadas=len(records),
        cambios_liquidacion=sum(r["diferencias_liquidacion"] for r in records),
        marcas_repetidas=sum(bool(r["misma_anomalia"]) for r in records),
    )


async def main():
    async with Public(1, 1) as client:
        for name in sorted(DATA.glob("*/*/*/*.revisar")):
            await review(client, name)
    print("Marcas comprobadas", len(revisions()))


if __name__ == "__main__":
    asyncio.run(main())
