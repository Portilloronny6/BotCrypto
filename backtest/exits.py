"""Compara reglas de salida con las mismas entradas del bot. Protocolo en SALIDAS.md."""

import argparse
import csv
import json
import os
from concurrent.futures import ProcessPoolExecutor
from dataclasses import astuple, dataclass, replace
from pathlib import Path

import numpy as np
from numba import njit

from . import signals as sg
from .download import load
from .series import checked, complete, dense
from .spec import (
    BASE_SLIP,
    BE,
    CLAMP,
    DAY,
    EMA_PRE,
    END,
    FEES,
    PLANS,
    Q1,
    Q2,
    ROOT,
    SIDES,
    START,
    SYMBOLS,
    TEST,
    TF,
    TP1,
    TP2,
    TRAIL,
    VALID,
    WARM,
    stamp,
)

OUTPUT = ROOT / "output/backtest/Salidas"
STUDY_PLANS = tuple(p for p in PLANS if p != "Pruebas-1m")
# El grupo lento usa los 17 pares. Con velas de 1h o más, el recorrido de 15 minutos es suficiente.
GROUPS = {"todos": (STUDY_PLANS, "minutos"), "lentos": (("Intraday-1h", "Swing-4h", "Swing-1d"), "ampliado")}
WINDOWS = {"desarrollo": (START, VALID), "validacion": (VALID, TEST), "prueba": (TEST, END), "completo": (START, END)}

# Regla de cierre de vela relacionada con el oscilador o las medias.
NONE, WEAK, WEAK2, WEAK_EMA, WEAK_ADX, WEAK_GAIN, ZERO, CROSS10, CROSS55, TIGHTEN, CANDLE, HALF = range(12)
FIELDS = (
    "entrada",
    "salida",
    "lado",
    "precio",
    "neto",
    "bruto",
    "mfe",
    "mae",
    "motivo",
    "atr_pct",
    "financiacion",
    "senal",
)
ENTER, EXIT, DIR, PRICE, NET, GROSS, MFE, MAE, WHY, ATR_PCT, FUND, ROW = range(len(FIELDS))
OPEN, STOP, TREND, MOMENTUM = range(4)
REASONS = ("abierta", "stop", "giro", "impulso")


@dataclass(frozen=True)
class Policy:
    """Distancias en ATR de la vela de entrada. Un cero desactiva la pieza."""

    sl: float = 2.0
    ema_stop: int = 0  # Stop vigente en perpetuos, EMA55 ± 1 % hasta TP1.
    pct_targets: int = 0  # TP1, TP2 y seguimiento porcentual vigentes.
    tp: float = 0.0
    tp_frac: float = 0.0
    trail: float = 0.0
    trail_after: float = 0.0
    be_after: float = 0.0
    keep_after: float = 0.0
    keep: float = 0.0
    momentum: int = NONE
    tight: float = 0.0
    flip: int = 1  # 1 siempre, 2 solo después de TP1 (spot vigente).


def policies(market):
    base = Policy(sl=0, pct_targets=1, ema_stop=int(market == "linear"), flip=1 if market == "linear" else 2)
    book = {"actual": base, "solo_giro": Policy(sl=0)}
    for k in (1.5, 2.0, 3.0):
        book[f"actual_sl{k:g}"] = replace(base, sl=k)
    for name, rule in (
        ("lb1", WEAK),
        ("lb2", WEAK2),
        ("lb1_ema10", WEAK_EMA),
        ("lb1_adx", WEAK_ADX),
        ("lb1_gan", WEAK_GAIN),
        ("lb_cero", ZERO),
        ("ema10", CROSS10),
        ("ema55", CROSS55),
    ):
        for k in (2.0, 3.0):
            book[f"{name}_sl{k:g}"] = Policy(sl=k, momentum=rule)
    for k in (2.0, 3.0, 4.0):
        book[f"chand{k:g}"] = Policy(sl=k, trail=k)
    for k in (1.5, 2.0, 3.0):
        book[f"chand{k:g}_tras1"] = Policy(sl=2, trail=k, trail_after=1)
    book["be1_chand3"] = Policy(sl=3, trail=3, be_after=1)
    for after in (1.0, 1.5, 2.0):
        book[f"cede50_tras{after:g}"] = Policy(sl=2, keep_after=after, keep=0.5)
    for k in (3.0, 4.0):
        for tight in (1.0, 1.5):
            book[f"lb_ajusta{tight:g}_chand{k:g}"] = Policy(sl=k, trail=k, momentum=TIGHTEN, tight=tight)
    for k in (2.0, 3.0):
        book[f"lb_vela_sl{k:g}"] = Policy(sl=k, momentum=CANDLE)
        book[f"lb_mitad_chand{k:g}"] = Policy(sl=k, trail=k, momentum=HALF, tight=0.5)
        book[f"tpatr1_chand{k:g}"] = Policy(sl=k, trail=k, tp=1, tp_frac=0.5)
    return book


@njit(cache=True)
def _averages(high, low, close):
    """EMA10 y ATR(14) con las mismas recurrencias que StrategyRT."""
    n = len(close)
    fast, atr = np.empty(n), np.empty(n)
    k, a = 2 / 11, 1 / 14
    for i in range(n):
        if i == 0:
            fast[i], atr[i] = close[i], high[i] - low[i]
            continue
        fast[i] = close[i] * k + fast[i - 1] * (1 - k)
        tr = max(high[i] - low[i], abs(high[i] - close[i - 1]), abs(low[i] - close[i - 1]))
        atr[i] = atr[i - 1] * (1 - a) + tr * a
    return fast, atr


CLOSE, HIGH, LOW, FAST, SLOW, ATR, COLOR, SLOPE, BIAS = range(9)


def bars(a, f, tf):
    """Datos conocidos al cierre de cada vela de entrada, en el orden de Features."""
    cuts = np.flatnonzero(np.diff(a[:, 0]) != TF[tf]) + 1
    parts = [np.column_stack(_averages(s[:, 2], s[:, 3], s[:, 4])) for s in np.split(a, cuts)]
    extra = np.concatenate(parts)
    return np.column_stack(
        [
            a[:, 4],
            a[:, 2],
            a[:, 3],
            extra[:, 0],
            f.slow,
            extra[:, 1],
            f.color,
            f.slopes,
            np.where(f.age >= 3, f.bias, 0),
        ]
    )


@njit(cache=True)
def simulate(rec, side, opened, index, ends, data, quotes, begin, until, funding, fee, slip, pol, curve, origin):
    """Recorre una posición de importe unitario. `curve` acumula el resultado diario a mercado."""
    (
        sl,
        ema_stop,
        pct_targets,
        tp,
        tp_frac,
        trail,
        trail_after,
        be_after,
        keep_after,
        keep,
        momentum,
        tight,
        flip,
    ) = pol
    entry = quotes[opened - begin, 0] * (1 + side * slip)
    atr = data[index, ATR]
    cost = 2 * fee + slip
    # Se trabaja con side*precio. Un stop siempre sube y se activa al quedar por encima del precio.
    stop = -np.inf
    if sl:
        stop = side * entry - sl * atr
    if ema_stop:
        stop = max(stop, min(side * data[index, SLOW] * (1 - side * EMA_PRE), side * entry * (1 - side * CLAMP)))
    remaining = 1.0
    net = gross = paid = 0.0
    net -= fee  # Comisión de apertura sobre el importe completo.
    peak = side * entry
    mfe = mae = 0.0
    target1 = target2 = half = tightened = False
    seen_side = side * data[index, COLOR] in (1.0, -2.0)
    weak_run = 0
    bar = index + 1
    pay = np.searchsorted(funding[:, 0], opened, side="right")
    marked = 0.0
    reason, closed, last = OPEN, until - 1, entry
    pending = 0
    for now in range(opened, until):
        o, h, low, c = quotes[now - begin]
        # La financiación precede a cualquier salida de ese minuto.
        while pay < len(funding) and funding[pay, 0] <= now:
            if funding[pay, 0] > opened:
                amount = -side * remaining * funding[pay, 1] / entry
                net += amount
                paid += amount
            pay += 1
        while bar < len(ends) and ends[bar] <= now:
            b = data[bar]
            weak = side * b[COLOR] < 0
            weak_run = weak_run + 1 if weak else 0
            in_side = side * b[COLOR] in (1.0, -2.0)
            if flip == 1 or (flip == 2 and target1):
                if b[BIAS] == -side:
                    pending = TREND
            if not pending and momentum:
                beyond10 = side * (b[CLOSE] - b[FAST]) < 0
                gain = side * (b[CLOSE] / entry - 1) > cost
                if (
                    (momentum == WEAK and weak)
                    or (momentum == WEAK2 and weak_run >= 2)
                    or (momentum == WEAK_EMA and weak and beyond10)
                    or (momentum == WEAK_ADX and weak and b[SLOPE] == -1)
                    or (momentum == WEAK_GAIN and weak and gain)
                    or (momentum == ZERO and seen_side and not in_side)
                    or (momentum == CROSS10 and beyond10)
                    or (momentum == CROSS55 and side * (b[CLOSE] - b[SLOW]) < 0)
                ):
                    pending = MOMENTUM
                elif weak and momentum == TIGHTEN:
                    tightened = True
                elif weak and momentum == CANDLE:
                    stop = max(stop, side * (b[LOW] if side > 0 else b[HIGH]))
                elif weak and momentum == HALF and not half and not np.isnan(o):
                    half = True
                    fill = o * (1 - side * slip)
                    net += tight * (side * (fill / entry - 1) - fee * fill / entry)
                    gross += tight * side * (o / entry - 1)
                    remaining -= tight
            seen_side = seen_side or in_side
            bar += 1
        if np.isnan(o):
            continue
        if pending:
            reason, closed, last = pending, now, o
            mfe, mae = max(mfe, side * (o / entry - 1)), min(mae, side * (o / entry - 1))
            break
        first, second = (low, h) if c >= o else (h, low)
        for k in range(4):
            p = o if k == 0 else (first if k == 1 else (second if k == 2 else c))
            x = side * p
            move = side * (p / entry - 1)
            if pct_targets:
                for leg in range(2):
                    done = target1 if leg == 0 else target2
                    level = entry * (1 + side * (TP1 if leg == 0 else TP2))
                    if not done and (leg == 0 or target1) and side * (p - level) >= 0:
                        price = p if k == 0 else level
                        q = Q1 if leg == 0 else Q2
                        fill = price * (1 - side * slip)
                        net += q * (side * (fill / entry - 1) - fee * fill / entry)
                        gross += q * side * (price / entry - 1)
                        remaining -= q
                        if leg == 0:
                            target1 = True
                        else:
                            target2 = True
            elif tp and not target1 and x >= side * entry + tp * atr:
                target1 = True
                price = p if k == 0 else side * (side * entry + tp * atr)
                fill = price * (1 - side * slip)
                net += tp_frac * (side * (fill / entry - 1) - fee * fill / entry)
                gross += tp_frac * side * (price / entry - 1)
                remaining -= tp_frac
            peak = max(peak, x)
            run = peak - side * entry
            if pct_targets and target1:
                stop = max(stop, side * entry * (1 + side * BE), peak * (1 - side * TRAIL))
            if trail and run >= trail_after * atr:
                stop = max(stop, peak - trail * atr)
            if tightened:
                stop = max(stop, peak - tight * atr)
            if be_after and run >= be_after * atr:
                stop = max(stop, side * entry * (1 + side * cost))
            if keep_after and run >= keep_after * atr:
                stop = max(stop, side * entry + keep * run)
            if x <= stop:
                reason, closed = STOP, now
                last = p if k == 0 else side * stop
                move = side * (last / entry - 1)
                mfe, mae = max(mfe, move), min(mae, move)
                break
            mfe, mae = max(mfe, move), min(mae, move)
            last = p
        if reason != OPEN:
            break
        if (now + 1) % DAY == 0:
            fill = c * (1 - side * slip)
            value = net + remaining * (side * (fill / entry - 1) - fee * fill / entry)
            curve[(now - origin) // DAY] += value - marked
            marked = value
    fill = last * (1 - side * slip)
    net += remaining * (side * (fill / entry - 1) - fee * fill / entry)
    gross += remaining * side * (last / entry - 1)
    curve[(closed - origin) // DAY] += net - marked
    rec[ENTER], rec[EXIT], rec[DIR], rec[PRICE] = opened, closed, side, entry
    rec[NET], rec[GROSS], rec[MFE], rec[MAE] = net, gross, mfe, mae
    rec[WHY], rec[ATR_PCT], rec[FUND], rec[ROW] = reason, atr / entry, paid, index


@njit(cache=True)
def run(rows, index, ends, data, quotes, begin, start, until, mode, funding, fee, slip, pol):
    """Una posición por par. Conserva la guarda de reentrada y la inversión inmediata de BOTH."""
    out = np.empty((len(rows), len(FIELDS)))
    curve = np.zeros((until - start) // DAY)
    n = 0
    busy = lock_buy = lock_sell = -2
    turned = 0
    for i in range(len(rows)):
        row = rows[i]
        t, side = int(row[sg.TIME]), int(row[sg.SIDE])
        if t <= start or t >= until or t < begin or row[sg.AGE] < WARM or (mode and side != mode):
            continue
        if not row[sg.SLOPE]:
            continue
        valid = True
        for column in (sg.LEVEL, sg.ADX1, sg.ADX2):
            level = row[column]
            valid = valid and (np.isnan(level) or 23 < level <= 34)
        if not valid:
            continue
        if t < busy or (t == busy and not (mode == 0 and turned == -side)):
            continue
        if row[sg.TOUCH] <= (lock_buy if side == 1 else lock_sell) or np.isnan(quotes[t - begin, 0]):
            continue
        rec = out[n]
        simulate(rec, side, t, index[i], ends, data, quotes, begin, until, funding, fee, slip, pol, curve, start)
        busy = int(rec[EXIT])
        # Solo un cierre de vela deja libre el par en el mismo instante.
        turned = side if rec[WHY] in (TREND, MOMENTUM) else 0
        if side == 1:
            lock_buy = busy
        else:
            lock_sell = busy
        n += 1
    return out[:n].copy(), curve


def expand(candles):
    """Recorre la vela de 15 minutos en su primer minuto y conserva el cierre en los catorce restantes."""
    out = np.repeat(candles[:, :5], 15, axis=0)
    offset = np.tile(np.arange(15), len(candles))
    out[:, 0] += offset
    later = offset > 0
    out[later, 1:4] = out[later, 4:5]
    return out


def quotes_for(market, symbol, source="minutos"):
    """`minutos` exige un precio por minuto. `ampliado` admite velas de 15 minutos. Los demás fuerzan una fuente."""
    if source in ("minutos", "ampliado") and complete(market, symbol, "1m"):
        return checked(market, symbol, "1m"), "ultimo"
    if source in ("minutos", "ampliado", "marca") and market == "linear" and complete(market, symbol, "mark1m"):
        return load(market, symbol, "mark1m"), "marca"
    if source in ("ampliado", "velas15"):
        return expand(checked(market, symbol, "15m")), "velas15"
    return None, ""


def funding_for(market, symbol, source):
    if market != "linear":
        return np.empty((0, 2))
    time, rate = load(market, symbol, "funding").T
    hourly = load(market, symbol, "mark1h")
    price = np.full(len(time), np.nan)
    for series in (hourly, source):
        _, ix, jx = np.intersect1d(time, series[:, 0], assume_unique=True, return_indices=True)
        take = np.isnan(price[ix])
        price[ix[take]] = series[jx[take], 1]
    # Un par puede publicar tasas antes de su primer precio. Ahí todavía no hay entradas posibles.
    if np.isnan(price[time >= max(START, source[0, 0])]).any():
        raise ValueError(f"Falta el precio de un pago de financiación de {symbol}")
    ok = np.isfinite(price)
    return np.column_stack([time, rate * price])[ok]


def compute(job):
    """Todas las reglas, direcciones y períodos de un par."""
    market, symbol, prices, plans, slip, windows = job
    raw, source = quotes_for(market, symbol, prices)
    if raw is None:
        return []
    begin = max(START, int(raw[0, 0]))
    quotes = dense(raw, begin, END, [1, 2, 3, 4])
    funding = funding_for(market, symbol, raw)
    frames = {tf: checked(market, symbol, tf) for tf in TF if tf != "1m"}
    feats = {tf: sg.features(a, tf) for tf, a in frames.items()}
    results = []
    for plan in plans:
        root = PLANS[plan][0]
        data = bars(frames[root], feats[root], root)
        ends = feats[root].end
        rows = sg.build(plan, feats).rows
        index = np.searchsorted(ends, rows[:, sg.TIME].astype(np.int64))
        for mode in ("BUY",) if market == "spot" else ("BUY", "SELL", "BOTH"):
            for name, pol in policies(market).items():
                values = tuple(float(v) for v in astuple(pol))
                for period in windows:
                    a, b = WINDOWS[period]
                    trades, curve = run(
                        rows, index, ends, data, quotes, begin, a, b, SIDES[mode], funding, FEES[market], slip, values
                    )
                    if not np.isclose(curve.sum(), trades[:, NET].sum(), atol=1e-8):
                        raise ArithmeticError("La curva diaria no concilia con las operaciones")
                    results.append(((market, mode, plan, period, name), symbol, source, trades, curve))
    return results


def drawdown(curve):
    total = np.r_[0.0, np.cumsum(curve)]
    return float((np.maximum.accumulate(total) - total).max())


def summary(trades, curve):
    """Importe constante por operación. 0,01 equivale al 1 % de ese importe."""
    n = len(trades)
    if not n:
        return dict(operaciones=0, neto=0.0, caida=0.0, puntuacion=0.0)
    net = trades[:, NET]
    wins, losses = net[net > 0].sum(), -net[net < 0].sum()
    ahead = trades[:, MFE] > 0.01
    return dict(
        operaciones=n,
        neto=float(net.sum()),
        caida=drawdown(curve),
        puntuacion=float(net.sum()) - drawdown(curve),
        media_pb=float(net.mean() * 1e4),
        acierto=float((net > 0).mean()),
        factor=float(wins / losses) if losses else float("inf"),
        ganancia_media=float(net[net > 0].mean()) if (net > 0).any() else 0.0,
        perdida_media=float(net[net < 0].mean()) if (net < 0).any() else 0.0,
        peor=float(net.min()),
        peor_en_curso=float(trades[:, MAE].min()),
        horas_mediana=float(np.median(trades[:, EXIT] - trades[:, ENTER]) / 60),
        horas_max=float((trades[:, EXIT] - trades[:, ENTER]).max() / 60),
        cedido_medio=float((trades[:, MFE] - trades[:, GROSS]).mean()),
        # Operaciones que llegaron a ganar más del 1 % y terminaron perdiendo.
        de_ganar_a_perder=float((net[ahead] < 0).mean()) if ahead.any() else 0.0,
        abiertas=int((trades[:, WHY] == OPEN).sum()),
        **{f"por_{r}": int((trades[:, WHY] == i).sum()) for i, r in enumerate(REASONS) if i},
    )


def collect(jobs, workers):
    book: dict[tuple, list] = {}
    with ProcessPoolExecutor(workers) as pool:
        for results in pool.map(compute, jobs):
            for key, symbol, source, trades, curve in results:
                book.setdefault(key, []).append((symbol, source, trades, curve))
    return book


def pooled(items):
    return np.concatenate([t for *_, t, _ in items]), np.sum([c for *_, c in items], axis=0)


def ranking(table, period, minimum=30):
    """Puesto medio por celda de compra o venta con muestra suficiente en desarrollo."""
    cells = sorted({k[:3] for k in table if k[1] != "BOTH"})
    cells = [c for c in cells if table[(*c, "desarrollo", "actual")]["operaciones"] >= minimum]
    names = list(dict.fromkeys(k[4] for k in table))
    ranks = np.array(
        [
            np.argsort(
                np.argsort([-table[(*cell, period, n)]["puntuacion"] for n in names], kind="stable"), kind="stable"
            )
            + 1.0
            for cell in cells
        ]
    )
    net = np.array([[table[(*cell, period, n)]["neto"] for n in names] for cell in cells])
    return cells, names, ranks, net


def bootstrap(diff, block, repeats=10_000, seed=31122026):
    """Remuestreo circular por bloques de la diferencia diaria acumulada."""
    n = len(diff)
    rng = np.random.default_rng([seed, n, block])
    starts = rng.integers(0, n, size=(repeats, -(-n // block)))
    offsets = (starts[:, :, None] + np.arange(block)).reshape(repeats, -1)[:, :n] % n
    totals = diff[offsets].sum(axis=1)
    centered = np.abs(totals - diff.sum()) >= abs(diff.sum())
    return dict(
        diferencia=float(diff.sum()),
        inferior=float(np.quantile(totals, 0.025)),
        superior=float(np.quantile(totals, 0.975)),
        p=float((centered.sum() + 1) / (repeats + 1)),
    )


def write(path: Path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    names = list(dict.fromkeys(k for r in rows for k in r))
    with path.open("w", newline="", encoding="utf-8-sig") as out:
        writer = csv.DictWriter(out, names)
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fase", choices=("desarrollo", "validacion", "prueba"), default="desarrollo")
    parser.add_argument("--grupo", choices=tuple(GROUPS), default="todos")
    parser.add_argument("--procesos", type=int, default=max(1, (os.cpu_count() or 2) // 2))
    parser.add_argument("--contraste", nargs="*", default=(), help="Reglas que se comparan con la actual")
    parser.add_argument("--slip", type=float, default=BASE_SLIP)
    parser.add_argument("--out", type=Path, default=OUTPUT)
    args = parser.parse_args()
    # Cada fase añade solo el período que le corresponde. Así 2026 no se calcula por accidente.
    order = ("desarrollo", "validacion", "prueba")
    windows = order[: order.index(args.fase) + 1]
    plans, prices = GROUPS[args.grupo]
    jobs = [(m, s, prices, plans, args.slip, windows) for m in ("spot", "linear") for s in SYMBOLS]
    book = collect(jobs, args.procesos)
    table = {key: summary(*pooled(items)) for key, items in book.items()}
    rows = [dict(zip(("mercado", "modo", "plan", "periodo", "regla"), k, strict=True)) | v for k, v in table.items()]
    write(args.out / f"resumen-{args.grupo}-{args.fase}.csv", rows)
    pairs = [
        dict(zip(("mercado", "modo", "plan", "periodo", "regla"), k, strict=True))
        | {"par": symbol, "precio": source}
        | summary(trades, curve)
        for k, items in book.items()
        for symbol, source, trades, curve in items
    ]
    write(args.out / f"pares-{args.grupo}-{args.fase}.csv", pairs)
    report = {"slip": args.slip, "corte": stamp(END)}
    for period in windows:
        cells, names, ranks, net = ranking(table, period)
        order_by = np.argsort(ranks.mean(axis=0), kind="stable")
        report[period] = {
            "celdas": ["/".join(c) for c in cells],
            "puestos": {
                names[i]: {
                    "puesto_medio": float(ranks[:, i].mean()),
                    "neto": float(net[:, i].sum()),
                    "celdas_en_positivo": int((net[:, i] > 0).sum()),
                    "mejora_a_actual": int((net[:, i] > net[:, names.index("actual")]).sum()),
                }
                for i in order_by
            },
        }
    contrasts = []
    for rule in args.contraste:
        for period in windows:
            for scope in ("spot+perpetuos", "perpetuos"):
                cells = [tuple(c.split("/")) for c in report[period]["celdas"]]
                cells = [c for c in cells if scope != "perpetuos" or c[0] == "linear"]
                pair = [np.sum([pooled(book[(*c, period, n)])[1] for c in cells], axis=0) for n in ("actual", rule)]
                for block in (14, 60):
                    contrasts.append(
                        {"regla": rule, "periodo": period, "ambito": scope, "bloque": block}
                        | {"neto_actual": float(pair[0].sum()), "neto_regla": float(pair[1].sum())}
                        | {"caida_actual": drawdown(pair[0]), "caida_regla": drawdown(pair[1])}
                        | bootstrap(pair[1] - pair[0], block)
                    )
    if contrasts:
        write(args.out / f"contrastes-{args.grupo}-{args.fase}.csv", contrasts)
    (args.out / f"puestos-{args.grupo}-{args.fase}.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8"
    )
    for period in windows:
        print(f"\n{period} · {len(report[period]['celdas'])} celdas")
        for name, r in report[period]["puestos"].items():
            print(
                f"{name:24s} puesto {r['puesto_medio']:5.1f}  neto {r['neto']:+8.3f}  "
                f"positivas {r['celdas_en_positivo']:2d}  mejora {r['mejora_a_actual']:2d}"
            )
    for r in contrasts:
        print(
            f"{r['periodo']:11s} {r['ambito']:15s} {r['regla']:18s} actual {r['neto_actual']:+.3f} regla {r['neto_regla']:+.3f} "
            f"caída {r['caida_actual']:.3f}/{r['caida_regla']:.3f} bloque {r['bloque']} "
            f"dif {r['diferencia']:+.3f} [{r['inferior']:+.3f}, {r['superior']:+.3f}] p={r['p']:.3f}"
        )


if __name__ == "__main__":
    main()
