"""Reproducción por eventos. No contiene rutas de envío de órdenes ni lee credenciales."""

from dataclasses import dataclass

import numpy as np
from numba import njit

from .signals import ADX1, ADX2, AGE, EMA, LEVEL, SIDE, SLOPE, TIME, TOUCH
from .spec import BASE_SLIP, BE, CLAMP, DAY, EMA_PRE, TP1, TP2, TRAIL, WARM

# Guarda el precio observado de cada tramo. La contabilidad aplica cada coste exactamente una vez.
ENTER, EXIT, DIR, RAW, PRICE, T1, P1, T2, P2, LAST, WHY, MAE, MFE, A0, A1, A2, DECISION = range(17)
WIDTH = 17
OPEN, PRETRAIL, POSTTRAIL, TREND, LIQUIDATION, GAP, DAY_END = range(7)
REASONS = ("abierta", "stop_previo", "seguimiento", "tendencia", "liquidacion_estimada", "hueco", "cierre_diario")


@dataclass(frozen=True)
class Execution:
    slip: float = BASE_SLIP
    path: int = 0  # 0 por color de vela, 1 adverso primero, 2 favorable primero, 3 solo apertura y cierre
    delay: int = 0
    protect: int = 0  # 1 ambas protecciones previas, 2 solo stop, 3 solo cambio de tendencia
    leverage: int = 1
    lag: bool = False
    warm: int = WARM
    wait_volume: bool = False


def experiments(market):
    cases = {
        "base": Execution(),
        "desl_0": Execution(slip=0.0),
        "desl_5": Execution(slip=0.0005),
        "desl_10": Execution(slip=0.001),
        "adverso_primero": Execution(path=1),
        "favorable_primero": Execution(path=2),
        "solo_cierres": Execution(path=3),
        "retraso_1m": Execution(delay=1),
        "esperar_volumen": Execution(wait_volume=True),
        "confirmacion_previa": Execution(lag=True),
        "historia_200": Execution(warm=200),
    }
    if market == "spot":
        cases["proteccion_previa"] = Execution(protect=1)
        cases["solo_stop_previo"] = Execution(protect=2)
        cases["solo_giro_previo"] = Execution(protect=3)
    else:
        cases["futuros_10x"] = Execution(leverage=10)
        cases["futuros_10x_5pb"] = Execution(leverage=10, slip=0.0005)
    return cases


@njit(cache=True)
def barrier_path(
    rec, signal, quotes, begin, until, opposite, mark, mmr, linear, leverage, protect, slip, path, delay, filled_at=-1
):
    """Recorre una sola posición de una unidad. Las cantidades se calculan después, con saldo compartido."""
    side = int(signal[SIDE])
    opened = int(signal[TIME]) + delay if filled_at < 0 else filled_at
    raw = quotes[opened - begin, 0]
    entry = raw * (1 + side * slip)
    tp1 = entry * (1 + side * TP1)
    tp2 = entry * (1 + side * TP2)
    be = entry * (1 + side * BE)
    stop = signal[EMA] * (1 - side * EMA_PRE)
    bound = entry * (1 - side * CLAMP)
    stop = min(stop, bound) if side == 1 else max(stop, bound)
    bankruptcy = entry * (1 - side / leverage)
    liquidation = bankruptcy / (1 - side * mmr)
    peak = entry
    t1 = t2 = -1
    p1 = p2 = 0.0
    mae = mfe = 0.0
    # El cierre por vela solo opera después del TP1 en spot, salvo ensayo de protección.
    flip = until
    pre_stop = linear or protect in (1, 2)
    pre_trend = linear or protect in (1, 3)
    if pre_trend:
        idx = np.searchsorted(opposite, opened, side="right")
        if idx < len(opposite):
            flip = opposite[idx] + delay
    reason = OPEN
    last = entry
    closed = until - 1
    gap = False
    for now in range(opened, until):
        j = now - begin
        o, h, low, c = quotes[j]
        if np.isnan(o):
            gap = True
            continue
        if gap or now >= flip:
            reason = GAP if gap else TREND
            last = o
            closed = now
            mae = min(mae, side * (last / entry - 1))
            mfe = max(mfe, side * (last / entry - 1))
            break
        # Estrés conservador en coincidencias intraminuto de liquidación y stop.
        if linear and ((side == 1 and mark[j, 0] <= liquidation) or (side == -1 and mark[j, 1] >= liquidation)):
            reason = LIQUIDATION
            last = bankruptcy
            closed = now
            mae = min(mae, -1.0 / leverage)
            break
        low_first = (c >= o) if path == 0 else ((side == 1) if path == 1 else (side == -1))
        first = low if low_first else h
        second = h if low_first else low
        for k in range(4):
            if path == 3 and k in (1, 2):
                continue
            p = o if k == 0 else (first if k == 1 else (second if k == 2 else c))
            # En un salto de apertura se obtiene el primer precio disponible. Dentro
            # de la vela se imputa el cruce, sin atribuir a los parciales todo el extremo.
            if t1 == -1 and side * (p - tp1) >= 0:
                t1 = now
                p1 = p if k == 0 else tp1
                if not pre_trend:
                    idx = np.searchsorted(opposite, now, side="right")
                    if idx < len(opposite):
                        flip = opposite[idx] + delay
            if t1 != -1 and t2 == -1 and side * (p - tp2) >= 0:
                t2 = now
                p2 = p if k == 0 else tp2
            if side * (p - peak) > 0:
                peak = p
            if t1 != -1:
                relative = peak * (1 - side * TRAIL)
                stop = max(be, relative) if side == 1 else min(be, relative)
            if (pre_stop or t1 != -1) and side * (p - stop) <= 0:
                reason = POSTTRAIL if t1 != -1 else PRETRAIL
                closed = now
                last = p if k == 0 else stop
                mae = min(mae, side * (last / entry - 1))
                mfe = max(mfe, side * (last / entry - 1))
                break
            mae = min(mae, side * (p / entry - 1))
            mfe = max(mfe, side * (p / entry - 1))
            last = p
        if reason != OPEN:
            break
    rec[ENTER] = opened
    rec[EXIT] = closed
    rec[DIR] = side
    rec[RAW] = raw
    rec[PRICE] = entry
    rec[T1] = t1
    rec[P1] = p1
    rec[T2] = t2
    rec[P2] = p2
    rec[LAST] = last
    rec[WHY] = reason
    rec[MAE] = mae
    rec[MFE] = mfe
    rec[A0] = signal[LEVEL]
    rec[A1] = signal[ADX1]
    rec[A2] = signal[ADX2]
    rec[DECISION] = signal[TIME]


@njit(cache=True)
def allowed(level, minimum, maximum):
    return (minimum == 0 or level > minimum) and (maximum == 100 or level <= maximum)


@njit(cache=True)
def replay(
    rows,
    up_times,
    down_times,
    quotes,
    begin,
    start,
    until,
    step,
    mode,
    rule,
    mark,
    mmr,
    linear,
    settings,
    cache,
    first_active=None,
    close_daily=False,
):
    """Mantiene los bloqueos del gestor de Telegram. Una salida por vela no permite invertir en ese cierre."""
    slip, path, delay, protect, leverage, warm = settings
    lower, upper, lower_dep, upper_dep, require_slope = rule
    count = episodes = busy = reentry = missing = n = 0
    prev_time = prev_side = -1
    busy_until = -2
    lock_buy = lock_sell = -2
    chosen = np.empty(len(rows), np.int32)
    for i in range(len(rows)):
        row = rows[i]
        t = int(row[TIME])
        side = int(row[SIDE])
        if t <= start or t + delay >= until or t < begin or row[AGE] < warm:
            continue
        if mode and side != mode:
            continue
        if require_slope and not row[SLOPE]:
            continue
        if not allowed(row[LEVEL], lower, upper):
            continue
        if not np.isnan(row[ADX1]) and not allowed(row[ADX1], lower_dep, upper_dep):
            continue
        if not np.isnan(row[ADX2]) and not allowed(row[ADX2], lower_dep, upper_dep):
            continue
        count += 1
        if prev_side != side or prev_time + step != t:
            episodes += 1
        prev_time = t
        prev_side = side
        if t <= busy_until:
            busy += 1
            continue
        if row[TOUCH] <= (lock_buy if side == 1 else lock_sell):
            reentry += 1
            continue
        index = t + delay - begin
        fill = t + delay if first_active is None else int(first_active[index])
        if np.isnan(quotes[index, 0]) or fill >= until:
            missing += 1
            continue
        rec = cache[i]
        if not rec[PRICE]:
            opposite = down_times if side == 1 else up_times
            cutoff = min(until, (fill // DAY + 1) * DAY) if close_daily else until
            barrier_path(
                rec, row, quotes, begin, cutoff, opposite, mark, mmr, linear, leverage, protect, slip, path, delay, fill
            )
            # El contrafactual liquida el remanente al último cierre de minuto de ese día.
            if close_daily and rec[WHY] == OPEN and cutoff % DAY == 0:
                rec[WHY] = DAY_END
        chosen[n] = i
        n += 1
        busy_until = int(rec[EXIT])
        if side == 1:
            lock_buy = busy_until
        else:
            lock_sell = busy_until
    return chosen[:n].copy(), (count, episodes, busy, reentry, missing, n)


def settings(ex):
    return (ex.slip, ex.path, ex.delay, ex.protect, ex.leverage, ex.warm)
