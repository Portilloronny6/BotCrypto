"""Señales causales. El régimen descriptivo no bloquea entradas en StrategyRT."""

from dataclasses import dataclass

import numpy as np
from numba import njit

from .spec import INTERVAL_MINUTES, PLANS, WARM


@njit(cache=True)
def _trends(high, low, close):
    """Recurrencias de EMAState y ADXState, sin redondear ni usar fastmath."""
    n = len(close)
    fast, slow, adx = np.empty(n), np.empty(n), np.empty(n)
    atr = plus = minus = 0.0
    k1, k2, alpha = 2 / 11, 2 / 56, 1 / 14
    for i in range(n):
        if i == 0:
            fast[i] = slow[i] = close[i]
            atr = high[i] - low[i]
            adx[i] = 0.0
            continue
        fast[i] = close[i] * k1 + fast[i - 1] * (1 - k1)
        slow[i] = close[i] * k2 + slow[i - 1] * (1 - k2)
        tr = max(high[i] - low[i], abs(high[i] - close[i - 1]), abs(low[i] - close[i - 1]))
        atr = atr * (1 - alpha) + tr * alpha if atr else tr
        up = high[i] - high[i - 1]
        down = low[i - 1] - low[i]
        plus = plus * (1 - alpha) + (up if up > down and up > 0 else 0.0) * alpha
        minus = minus * (1 - alpha) + (down if down > up and down > 0 else 0.0) * alpha
        a = 100 * (plus / atr) if atr else 0.0
        b = 100 * (minus / atr) if atr else 0.0
        dx = 100 * abs(a - b) / (a + b) if (a + b) else 0.0
        adx[i] = adx[i - 1] * (1 - alpha) + dx * alpha
    return fast, slow, adx


def _fit(window):
    if len(window) < 2:
        return float(window[-1])
    slope, offset = np.polyfit(np.arange(len(window)), window, 1)
    return slope * (len(window) - 1) + offset


def lazybear(high, low, close):
    """Proyección lineal en el último punto. Recalcula empates con la función de producción."""
    n = len(close)
    result = np.zeros(n)
    falling = np.zeros(n, dtype=bool)
    if n < 20:
        return result, falling
    sliding = np.lib.stride_tricks.sliding_window_view
    center = (sliding(high, 20).max(axis=1) + sliding(low, 20).min(axis=1)) / 2.0
    x = close[19:] - (center + sliding(close, 20).mean(axis=1)) / 2.0
    for i in range(min(19, len(x))):
        result[i + 19] = _fit(x[: i + 1])
    if len(x) < 20:
        falling[1:] = result[:-1] > result[1:]
        return result, falling
    # Mínimos cuadrados en [0,19]. Cada peso depende solo de la posición.
    w = 1 / 20 + (np.arange(20) - 9.5) / 70
    result[38:] = np.correlate(x, w, mode="valid")
    falling[1:] = result[:-1] > result[1:]
    # Cada tolerancia usa solo la escala conocida al cierre. Un empate actual
    # puede exigir recalcular el punto anterior, pero no modificar su señal.
    eps = np.maximum(1e-10, np.maximum.accumulate(np.abs(x))[19:]) * 5e-14
    near = (np.abs(result[38:]) < eps) | (np.abs(np.diff(result[37:])) < eps)
    for i in np.flatnonzero(near) + 38:
        segment = x[i - 38 : i - 18]
        previous = x[max(0, i - 39) : i - 19]
        result[i] = _fit(segment) if segment.any() else 0.0
        falling[i] = (_fit(previous) if previous.any() else 0.0) > result[i]
    return result, falling


@njit(cache=True)
def _flags(lb, falling, adx):
    n = len(lb)
    color = np.zeros(n, np.int8)
    slope = np.zeros(n, np.int8)
    strict = np.ones(n, np.bool_)
    greens = reds = 0
    arm_green = arm_red = False
    for i in range(2, n):
        if adx[i] > adx[i - 1] > adx[i - 2]:
            slope[i] = 1
        elif adx[i] < adx[i - 1] < adx[i - 2]:
            slope[i] = -1
        # 1 verde claro, 2 rojo oscuro, -1 rojo claro, -2 verde oscuro.
        if lb[i] > 0:
            color[i] = -2 if falling[i] else 1
        elif lb[i] < 0:
            color[i] = -1 if falling[i] else 2
        if color[i] == 2:
            arm_green = True
            greens = 0
        elif color[i] == 1:
            greens = greens + 1 if arm_green else 0
            strict[i] = greens <= 5
        else:
            arm_green = False
            greens = 0
        if color[i] == -2:
            arm_red = True
            reds = 0
        elif color[i] == -1:
            reds = reds + 1 if arm_red else 0
            strict[i] = reds <= 5
        else:
            arm_red = False
            reds = 0
    return color, slope, strict


@dataclass
class Features:
    end: np.ndarray
    age: np.ndarray
    bias: np.ndarray
    adx: np.ndarray
    slow: np.ndarray
    color: np.ndarray
    slopes: np.ndarray
    strict: np.ndarray
    touch_buy: np.ndarray
    touch_sell: np.ndarray


def _segment(a, step):
    _, _, high, low, close = a[:, :5].T
    fast, slow, adx = _trends(high, low, close)
    lb, falling = lazybear(high, low, close)
    color, slope, strict = _flags(lb, falling, adx)
    bias = np.where((close > fast) & (fast > slow), 1, np.where((close < fast) & (fast < slow), -1, 0)).astype(np.int8)
    # App usa la EMA55 de presentación (cuatro decimales) al desbloquear una nueva entrada.
    rounded = np.round(slow, 4)
    ties = np.flatnonzero(np.abs(slow * 10000 - np.floor(slow * 10000) - 0.5) < 1e-6)
    for i in ties:
        rounded[i] = round(float(slow[i]), 4)
    end = a[:, 0].astype(np.int64) + step
    return (
        end,
        np.arange(1, len(a) + 1, dtype=np.int32),
        bias,
        adx,
        slow,
        color,
        slope,
        strict,
        np.maximum.accumulate(np.where((low <= rounded) & (rounded > 0), end, -1)),
        np.maximum.accumulate(np.where((high >= rounded) & (rounded > 0), end, -1)),
    )


def features(a, tf):
    step = INTERVAL_MINUTES[tf]
    if not len(a) or (np.diff(a[:, 0]) <= 0).any():
        raise ValueError(f"Serie inválida en {tf}")
    cuts = np.flatnonzero(np.diff(a[:, 0]) != step) + 1
    if not cuts.size:
        return Features(*_segment(a, step))
    parts = [_segment(section, step) for section in np.split(a, cuts)]
    return Features(*(np.concatenate(items) for items in zip(*parts, strict=True)))


# Columnas de las oportunidades antes del rango. Cada fila ya exige orden de EMA y colores.
TIME, SIDE, EMA, TOUCH, LEVEL, ADX1, ADX2, SLOPE, AGE, ROOT_SLOPE = range(10)


@dataclass
class Signals:
    rows: np.ndarray
    up_times: np.ndarray
    down_times: np.ndarray
    # end, número de velas, sentido base, color y pendiente, pendientes MTF, lista
    funnel: np.ndarray


def build(plan: str | tuple[str, ...], frames, *, lag=False):
    """Acepta un nombre del catálogo o una entrada con hasta dos confirmaciones cerradas."""
    root_tf, *deps = PLANS[plan] if isinstance(plan, str) else plan
    if len(deps) > 2:
        raise ValueError("El motor admite hasta dos confirmaciones")
    r = frames[root_tf]
    root_color = (r.bias * r.color > 0) & r.strict
    root_slope = r.slopes == np.where(np.abs(r.color) == 1, 1, -1)
    color = root_color.copy()
    slope = root_slope.copy()
    min_age = r.age.copy()
    levels = []
    for tf in deps:
        dep = frames[tf]
        ix = np.searchsorted(dep.end, r.end, side="left" if lag else "right") - 1
        safe = np.maximum(ix, 0)
        # Una confirmación caducada nunca se propaga sobre un hueco.
        valid = (ix >= 0) & ((r.end - dep.end[safe]) < (INTERVAL_MINUTES[tf] + int(lag)))
        min_age = np.minimum(min_age, np.where(valid, dep.age[safe], 0))
        color &= valid & (dep.bias[safe] == r.bias) & (r.bias * dep.color[safe] > 0)
        slope &= dep.slopes[safe] == np.where(np.abs(dep.color[safe]) == 1, 1, -1)
        levels.append(dep.adx[safe])
    eligible = min_age >= WARM
    raw = root_color & root_slope
    root_band = (r.adx > 23) & (r.adx <= 34)
    # Etapas no excluyentes para distinguir la raíz del requisito adicional de confirmación.
    funnel = np.column_stack([r.end, min_age, r.bias, root_color, raw, raw & root_band, color, color & slope])
    filt = eligible & color
    sel = np.flatnonzero(filt)
    if not len(sel):
        rows = np.empty((0, 10))
    else:
        deps_adx = [v[sel] for v in levels] + [np.full(len(sel), np.nan)] * (2 - len(levels))
        rows = np.column_stack(
            [
                r.end[sel],
                r.bias[sel],
                r.slow[sel],
                np.where(r.bias[sel] > 0, r.touch_buy[sel], r.touch_sell[sel]),
                r.adx[sel],
                *deps_adx,
                slope[sel],
                min_age[sel],
                root_slope[sel],
            ]
        )
    return Signals(rows, r.end[(r.bias == 1) & (r.age >= 3)], r.end[(r.bias == -1) & (r.age >= 3)], funnel)
