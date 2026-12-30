"""Salida por pérdida de fuerza de LazyBear, simétrica para largos y cortos.

La pérdida de fuerza no cierra por sí sola, porque a menudo es una falsa alarma. Acerca el
stop al mejor precio alcanzado y deja que el mercado decida. El estudio está en backtest/SALIDAS.md.
"""

import math
import time

CLASSIC, LAZYBEAR, AUTO = "classic", "lazybear", "auto"
MODES = (AUTO, LAZYBEAR, CLASSIC)
LABELS = {AUTO: "Automática", LAZYBEAR: "LazyBear + ATR", CLASSIC: "Clásica (TP1/TP2)"}
# Fracción de la distancia a la liquidación que puede ocupar el stop inicial.
LIQUIDATION_SHARE = 0.8


def maintenance_rate(info: dict | None) -> float:
    """Margen de mantenimiento aproximado del primer tramo, la mitad del inicial con el apalancamiento máximo."""
    try:
        top = float(((info or {}).get("leverageFilter") or {}).get("maxLeverage") or 0)
    except (TypeError, ValueError):
        top = 0.0
    return 0.5 / top if top >= 1 else 0.01


def resolve(mode: str, interval: str) -> str:
    """En automático solo se usa donde el estudio encontró mejora, con entradas de 1h o más."""
    if mode != AUTO:
        return mode
    return CLASSIC if interval.endswith("m") else LAZYBEAR


def is_momentum(meta: dict | None) -> bool:
    return (meta or {}).get("exit_mode") == LAZYBEAR


def setup(
    side: str,
    entry: float,
    atr: float | None,
    *,
    stop_atr: float,
    tight_atr: float,
    signal_at: int,
    leverage: int | None = None,
    maintenance: float = 0.0,
) -> dict:
    """Metadatos de una posición nueva. Vacío si no hay un ATR utilizable y debe seguir la salida clásica."""
    if atr is None or not math.isfinite(atr) or atr <= 0 or not math.isfinite(entry) or entry <= 0:
        return {}
    distance = stop_atr * atr
    if leverage and leverage > 1:
        # Con margen aislado, un stop más lejano que la liquidación no protegería nada.
        room = max(1 / leverage - maintenance, 0.2 / leverage)
        distance = min(distance, entry * LIQUIDATION_SHARE * room)
    # Una compra sin apalancar no puede tener un stop negativo.
    distance = min(distance, entry * 0.95)
    sign = 1 if side == "long" else -1
    return {
        "exit_mode": LAZYBEAR,
        "exit_atr": float(atr),
        "exit_stop_atr": float(stop_atr),
        "exit_tight_atr": float(tight_atr),
        "exit_tight": False,
        "exit_signal_at": int(signal_at),
        "trail_stop": entry - sign * distance,
        "trail_init_source": "atr",
    }


def keep_clear(meta: dict, side: str, liquidation: float | None) -> None:
    """Con el precio de liquidación ya calculado, el stop inicial se ajusta a la distancia real."""
    sign = 1 if side == "long" else -1
    entry = float(meta["entry"])
    room = (entry - float(liquidation)) * sign if liquidation else 0.0
    if is_momentum(meta) and room > 0:
        limit = entry - sign * LIQUIDATION_SHARE * room
        meta["trail_stop"] = max(meta["trail_stop"], limit) if sign > 0 else min(meta["trail_stop"], limit)


def advance(meta: dict, side: str, last: float | None = None) -> float:
    """Actualiza el mejor precio y el stop. El stop solo se mueve a favor de la posición."""
    sign = 1 if side == "long" else -1
    key = "peak" if sign > 0 else "trough"
    best = float(meta.get(key) or meta["entry"])
    if last is not None:
        best = max(best, last) if sign > 0 else min(best, last)
    distance = float(meta["exit_tight_atr"] if meta.get("exit_tight") else meta["exit_stop_atr"]) * meta["exit_atr"]
    stop = best - sign * distance
    previous = meta.get("trail_stop")
    if previous is not None:
        stop = sign * max(sign * stop, sign * float(previous))
    meta[key] = best
    meta["trail_stop"] = stop
    return stop


def on_weakness(meta: dict, side: str, weak_at: int | None) -> bool:
    """Acerca el stop si una vela posterior a la señal perdió fuerza. Devuelve si hubo un cambio."""
    if not is_momentum(meta) or meta.get("exit_tight") or weak_at is None or weak_at <= meta["exit_signal_at"]:
        return False
    meta["exit_tight"] = True
    meta["exit_tight_at"] = int(weak_at)
    advance(meta, side)
    return True


# Cambian con casi cada precio favorable. Se guardan agrupados porque no deciden nada por sí solos.
PROGRESS = frozenset({"peak", "trough", "trail_stop", "trail_updated_at"})


def decisive(meta: dict) -> dict:
    """Metadatos cuyo cambio debe guardarse antes de seguir."""
    return {key: value for key, value in meta.items() if key not in PROGRESS}


def postpone(meta: dict) -> int:
    """Espacia los reintentos de un cierre rechazado, de dos segundos a un minuto. Devuelve cuántos van."""
    tries = int(meta.get("exit_tries") or 0) + 1
    meta["exit_tries"] = tries
    meta["exit_retry_at"] = time.monotonic() + min(60, 2**tries)
    return tries


def settled(meta: dict) -> None:
    """El incidente terminó. El siguiente empieza con la espera corta y vuelve a avisar."""
    meta.pop("exit_tries", None)
    meta.pop("exit_retry_at", None)


def on_hold(meta: dict) -> bool:
    """Una orden incierta detiene la gestión. Un rechazo claro solo la aplaza unos segundos."""
    return bool(meta.get("execution_unconfirmed")) or time.monotonic() < float(meta.get("exit_retry_at") or 0)
