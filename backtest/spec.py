"""Protocolo temporal en UTC. Todos los intervalos son semiabiertos [inicio, fin)."""

from datetime import UTC, datetime
from pathlib import Path

from bot.constants import DEFAULT_SYMBOLS
from bot.utils.helpers import DEPENDENCY_PROFILES

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data/bybit"
REPORT = ROOT / "data/informe"
SYMBOLS = DEFAULT_SYMBOLS
COMMON = ("BTCUSDT", "ETHUSDT", "XRPUSDT", "SOLUSDT")
MARKETS = ("spot", "linear")
DAY = 1440
TF = {"1m": 1, "15m": 15, "1h": 60, "4h": 240, "12h": 720, "1d": DAY, "1w": 7 * DAY}
# TF delimita las series del estudio original. Otros estudios pueden usar también 6h.
INTERVAL_MINUTES = TF | {"6h": 360}
NAMES = {"1m": "Pruebas", "15m": "Light", "1h": "Intraday", "4h": "Swing", "1d": "Swing"}
PLANS = {
    f"{p.split()[0]}-{entry}": (entry, *deps)
    for p, rules in DEPENDENCY_PROFILES.items()
    for entry, deps in rules.items()
}


def minute(date: str) -> int:
    return int(datetime.fromisoformat(date).replace(tzinfo=UTC).timestamp() // 60)


def stamp(t: int | float) -> str:
    return datetime.fromtimestamp(int(t) * 60, UTC).strftime("%Y-%m-%d %H:%M")


START = minute("2022-01-01")
VALID = minute("2025-01-01")
TEST = minute("2026-01-01")
END = minute("2026-12-29")


def aligned(t: int, minutes: int) -> int:
    anchor = 4 * DAY if minutes == 7 * DAY else 0
    return (t - anchor) // minutes * minutes + anchor


# Disjuntos para selección. "Completo" mantiene también el riesgo de años anteriores.
PERIODS = {
    "desarrollo": (START, VALID),
    "validacion": (VALID, TEST),
    "prueba": (TEST, END),
    "completo": (START, END),
    "comun": (minute("2023-01-01"), END),
}
MODES = {"spot": ("BUY",), "linear": ("BUY", "SELL", "BOTH")}
SIDES = {"BUY": 1, "SELL": -1, "BOTH": 0}
GRID = {(a, b): f"r{a}_{b}" for a in (0, 15, 18, 20, 23, 25, 28) for b in (30, 34, 40, 45, 50, 100)}
GRID.update({(23, 34): "actual", (0, 100): "sin_rango", (23, 100): "sin_techo", (0, 34): "sin_piso"})
MAIN = ("actual", "sin_rango", "sin_techo", "sin_piso", "solo_entrada", "solo_confirmacion", "sin_pendiente", "sin_adx")
# Límites mínimo exclusivo y máximo inclusivo en raíz y confirmaciones, y requisito de pendiente.
RULES = {name: (lo, hi, lo, hi, True) for (lo, hi), name in GRID.items()}
RULES.update(
    {
        "solo_entrada": (23, 34, 0, 100, True),
        "solo_confirmacion": (0, 100, 23, 34, True),
        "sin_pendiente": (23, 34, 23, 34, False),
        "sin_adx": (0, 100, 0, 100, False),
    }
)
# Parámetros congelados de la estrategia desplegada. Fracciones sobre el tamaño original.
INITIAL = 1000.0
SIZE = 0.01
TP1, TP2 = 0.003, 0.005
Q1, Q2 = 0.60, 0.20
TRAIL, BE, EMA_PRE, CLAMP = 0.003, 0.002, 0.01, 0.0005
FEES = {"spot": 0.001, "linear": 0.0006}
BASE_SLIP = 0.0002
WARM = 55
CACHE = ROOT / "data/motor"
