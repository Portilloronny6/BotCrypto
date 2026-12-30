"""Datos públicos del estudio Intraday de BTC. La caché general se utiliza en modo de lectura."""

import json
from datetime import UTC, date, datetime

import numpy as np

from bot.utils.helpers import PROFILE_INTRADAY

from . import download as dl
from .series import gaps, inspect, reconcile
from .spec import DATA, INTERVAL_MINUTES, ROOT, WARM, aligned, minute, stamp

SYMBOL = "BTCUSDT"
MARKET = "spot"
CACHE = ROOT / "data/btc-intraday"
PLANS = {
    "1h": ("1h", *PROFILE_INTRADAY["1h"]),
    "4h": ("4h", "12h", "1d"),
    "6h": ("6h", "12h", "1d"),
}
SINGLE_PLANS = {
    "1h": ("1h", "4h"),
    "4h": ("4h", "1d"),
    "6h": ("6h", "1d"),
    "1d": ("1d", "1w"),
}
FRAMES = tuple(dict.fromkeys(tf for plan in PLANS.values() for tf in plan))
# Primer día del directorio público de operaciones spot BTCUSDT de Bybit.
TRADES_START = minute("2022-11-10")


def window(cutoff: date) -> tuple[int, int]:
    """Cinco años de días UTC completos. El 29 de febrero se ancla al 28 si falta ese día."""
    if cutoff > datetime.now(UTC).date():
        raise ValueError("El corte debe excluir el día en curso")
    try:
        start = cutoff.replace(year=cutoff.year - 5)
    except ValueError:
        start = cutoff.replace(year=cutoff.year - 5, day=28)
    return minute(start.isoformat()), minute(cutoff.isoformat())


async def supplement(client, tf, first, last, start):
    step = INTERVAL_MINUTES[tf]
    for lo in range(first, last, step * dl.BLOCK):
        hi = min(last, lo + step * dl.BLOCK)
        path = CACHE / tf / f"{lo}-{hi}.npz"
        if path.exists():
            a = dl.read(path)
            dl.validate(a, lo, hi, step)
        else:
            a = await dl.fetch_klines(client, MARKET, SYMBOL, tf, lo, hi)
            dl.validate(a, lo, hi, step)
            # La bolsa puede carecer de parte del calentamiento antes del alta del par.
            if hi <= start or len(a) == (hi - lo) // step:
                dl.write(path, a)
        if len(a):
            yield a


async def candles(client, tf, start, end):
    """Descarga únicamente los intervalos pendientes y exige cobertura total del período."""
    step = INTERVAL_MINUTES[tf]
    boundary = aligned(start, step)
    end = aligned(end, step)
    first = boundary if tf == "1m" else boundary - 200 * step
    try:
        native = dl.load(MARKET, SYMBOL, tf)
    except FileNotFoundError:
        native = np.empty((0, 6))
    a = native[(native[:, 0] >= first) & (native[:, 0] < end)]
    dl.validate(a, first, end, step)
    if len(a):
        missing = [(first, int(a[0, 0])), *gaps(a, step), (int(a[-1, 0]) + step, end)]
    else:
        missing = [(first, end)]
    parts = [a]
    for lo, hi in missing:
        parts.extend([block async for block in supplement(client, tf, lo, hi, start)])
    if len(parts) > 1:
        a = np.concatenate(parts)
        a = a[np.argsort(a[:, 0])]
    dl.validate(a, first, end, step)
    # El spot semanal nació en julio de 2021. Se aplica WARM al seleccionar cada señal,
    # sin inventar semanas anteriores ni reducir la ventana de los demás planes.
    required = boundary if tf in ("1m", "1w") else boundary - WARM * step
    if not len(a) or a[0, 0] > required or a[-1, 0] + step != end or gaps(a, step) or (a[:, 5] < 0).any():
        raise ValueError(f"{tf} incompleta entre {stamp(required)} y {stamp(end)} o con volumen negativo")
    return a


async def lot_filter(client):
    previous = DATA / "instruments-spot.json"
    local = CACHE / "instrument.json"
    if local.exists():
        instrument = json.loads(local.read_text())
    elif previous.exists():
        instrument = json.loads(previous.read_text())[SYMBOL]
    else:
        items = await client.get("instruments-info", category=MARKET, symbol=SYMBOL)
        instrument = next(x for x in items["list"] if x["symbol"] == SYMBOL)
    if instrument["symbol"] != SYMBOL or instrument["quoteCoin"] != "USDT":
        raise ValueError("El instrumento no coincide con BTCUSDT")
    if not local.exists():
        local.write_text(json.dumps(instrument, indent=2))
    return instrument["lotSizeFilter"]


async def history(start, end, *, weekly=False):
    CACHE.mkdir(parents=True, exist_ok=True)
    async with dl.Public(rate=4, workers=1, end=end) as client:
        lot = await lot_filter(client)
        raw = await candles(client, "1m", start, end)
        audit = {"1m": inspect(raw, "1m") | {"sin_volumen": int(np.count_nonzero(raw[:, 5] == 0))}}
        frames = {}
        for tf in FRAMES + (("1w",) if weekly else ()):
            bars = await candles(client, tf, start, end)
            step = INTERVAL_MINUTES[tf]
            _, check = reconcile(bars, raw, step)
            complete = (aligned(end, step) - aligned(start + step - 1, step)) // step
            if check["compared"] != complete or check["repaired"]:
                raise ValueError(f"Las velas {tf} no concuerdan con los minutos de BTCUSDT. {check}")
            audit[tf] = inspect(bars, tf) | check | {"previas": int(np.sum(bars[:, 0] + step <= start))}
            if tf == "1w":
                audit[tf]["primer_cierre_con_55"] = stamp(bars[WARM - 1, 0] + step)
            frames[tf] = bars
            print(tf, check["compared"], "velas contrastadas con los minutos", flush=True)
    return raw, frames, lot, audit
