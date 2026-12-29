"""Reproduce las ventanas de control con el gestor de posiciones del proyecto, tick por tick."""

import time

import numpy as np

from bot.positions.manager import PositionManager

from .download import read
from .evaluate import write
from .microstructure import observed
from .spec import BASE_SLIP, BE, CLAMP, DAY, EMA_PRE, FEES, Q1, Q2, REPORT, TP1, TP2, TRAIL
from .ticks import DATES, DIR, PAIRS


def compare(prices, market, symbol, side):
    """Prueba únicamente la gestión de parciales y el stop a los precios observados. Sin financiación."""
    first = float(prices[0])
    entry = first * (1 + side * BASE_SLIP)
    # Las fracciones de este control deben superar el mínimo de venta para
    # aislar la secuencia de precios del diagnóstico de tamaños de la cuenta.
    nominal = 100.0
    qty = nominal / entry
    meta = dict(
        category=market,
        interval="15m",
        entry=entry,
        qty=qty,
        qty_init=qty,
        qty_remain=qty,
        tp1_pct=TP1,
        tp2_pct=TP2,
        tp1_frac=Q1,
        tp2_frac=Q2,
        trail_pct=TRAIL,
        fee_rate=FEES[market],
        ema55_entry=first,
        ema55_pre_tp1_pct=EMA_PRE,
        entry_clamp_pre_tp1_pct=CLAMP,
        be_offset_pct=BE,
    )
    pm = PositionManager()
    pm.add(symbol, "long" if side == 1 else "short", None, None, meta)
    a = b = 0.0
    reason = 0
    count = 0
    for px in prices:
        last = float(px)
        count += 1
        for event in pm.on_price(symbol, last, execution_enabled=False):
            if event["type"] == "TP_PARTIAL":
                if event["label"] == "TP1":
                    a = event["price"]
                else:
                    b = event["price"]
            if event["type"] == "TRAIL_STOP":
                reason = 2 if a else 1
        if reason:
            break
    result = pm.close(symbol, "15m", last)
    t1, t2, why, expected, p1, p2 = observed(prices, side, market == "linear")
    if (reason, a, b, last) != (why, p1, p2, expected):
        raise AssertionError((market, symbol, side, (reason, a, b, last), (why, p1, p2, expected)))
    average = Q1 * p1 + Q2 * p2 + (1 - Q1 * t1 - Q2 * t2) * expected
    net = nominal * (side * (average / entry - 1) - FEES[market] * (1 + average / entry))
    if abs(result["pnl_net"] - net) > 5.0001e-7:
        raise ArithmeticError("El neto difiere del gestor real por encima del redondeo a seis decimales")
    return count, reason, t1, t2, abs(result["pnl_net"] - net)


def sample(market, symbol, day):
    ticks = read(DIR / market / symbol / f"{day}.npz")
    prices = np.ascontiguousarray(ticks[:, 1])
    ix = np.searchsorted(ticks[:, 0], np.arange(DAY + 1) * 60)
    valid = np.diff(ix) > 0
    rows = []
    for t in range(0, DAY - 59, 15):
        if not valid[t : t + 60].all():
            continue
        for side in [1] if market == "spot" else [1, -1]:
            count, reason, t1, t2, error = compare(prices[ix[t] : ix[t + 60]], market, symbol, side)
            rows.append(
                dict(
                    mercado=market,
                    par=symbol,
                    dia=day,
                    minuto=t,
                    lado=side,
                    ticks_evaluados=count,
                    salida=reason,
                    tp1=t1,
                    tp2=t2,
                    diferencia_neta_usdt=error,
                )
            )
    return rows


def main():
    checks = []
    start = time.monotonic()
    for m in ["spot", "linear"]:
        for s in PAIRS:
            for d in DATES:
                checks.extend(sample(m, s, d))
                print(m, s, d, len(checks), int(time.monotonic() - start), "s", flush=True)
    write(REPORT / "validacion_gestor.parquet", checks)
    print(
        "Ventanas",
        len(checks),
        "observaciones",
        sum(c["ticks_evaluados"] for c in checks),
        "desviación máxima USDT",
        max(c["diferencia_neta_usdt"] for c in checks),
        flush=True,
    )


if __name__ == "__main__":
    main()
