"""Normalización de ejecuciones V5 recibidas por WebSocket o historial."""

import math
from decimal import Decimal
from typing import Any

# Tipos de ejecución que cambian el inventario. Los demás son financiación o ajustes contables.
TRADES = frozenset({"Trade", "AdlTrade", "BustTrade"})


def quote_fees(symbol: str, price: float, fees: dict) -> tuple[float | None, float]:
    """Convierte comisiones del par a moneda cotizada y conserva las cobradas en base."""
    if not fees or not isinstance(fees, dict):
        return None, 0.0
    total, base = 0.0, 0.0
    for coin, amount in fees.items():
        try:
            value = float(amount)
        except (ValueError, TypeError):
            return None, 0.0
        if not math.isfinite(value):
            return None, 0.0
        coin = str(coin).upper()
        if not coin or symbol.endswith(coin):
            total += value
        elif symbol.startswith(coin):
            base += value
            total += value * price
        else:
            # Una comisión en una tercera moneda requiere otra cotización.
            return None, 0.0
    return total, base


def record_fill(cache: dict[str, dict[str, Any]], row: dict) -> dict | None:
    """Acumula una sola vez cada execId. Ignora funding y mensajes incompletos."""
    oid = str(row.get("orderId") or "")
    eid = str(row.get("execId") or "")
    symbol = str(row.get("symbol") or "").upper()
    if not oid or not eid or not symbol or row.get("execType", "Trade") not in TRADES:
        return None
    try:
        qty = float(row["execQty"])
        price = float(row["execPrice"])
    except (KeyError, TypeError, ValueError):
        return None
    if not all(math.isfinite(v) and v > 0 for v in (qty, price)):
        return None
    if oid not in cache:
        if len(cache) >= 2000:
            cache.pop(next(iter(cache)))
        cache[oid] = {
            "symbol": symbol,
            "category": row.get("category"),
            "exec_ids": set(),
            "sum_fee": 0.0,
            "base_fee": 0.0,
            "sum_qty": 0.0,
            "sum_quote": 0.0,
            "maker": 0,
            "taker": 0,
        }
    rec = cache[oid]
    if eid in rec["exec_ids"] or rec["symbol"] != symbol or rec["category"] != row.get("category"):
        return None
    rec["exec_ids"].add(eid)
    rec["sum_qty"] = float(Decimal(str(rec["sum_qty"])) + Decimal(str(qty)))
    rec["sum_quote"] += price * qty
    fee, base = quote_fees(symbol, price, {row.get("feeCurrency") or "": row.get("execFee")})
    if fee is None or rec["sum_fee"] is None:
        rec["sum_fee"] = None
    else:
        rec["sum_fee"] += fee
    rec["base_fee"] += base
    flag = str(row.get("isMaker", "")).lower()
    if flag in {"1", "true"}:
        rec["maker"] += 1
    elif flag in {"0", "false"}:
        rec["taker"] += 1
    return rec


def _cause(row: dict) -> str:
    """Quién cerró, según los campos que Bybit añade a las órdenes que no envía el usuario."""
    kind, created = row.get("execType"), str(row.get("createType") or "")
    if kind == "BustTrade" or created.startswith(("CreateByLiq", "CreateByTakeOver")):
        return "BYBIT_LIQUIDATION"
    if kind == "AdlTrade" or created.startswith("CreateByAdl"):
        return "BYBIT_ADL"
    if row.get("stopOrderType") == "StopLoss" or created == "CreateByStopLoss":
        return "BYBIT_STOP"
    return "EXTERNAL_FILL"


def reduction(row: dict, market: str) -> dict | None:
    """Parte de una ejecución que cerró posición. Una orden que además invierte el lado solo cuenta hasta cero."""
    if not row.get("orderId") or not row.get("execId") or row.get("execType", "Trade") not in TRADES:
        return None
    try:
        qty, price = float(row["execQty"]), float(row["execPrice"])
        closed = float(row["closedSize"]) if market == "linear" and row.get("closedSize") else qty
        at = int(row.get("execTime") or 0)
    except (KeyError, TypeError, ValueError):
        return None
    if not all(math.isfinite(v) and v > 0 for v in (qty, price)) or not math.isfinite(closed) or closed < 0:
        return None
    part = min(qty, closed)
    fee, _ = quote_fees(str(row.get("symbol")), price, {row.get("feeCurrency") or "": row.get("execFee")})
    return {
        "id": str(row["execId"]),
        "order_id": str(row["orderId"]),
        "qty": part,
        "price": price,
        "fee": None if fee is None else fee * part / qty,
        "at": at,
        "reason": _cause(row),
    }


def liquidity(record: dict) -> str | None:
    if record.get("maker"):
        return "mixed" if record.get("taker") else "maker"
    return "taker" if record.get("taker") else None
