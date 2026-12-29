"""Tamaño de las entradas spot en USDT y comprobación de las ventas parciales."""

from decimal import ROUND_CEILING, ROUND_DOWN, Decimal, InvalidOperation

# Es el mínimo del bot para una compra, independiente del mínimo de venta de Bybit.
MIN_SPOT_ENTRY_USDT = 10
DEFAULT_MIN_SALE_USDT = 5


def is_spot_usdt(market: str, symbol: str) -> bool:
    return market == "spot" and symbol.upper().endswith("USDT")


def entry_usdt(target: float | Decimal, lot: dict | None = None) -> Decimal:
    """Redondea el presupuesto en moneda cotizada y nunca convierte un tamaño cero en una orden."""
    lot = lot or {}
    try:
        amount = Decimal(str(target))
        step = Decimal(str(lot.get("quotePrecision") or "0.00000001"))
        minimum = Decimal(str(lot.get("minOrderAmt") or lot.get("minNotionalValue") or 0))
        maximum = Decimal(str(lot.get("maxOrderAmt") or 0))
        if not all(x.is_finite() for x in (amount, step, minimum, maximum)) or step <= 0 or amount <= 0:
            raise ValueError("Importe spot o precisión inválidos")
        floor = (Decimal(MIN_SPOT_ENTRY_USDT) / step).to_integral_value(rounding=ROUND_CEILING)
        amount = max(floor, (amount / step).to_integral_value(rounding=ROUND_DOWN)) * step
        if amount < minimum or (maximum and amount > maximum):
            raise ValueError("El importe spot no cumple los límites del instrumento")
        return amount
    except InvalidOperation as exc:
        raise ValueError("Importe spot inválido") from exc


def partial_sale(
    lot: dict, initial: float, remaining: float, fraction: float, price: float, entry: float
) -> tuple[float, float] | None:
    """Separa una venta válida solo si el remanente también es vendible.

    Se comprueba el remanente al menor entre la entrada y el precio actual.
    No se agranda ninguna venta para alcanzar un mínimo.
    """
    try:
        base, left, ratio, current, cost = (Decimal(str(x)) for x in (initial, remaining, fraction, price, entry))
        minimum = Decimal(str(lot.get("minOrderAmt") or lot.get("minNotionalValue") or DEFAULT_MIN_SALE_USDT))
        min_qty = Decimal(str(lot.get("minOrderQty") or 0))
        step = Decimal(str(lot.get("basePrecision") or lot.get("qtyStep") or lot.get("stepSize") or 0))
        if not all(x.is_finite() for x in (base, left, ratio, current, cost, minimum, min_qty, step)):
            return None
        if min(base, left, ratio, current, cost, minimum) <= 0 or min(step, min_qty) < 0:
            return None

        def rounded(qty: Decimal) -> Decimal:
            return (qty / step).to_integral_value(rounding=ROUND_DOWN) * step if step else qty

        sell = rounded(min(left, base * ratio))
        if sell <= 0 or sell < min_qty or sell * current < minimum:
            return None
        rest = left - sell
        if rest > 0 and (rounded(rest) < min_qty or rounded(rest) * min(current, cost) < minimum):
            return None
        return float(sell), float(rest)
    except InvalidOperation:
        return None
