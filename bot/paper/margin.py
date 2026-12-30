"""Cálculo de márgenes para perpetuos lineales USDT de Bybit. Sin acceso a una cuenta."""

import math
from dataclasses import dataclass
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal


def multiple(value: float | Decimal, step: float, *, up: bool = False) -> float:
    """Redondea a múltiplos de tick o lote, incluidos los que no son potencias de diez."""
    unit = Decimal(str(step))
    steps = (Decimal(str(value)) / unit).to_integral_value(rounding=ROUND_CEILING if up else ROUND_FLOOR)
    return float(steps * unit)


def funding_amount(side: str, qty: float, mark: float, rate: float) -> float:
    """Variación de efectivo. Con tasa positiva el largo paga y el corto cobra."""
    value = Decimal(str(qty)) * Decimal(str(mark)) * Decimal(str(rate))
    return float(round(-value if side == "long" else value, 8))


@dataclass(frozen=True)
class Tier:
    limit: float
    rate: float
    deduction: float
    max_leverage: float


@dataclass(frozen=True)
class Contract:
    tick: float
    step: float
    minimum: float
    maximum: float
    min_notional: float
    max_leverage: float
    tiers: tuple[Tier, ...]

    def tier(self, notional: float) -> Tier:
        # Si una posición existente rebasa el límite más alto conserva su último nivel de riesgo.
        return next((t for t in self.tiers if notional <= t.limit), self.tiers[-1])

    def entry(self, requested: float, entry: float, mark: float, leverage: int) -> tuple[float, str]:
        if not math.isfinite(requested) or requested <= 0:
            return 0.0, "Revisa el tamaño y el saldo disponible."
        qty = multiple(requested, self.step)
        if qty < self.minimum or qty * entry < self.min_notional:
            return 0.0, f"El mínimo es {self.minimum:g} unidades y {self.min_notional:g} USDT de nocional."
        if qty > self.maximum:
            return 0.0, f"La cantidad de {qty:g} supera el límite por orden de mercado de {self.maximum:g} unidades."
        value = qty * mark
        if value > self.tiers[-1].limit:
            return 0.0, f"El nocional supera el último tramo de riesgo de {self.tiers[-1].limit:g} USDT."
        allowed = min(self.max_leverage, self.tier(value).max_leverage)
        if leverage > allowed:
            return 0.0, f"El apalancamiento máximo para este tamaño es {allowed:g}×."
        return qty, ""


@dataclass(frozen=True)
class Margin:
    """El bot imputa la comisión de apertura al realizar cada tramo. Aquí se reserva la pendiente."""

    side: str
    qty: float
    entry: float
    mark: float
    leverage: int
    fee: float
    extra: float
    contract: Contract

    @property
    def sign(self) -> int:
        return 1 if self.side == "long" else -1

    @property
    def tier(self) -> Tier:
        return self.contract.tier(self.qty * self.mark)

    @property
    def pnl(self) -> float:
        return self.sign * (self.mark - self.entry) * self.qty

    @property
    def opening_fee(self) -> float:
        return self.entry * self.qty * self.fee

    @property
    def closing_fee(self) -> float:
        return self.opening_fee * (1 - self.sign / self.leverage)

    @property
    def maintenance(self) -> float:
        tier = self.tier
        return max(0.0, self.qty * self.mark * tier.rate - tier.deduction) + self.closing_fee

    def initial(self, cross: bool) -> float:
        price = self.mark if cross else self.entry
        return max(0.0, price * self.qty / self.leverage + self.closing_fee + (0.0 if cross else self.extra))

    def isolated_price(self, tier: Tier | None = None) -> float:
        """Precio de liquidación UTA. Un cargo contra el margen implica extra negativo."""
        s = self.sign
        t = tier or self.tier
        base = self.entry * self.qty * (1 - s / self.leverage)
        adjusted = self.extra / (1 - s * self.fee) + t.deduction
        return max(0.0, (base - s * adjusted) / (self.qty * (1 - s * t.rate)))

    @property
    def breached(self) -> bool:
        return (self.mark - self.isolated_price()) * self.sign <= 0

    def projected_price(self) -> float:
        # La marca puede cambiar de tramo antes de llegar al precio calculado.
        for t in self.contract.tiers:
            price = self.isolated_price(t)
            if price * self.qty <= t.limit:
                return price
        return self.isolated_price(self.contract.tiers[-1])

    def bankruptcy(self, available: float | None = None) -> float:
        """En cruzado, el importe disponible se obtiene de la cartera completa en ese instante."""
        # Redondear solo al final. Por ejemplo, 0.1 × 0.9 en coma flotante supera 0.09
        # y un redondeo hacia arriba puede añadir un tick completo.
        s = self.sign
        entry = Decimal(str(self.entry))
        qty = Decimal(str(self.qty))
        fee_factor = 1 - s * Decimal(str(self.fee))
        if available is None:
            base = entry - s * entry / self.leverage
            value = base - s * Decimal(str(self.extra)) / (qty * fee_factor)
        else:
            value = (entry * qty - s * Decimal(str(available))) / (qty * fee_factor)
        return multiple(max(Decimal(0), value), self.contract.tick, up=s > 0)

    def lower_tier_qty(self) -> float:
        """Tamaño que se intentaría mantener tras una reducción IOC del tramo de riesgo."""
        index = self.contract.tiers.index(self.tier)
        if not index:
            return 0.0
        remaining = multiple(self.contract.tiers[index - 1].limit / self.mark, self.contract.step)
        return remaining if self.contract.minimum <= remaining < self.qty else 0.0


@dataclass(frozen=True)
class Account:
    equity: float
    maintenance: float
    available: float

    @classmethod
    def evaluate(cls, cash: float, margins: list[Margin], cross: bool) -> "Account":
        equity = cash - math.fsum(m.opening_fee for m in margins)
        if cross:
            equity += math.fsum(m.pnl for m in margins)
        maintenance = math.fsum(m.maintenance for m in margins)
        return cls(equity, maintenance, max(0.0, equity - math.fsum(m.initial(cross) for m in margins)))

    @property
    def breached(self) -> bool:
        return self.equity <= self.maintenance

    @property
    def takeover(self) -> bool:
        return self.maintenance >= 1.6 * self.equity

    def cross_bankruptcy(self, margin: Margin) -> float:
        """Estima el margen disponible preservando el mantenimiento de los demás contratos."""
        if self.takeover:
            # Distribución de la garantía restante en un cierre simultáneo de toda la cartera.
            allocated = self.equity * margin.maintenance / self.maintenance if self.maintenance else 0.0
        else:
            others = max(0.0, self.maintenance - margin.maintenance)
            cushion = margin.contract.tick * margin.qty if others else 0.0
            allocated = max(0.0, self.equity - others - cushion)
        return margin.bankruptcy(allocated - margin.pnl)
