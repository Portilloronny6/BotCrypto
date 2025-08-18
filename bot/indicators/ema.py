"""Indicador EMA (Exponential Moving Average) incremental.

Mantiene el último valor de EMA y lo actualiza con cada nuevo precio.
"""

from dataclasses import dataclass
from typing import Optional


@dataclass
class EMAState:
    """Estado para el cálculo de una EMA estándar.

    Attributes:
        value: Valor actual de la EMA.
        period: Período de la EMA.
    """

    value: Optional[float] = None
    period: int = 21

    def update(self, price: float) -> float:
        """Actualiza y devuelve el valor de la EMA con un nuevo precio.

        Args:
            price: Precio de cierre (o valor) a incorporar en la EMA.

        Returns:
            Valor de EMA actualizado.
        """
        if self.value is None:
            self.value = price
        else:
            k = 2 / (self.period + 1)
            self.value = price * k + self.value * (1 - k)
        return self.value
