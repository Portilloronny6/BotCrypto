"""Indicador ATR (Average True Range) con método de Wilder.

Proporciona funciones auxiliares y estado incremental para calcular ATR.
"""

from dataclasses import dataclass
from typing import Optional


def true_range(high: float, low: float, prev_close: Optional[float]) -> float:
    """Calcula el True Range para una vela.

    Args:
        high: Máximo de la vela actual.
        low: Mínimo de la vela actual.
        prev_close: Cierre de la vela previa (None si no existe).

    Returns:
        Valor de True Range.
    """
    if prev_close is None:
        return high - low
    return max(high - low, abs(high - prev_close), abs(low - prev_close))


@dataclass
class ATRState:
    """Estado del cálculo de ATR con suavizado de Wilder.

    Attributes:
        period: Período de cálculo.
        value: ATR acumulado/suavizado actual.
    """

    period: int = 14
    value: Optional[float] = None

    def update(self, high: float, low: float, prev_close: Optional[float]) -> float:
        """Actualiza el estado con una nueva vela y devuelve el ATR.

        Args:
            high: Máximo de la vela actual.
            low: Mínimo de la vela actual.
            prev_close: Cierre de la vela previa (None si no existe).

        Returns:
            Valor de ATR actualizado.
        """
        tr = true_range(high, low, prev_close)
        if self.value is None:
            self.value = tr
        else:
            a = 1 / self.period  # Wilder
            self.value = (self.value * (1 - a)) + (tr * a)
        return self.value
