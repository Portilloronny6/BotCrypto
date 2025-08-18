"""Indicador RSI de Wilder con actualización incremental.

Mantiene promedios exponenciales de ganancias y pérdidas para calcular RSI.
"""

from dataclasses import dataclass
from typing import Optional


@dataclass
class RSIWilderState:
    """Estado para el cálculo de RSI (Wilder).

    Attributes:
        period: Período del RSI.
        avg_gain: Promedio exponencial de ganancias.
        avg_loss: Promedio exponencial de pérdidas.
        last_close: Último cierre observado.
        value: Último valor de RSI calculado.
    """

    period: int = 14
    avg_gain: Optional[float] = None
    avg_loss: Optional[float] = None
    last_close: Optional[float] = None
    value: Optional[float] = None

    def update(self, close: float) -> float:
        """Actualiza el RSI con un nuevo precio de cierre.

        Args:
            close: Precio de cierre actual.

        Returns:
            Valor de RSI actualizado (0–100).
        """
        if self.last_close is None:
            self.last_close = close
            return 50.0
        change = close - self.last_close
        gain = max(change, 0.0)
        loss = max(-change, 0.0)
        a = 1 / self.period
        if self.avg_gain is None:
            self.avg_gain = gain
            self.avg_loss = loss
        else:
            self.avg_gain = (self.avg_gain * (1 - a)) + (gain * a)
            self.avg_loss = (self.avg_loss * (1 - a)) + (loss * a)
        if self.avg_loss == 0:
            self.value = 100.0
        else:
            rs = self.avg_gain / self.avg_loss
            self.value = 100 - (100 / (1 + rs))
        self.last_close = close
        return self.value
