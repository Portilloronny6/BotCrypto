"""Indicador ADX (Average Directional Index) con actualización incremental.

Mantiene ATR y EMAs de +DM/-DM para calcular +DI/-DI y DX, y suaviza a ADX.
"""

from dataclasses import dataclass
from typing import Optional


@dataclass
class ADXState:
    """Estado del cálculo ADX usando medias exponenciales tipo Wilder.

    Attributes:
        period: Período de suavizado.
        atr: Valor de ATR estimado.
        plus_dm_ema: EMA de +DM.
        minus_dm_ema: EMA de -DM.
        adx: Valor actual de ADX.
        prev_high: Alto de la vela previa.
        prev_low: Bajo de la vela previa.
        prev_close: Cierre de la vela previa.
    """

    period: int = 14
    atr: float = 0.0
    plus_dm_ema: float = 0.0
    minus_dm_ema: float = 0.0
    adx: Optional[float] = None
    prev_high: Optional[float] = None
    prev_low: Optional[float] = None
    prev_close: Optional[float] = None

    def update(self, high: float, low: float, close: float) -> float:
        """Actualiza el estado con una nueva vela y devuelve el ADX.

        Args:
            high: Máximo de la vela actual.
            low: Mínimo de la vela actual.
            close: Cierre de la vela actual.

        Returns:
            Valor de ADX actualizado.
        """
        # True Range
        if self.prev_close is None:
            tr = high - low
        else:
            tr = max(high - low, abs(high - self.prev_close), abs(low - self.prev_close))
        a = 1 / self.period
        self.atr = (self.atr * (1 - a) + tr * a) if self.atr else tr

        # +DM / -DM
        up = (high - self.prev_high) if self.prev_high is not None else 0.0
        down = (self.prev_low - low) if self.prev_low is not None else 0.0
        plus_dm = up if (up > down and up > 0) else 0.0
        minus_dm = down if (down > up and down > 0) else 0.0
        self.plus_dm_ema = (self.plus_dm_ema * (1 - a) + plus_dm * a)
        self.minus_dm_ema = (self.minus_dm_ema * (1 - a) + minus_dm * a)

        plus_di = 100 * (self.plus_dm_ema / self.atr) if self.atr else 0.0
        minus_di = 100 * (self.minus_dm_ema / self.atr) if self.atr else 0.0
        denom = plus_di + minus_di
        dx = 100 * abs(plus_di - minus_di) / denom if denom else 0.0
        self.adx = (self.adx * (1 - a) + dx * a) if self.adx is not None else dx

        self.prev_high, self.prev_low, self.prev_close = high, low, close
        return self.adx
