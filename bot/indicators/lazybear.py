"""Indicador tipo Squeeze Momentum (LazyBear) simplificado.

Calcula una señal basada en bandas (BB/KC aproximadas) y una regresión lineal
sobre una ventana. Útil para detectar cambios de momento en cierre de vela.
"""

import numpy as np
from collections import deque


class LazyBearState:
    """Estado interno para el cálculo de la señal LazyBear aproximada.

    Mantiene colas de precios high/low/close y de cierres de largo plazo para
    estimar bandas y pendiente local.

    Args (init):
        length: Ventana para la media y desviación (BB).
        mult: Multiplicador de desviación estándar para BB.
        length_KC: Ventana para el cálculo de rango (KC).
        mult_KC: Multiplicador del rango para KC.
    """

    def __init__(self, length=20, mult=2.0, length_KC=20, mult_KC=1.5):
        """Inicializa buffers y parámetros para el cálculo iterativo."""
        self.length = length
        self.mult = mult
        self.length_KC = length_KC
        self.mult_KC = mult_KC
        self.h = deque(maxlen=length_KC)
        self.l = deque(maxlen=length_KC)
        self.c = deque(maxlen=length_KC)
        self.clong = deque(maxlen=length)
        self.sqz = deque(maxlen=length_KC)

    def update(self, high: float, low: float, close: float) -> float:
        """Incorpora nuevos precios y devuelve la señal suavizada del indicador."""
        # actualiza buffers
        self.h.append(high)
        self.l.append(low)
        self.c.append(close)
        self.clong.append(close)
        if len(self.c) < self.length_KC or len(self.clong) < self.length:
            return 0.0
        # BB
        c_arr = np.array(self.clong, dtype=float)
        m_avg = float(c_arr.mean())
        m_std = float(c_arr.std(ddof=0)) * self.mult
        # TR (para KC) aproximado con rango medio de la ventana KC
        h_arr = np.array(self.h, dtype=float)
        l_arr = np.array(self.l, dtype=float)
        tr_range = (h_arr - l_arr).mean()
        # KC no usa prev_close aquí por simplicidad (suficiente para señales de dirección)
        upper_KC = m_avg + tr_range * self.mult_KC
        lower_KC = m_avg - tr_range * self.mult_KC
        # media de (highest+lowest)/2 sobre ventana KC
        m1 = (h_arr.max() + l_arr.min()) / 2.0
        sqz = close - (m1 + m_avg) / 2.0
        self.sqz.append(sqz)
        z = np.array(self.sqz, dtype=float)
        n = len(z)
        # Si aún no hay suficientes puntos para una recta (mínimo 2), devuelve el último valor (o 0)
        if n < 2:
            return float(z[-1]) if n else 0.0
        # Ajustar regresión con la longitud real disponible
        y = np.arange(n)
        slope, intercept = np.polyfit(y, z, 1)
        sqz_lr = slope * (n - 1) + intercept
        # devolvemos la regresión de la serie SQZ (coincide con tu versión original basada en rolling.apply)
        return float(sqz_lr)
