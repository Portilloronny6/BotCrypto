import logging
from collections import deque
from typing import Optional

from bot.indicators.adx import ADXState
from bot.indicators.atr import ATRState
from bot.indicators.ema import EMAState
from bot.indicators.lazybear import LazyBearState


class StrategyRT:
    """EMA(21/55) + ADX(14) + LazyBear (en cierre de vela)."""

    def __init__(self, symbol: str, interval: str, refractory_seconds: int = 300):
        self.symbol = symbol
        self.interval = interval
        self.ema_fast = EMAState(period=21)
        self.ema_slow = EMAState(period=55)
        self.atr = ATRState(period=14)
        self.adx = ADXState(period=14)
        self.lb = LazyBearState()
        self.last_signal_ts: Optional[int] = None
        self.adx_hist = deque(maxlen=3)
        self.prev_close: Optional[float] = None
        self._lb_prev: Optional[float] = None  # para colores lazybear
        self.refractory_seconds = refractory_seconds
        # Exponer condiciones de cierre por vela (para BUY/SELL)
        self.close_long: bool = False
        self.close_short: bool = False

    def on_candle_close(self, ohlc: dict) -> Optional[dict]:
        o, h, l, c, t = ohlc["open"], ohlc["high"], ohlc["low"], ohlc["close"], ohlc["closed_at"]
        # indicadores incrementales
        emaf = self.ema_fast.update(c)
        emas = self.ema_slow.update(c)
        atr_v = self.atr.update(h, l, self.prev_close)
        adx_v = self.adx.update(h, l, c)
        self.adx_hist.append(adx_v)
        lb_v = self.lb.update(h, l, c)  # aprox
        self.prev_close = c
        # print(f"LB: {lb_v}, {self.adx_hist}, {adx_v}, {self._lb_prev}")
        if len(self.adx_hist) < 3:
            self._lb_prev = lb_v
            # reiniciar flags de cierre
            self.close_long = False
            self.close_short = False
            return None

        adx_pos_slope = self.adx_hist[-1] > self.adx_hist[-2] > self.adx_hist[-3]
        adx_neg_slope = self.adx_hist[-1] < self.adx_hist[-2] < self.adx_hist[-3]

        # Colores LazyBear como en tu implementación original
        darkgreen = green = red = darkred = False
        if self._lb_prev is not None:
            if lb_v > 0 and (self._lb_prev > lb_v):
                darkgreen = True
            elif lb_v > 0:
                green = True
            if lb_v < 0 and (self._lb_prev > lb_v):
                red = True
            elif lb_v < 0:
                darkred = True
        self._lb_prev = lb_v

        # Calcular condiciones de cierre según requerimiento
        any_slope = adx_pos_slope or adx_neg_slope
        self.close_long = any_slope and (darkgreen or red)
        self.close_short = any_slope and (darkred or green)

        # Filtro adicional: precio por encima de ambas EMAs
        price_above_emas = (c > emaf) and (c > emas)
        price_below_emas = (c < emaf) and (c < emas)

        # Condición BUY
        cond_long = (
                (darkred and adx_neg_slope) or
                (green and (adx_pos_slope or adx_neg_slope))
        )

        # Condición SELL (short)
        cond_short = (
                (darkgreen and adx_neg_slope) or
                (red and (adx_pos_slope or adx_neg_slope))
        )

        if not (cond_long or cond_short):
            return None

        signal_type = "BUY" if cond_long else "SELL"
        return {
            "symbol": self.symbol,
            "interval": self.interval,
            "type": signal_type,
            "price": round(c, 2),
            "ema_fast": round(emaf, 2),
            "ema_slow": round(emas, 2),
            "atr": round(atr_v, 2) if atr_v is not None else None,
            "adx": round(float(adx_v), 2),
            "lazybear": round(lb_v, 4),
            "closed_at": t,
        }

    def update_only(self, ohlc: dict) -> None:
        """Actualiza todos los indicadores sin evaluar condiciones de señal."""
        o = float(ohlc["open"])
        h = float(ohlc["high"])
        l = float(ohlc["low"])
        c = float(ohlc["close"])
        # EMA/ATR/ADX/LazyBear incrementales
        self.ema_fast.update(c)
        self.ema_slow.update(c)
        self.atr.update(h, l, self.prev_close)
        adx_v = self.adx.update(h, l, c)
        self.adx_hist.append(adx_v)
        lb_v = self.lb.update(h, l, c)
        self._lb_prev = lb_v
        self.prev_close = c
