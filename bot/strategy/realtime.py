import logging
from collections import deque
from typing import Optional

from bot.indicators.adx import ADXState
from bot.indicators.atr import ATRState
from bot.indicators.ema import EMAState
from bot.indicators.lazybear import LazyBearState


class StrategyRT:
    """EMA(10/55) + ADX(14) + LazyBear (en cierre de vela)."""

    def __init__(self, symbol: str, interval: str, refractory_seconds: int = 300):
        self.symbol = symbol
        self.interval = interval
        self.ema_fast = EMAState(period=10)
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
        # Última condición de mercado calculada en cierre de vela
        self.last_condition: Optional[dict] = None

    def on_candle_close(self, ohlc: dict) -> Optional[dict]:
        o, h, l, c, t = ohlc["open"], ohlc["high"], ohlc["low"], ohlc["close"], ohlc["closed_at"]
        # indicadores incrementales
        ema_10 = self.ema_fast.update(c)
        ema_55 = self.ema_slow.update(c)
        atr_v = self.atr.update(h, l, self.prev_close)
        adx_v = self.adx.update(h, l, c)
        self.adx_hist.append(adx_v)
        lb_v = self.lb.update(h, l, c)  # aprox
        self.prev_close = c
        if len(self.adx_hist) < 3:
            self._lb_prev = lb_v
            # reiniciar flags de cierre
            self.close_long = False
            self.close_short = False
            self.last_condition = None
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

        # Calcular y guardar la condición de mercado para esta vela
        self.last_condition = self._build_market_condition(
            price=c,
            ema_10=ema_10,
            ema_55=ema_55,
            adx=float(adx_v),
            lb=lb_v,
            adx_pos_slope=adx_pos_slope,
            adx_neg_slope=adx_neg_slope,
            lb_flags={
                "green": green,
                "darkgreen": darkgreen,
                "red": red,
                "darkred": darkred,
            },
            closed_at=t,
        )

        # Calcular condiciones de cierre según requerimiento (precio vs EMAs)
        self.close_long = (c < ema_10) and (c <= ema_55)
        self.close_short = (c > ema_10) and (c >= ema_55)

        # Filtro adicional: precio por encima de ambas EMAs
        price_above_emas = (c > ema_10) and (c > ema_55)
        price_below_emas = (c < ema_10) and (c < ema_55)

        # Condición BUY (precio > EMAs, EMA10 > EMA55, LazyBear segun regla)
        cond_long = (
                price_above_emas and (ema_10 > ema_55) and (
                (darkred and adx_neg_slope) or
                (green and (adx_pos_slope or adx_neg_slope))
            )
        )

        # Condición SELL (precio < EMAs, EMA10 < EMA55, LazyBear segun regla)
        cond_short = (
                price_below_emas and (ema_10 < ema_55) and (
                (darkgreen and adx_neg_slope) or
                (red and (adx_pos_slope or adx_neg_slope))
            )
        )

        if not (cond_long or cond_short):
            return None

        signal_type = "BUY" if cond_long else "SELL"
        return {
            "symbol": self.symbol,
            "interval": self.interval,
            "type": signal_type,
            "price": round(c, 2),
            "ema_fast": round(ema_10, 2),
            "ema_slow": round(ema_55, 2),
            "atr": round(atr_v, 2) if atr_v is not None else None,
            "adx": round(float(adx_v), 2),
            "lazybear": round(lb_v, 4),
            "closed_at": t,
        }

    def _build_market_condition(self, price: float, ema_10: float, ema_55: float, adx: float, lb: float,
                                adx_pos_slope: bool, adx_neg_slope: bool, lb_flags: dict, closed_at: int) -> dict:
        """Construye un dict con la condición de mercado según la matriz provista.

        Retorna un diccionario con claves:
        - symbol, interval, price, ema_fast, ema_slow, adx, lazybear, closed_at
        - section: "ARRIBA" | "DEBAJO" | "ENTRE"
        - lb_color: "Verde claro" | "Verde oscuro" | "Rojo claro" | "Rojo oscuro" | "Neutro"
        - adx_trend: "+" | "-" | "≈"
        - description: texto de la condición
        """
        # Sección según posición del precio vs EMAs
        if price > ema_10 and price > ema_55:
            section = "ARRIBA"
        elif price < ema_10 and price < ema_55:
            section = "DEBAJO"
        else:
            section = "ENTRE"

        # Color LazyBear
        lb_color = "Neutro"
        if lb_flags.get("green"):
            lb_color = "Verde claro"
        elif lb_flags.get("darkgreen"):
            lb_color = "Verde oscuro"
        elif lb_flags.get("red"):
            lb_color = "Rojo claro"
        elif lb_flags.get("darkred"):
            lb_color = "Rojo oscuro"

        # Tendencia ADX
        adx_trend = "+" if adx_pos_slope else ("-" if adx_neg_slope else "≈")
        adx_key = "+" if adx_pos_slope else "-"  # para mapeo (≈ trata como -)

        # Mapeos de descripción
        desc = ""
        if section == "ARRIBA":
            if lb_color == "Verde claro" and adx_key == "+":
                desc = "Subida fuerte"
            elif lb_color == "Verde claro" and adx_key == "-":
                desc = "Subida débil → posible retroceso a EMA55"
            elif lb_color == "Verde oscuro" and adx_key == "+":
                desc = "Subida dudosa"
            elif lb_color == "Verde oscuro" and adx_key == "-":
                desc = "Subida débil, posible rango → retroceso técnico"
            elif lb_color == "Rojo claro" and adx_key == "+":
                desc = "Pullback fuerte → rebote alcista tras retroceso"
            elif lb_color == "Rojo claro" and adx_key == "-":
                desc = "Retroceso débil → continuar alcista tras retroceso"
            elif lb_color == "Rojo oscuro" and adx_key == "+":
                desc = "Pullback con presión → puede volverse cambio de tendencia"
            elif lb_color == "Rojo oscuro" and adx_key == "-":
                desc = "Esperando test a EMA55 → rebote probable en EMA55"
        elif section == "DEBAJO":
            if lb_color == "Rojo claro" and adx_key == "+":
                desc = "Caída fuerte"
            elif lb_color == "Rojo claro" and adx_key == "-":
                desc = "Caída débil → rebote técnico pronto"
            elif lb_color == "Rojo oscuro" and adx_key == "+":
                desc = "Caída moderada con presión"
            elif lb_color == "Rojo oscuro" and adx_key == "-":
                desc = "Caída sin fuerza → rebote probable"
            elif lb_color == "Verde claro" and adx_key == "+":
                desc = "Rebote fuerte en tendencia bajista → puede seguir el rebote o agotarse"
            elif lb_color == "Verde claro" and adx_key == "-":
                desc = "Rebote sin fuerza → puede morir pronto el rebote"
            elif lb_color == "Verde oscuro" and adx_key == "+":
                desc = "Rebote moderado → señal temprana de cambio de tendencia"
            elif lb_color == "Verde oscuro" and adx_key == "-":
                desc = "Rebote débil"
        else:  # ENTRE EMAs
            # Agrupar verde/rojo sin matiz
            is_greenish = lb_flags.get("green") or lb_flags.get("darkgreen")
            is_reddish = lb_flags.get("red") or lb_flags.get("darkred")
            if is_greenish and adx_key == "+":
                desc = "Acumulación alcista → posible breakout"
            elif is_reddish and adx_key == "+":
                desc = "Distribución bajista → posible breakdown"
            elif is_greenish and adx_key == "-":
                desc = "Rango con sesgo alcista → rebotes frecuentes"
            elif is_reddish and adx_key == "-":
                desc = "Rango con sesgo bajista → rebotes frecuentes"
            else:
                desc = "Rango"

        return {
            "symbol": self.symbol,
            "interval": self.interval,
            "price": round(price, 4),
            "ema_fast": round(ema_10, 4),
            "ema_slow": round(ema_55, 4),
            "adx": round(float(adx), 2),
            "lazybear": round(lb, 4),
            "closed_at": int(closed_at),
            "section": section,
            "lb_color": lb_color,
            "adx_trend": adx_trend,
            "description": desc,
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
