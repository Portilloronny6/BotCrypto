"""Estrategia en tiempo real basada en EMA(10/55) + ADX(14) + LazyBear.

Notas de diseño:
- Estado incremental por indicador para minimizar uso de memoria y CPU.
- Historiales circulares (deque) limitados a 200 velas para análisis de régimen.
- Exposición de instantáneas (last_condition) para auditoría y telemetría.
- Sin cambios funcionales respecto a la lógica original; solo mejoras de estructura
y documentación para mayor mantenibilidad.
"""

from collections import deque
from typing import Optional
from statistics import mean

from bot.indicators.adx import ADXState
from bot.indicators.atr import ATRState
from bot.indicators.ema import EMAState
from bot.indicators.lazybear import LazyBearState
from bot.utils.helpers import adx_trend_char, price_section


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
        # Historial corto solo para pendiente ADX inmediata
        self.adx_hist = deque(maxlen=3)
        # Historias de 200 velas para análisis de régimen
        self.hist_close = deque(maxlen=200)
        self.hist_high = deque(maxlen=200)
        self.hist_low = deque(maxlen=200)
        self.ema10_hist = deque(maxlen=200)
        self.ema55_hist = deque(maxlen=200)
        self.atr_hist = deque(maxlen=200)
        self.adx_hist_long = deque(maxlen=200)
        # Estado
        self.prev_close: Optional[float] = None
        self._lb_prev: Optional[float] = None  # para colores lazybear
        self.refractory_seconds = refractory_seconds
        # Exponer condiciones de cierre por vela (para BUY/SELL)
        self.close_long: bool = False
        self.close_short: bool = False
        # Exponer últimas condiciones de señal evaluadas
        self.last_cond_long: bool = False
        self.last_cond_short: bool = False
        # Última condición de mercado calculada en cierre de vela
        self.last_condition: Optional[dict] = None
        # Régimen (UP/DOWN/RANGE/TRANSITION)
        self.regime: Optional[dict] = None

    def _linreg_slope(self, values):
        n = len(values)
        if n < 2:
            return 0.0
        x_mean = (n - 1) / 2
        y_mean = mean(values)
        num = sum((i - x_mean) * (v - y_mean) for i, v in enumerate(values))
        den = sum((i - x_mean) ** 2 for i in range(n))
        return 0.0 if den == 0 else num / den

    def _hh_hl_score(self, highs, lows, pivot: int = 2) -> int:
        n = len(highs)
        if n < pivot * 2 + 3:
            return 0
        ph, pl = [], []
        for i in range(pivot, n - pivot):
            if all(highs[i] > highs[i - k] for k in range(1, pivot + 1)) and \
                    all(highs[i] > highs[i + k] for k in range(1, pivot + 1)):
                ph.append(highs[i])
            if all(lows[i] < lows[i - k] for k in range(1, pivot + 1)) and \
                    all(lows[i] < lows[i + k] for k in range(1, pivot + 1)):
                pl.append(lows[i])
        score = 0
        for arr in (ph, pl):
            for j in range(1, len(arr)):
                if arr[j] > arr[j - 1]:
                    score += 1
                elif arr[j] < arr[j - 1]:
                    score -= 1
        return score

    def _analyze_regime(self) -> Optional[dict]:
        n = len(self.hist_close)
        if n < 100:
            return None
        closes = list(self.hist_close)
        highs = list(self.hist_high)
        lows = list(self.hist_low)
        ema10 = list(self.ema10_hist)
        ema55 = list(self.ema55_hist)
        adx = list(self.adx_hist_long)
        atr = list(self.atr_hist)

        price_avg = mean(closes) if closes else 0.0
        if price_avg == 0:
            return None

        def safe_ratio(cond):
            return sum(1 for i in range(n) if cond(i)) / n

        above_both = safe_ratio(
            lambda i: i < len(ema10) and i < len(ema55) and closes[i] > ema10[i] and closes[i] > ema55[i])
        below_both = safe_ratio(
            lambda i: i < len(ema10) and i < len(ema55) and closes[i] < ema10[i] and closes[i] < ema55[i])
        ema10_above_ema55 = safe_ratio(lambda i: i < len(ema10) and i < len(ema55) and ema10[i] > ema55[i])
        between_emas = max(0.0, 1.0 - (above_both + below_both))

        lr_slope_norm = self._linreg_slope(closes) / price_avg
        if len(ema55) >= 2:
            ema55_slope_norm = mean(ema55[i] - ema55[i - 1] for i in range(1, len(ema55))) / price_avg
        else:
            ema55_slope_norm = 0.0

        adx_mean = mean(adx) if adx else 0.0
        adx_up_ratio = sum(1 for i in range(2, len(adx)) if adx[i] > adx[i - 1] > adx[i - 2]) / max(1,
                                                                                                    len(adx) - 2) if len(
            adx) >= 3 else 0.0
        atr_pct_mean = mean(a / c for a, c in zip(atr, closes) if c > 0) if atr else 0.0
        hh_hl = self._hh_hl_score(highs, lows, pivot=2)

        up = down = rng = 0
        thr_ratio_main = 0.60
        thr_ratio_price = 0.55
        thr_slope = 0.0002

        if ema10_above_ema55 > thr_ratio_main:
            up += 2
        if ema10_above_ema55 < 1 - thr_ratio_main:
            down += 2

        if above_both > thr_ratio_price:
            up += 1
        if below_both > thr_ratio_price:
            down += 1
        if above_both > 0.65:
            up += 1
        if below_both > 0.65:
            down += 1

        if lr_slope_norm > thr_slope:
            up += 1
        if lr_slope_norm < -thr_slope:
            down += 1
        if ema55_slope_norm > thr_slope:
            up += 1
        if ema55_slope_norm < -thr_slope:
            down += 1

        if adx_mean > 28:
            if lr_slope_norm > 0:
                up += 2
            elif lr_slope_norm < 0:
                down += 2
        elif adx_mean > 22:
            if lr_slope_norm > 0:
                up += 1
            elif lr_slope_norm < 0:
                down += 1
        else:
            rng += 2

        if between_emas > 0.35:
            rng += 1
        if abs(lr_slope_norm) < thr_slope / 2 and abs(ema55_slope_norm) < thr_slope / 2:
            rng += 1
        if hh_hl > 2:
            up += 1
        if hh_hl < -2:
            down += 1

        scores = {"UP": up, "DOWN": down, "RANGE": rng}
        top_dir, top_val = max(scores.items(), key=lambda kv: kv[1])
        second_val = sorted(scores.values(), reverse=True)[1]
        delta = top_val - second_val
        total = max(1, sum(scores.values()))
        confidence = max(0.0, min(1.0, delta / total))

        direction = top_dir
        if top_dir in ("UP", "DOWN") and (rng >= top_val - 1 or adx_mean < 18):
            direction = "TRANSITION"

        return {
            "direction": direction,
            "confidence": round(confidence, 3),
            "metrics": {
                "ratio_price_above_both": round(above_both, 3),
                "ratio_price_below_both": round(below_both, 3),
                "ratio_ema10_above_ema55": round(ema10_above_ema55, 3),
                "ratio_between_emas": round(between_emas, 3),
                "lr_slope_norm": round(lr_slope_norm, 6),
                "ema55_slope_norm": round(ema55_slope_norm, 6),
                "adx_mean": round(adx_mean, 2),
                "adx_up_ratio": round(adx_up_ratio, 3),
                "atr_pct_mean": round(atr_pct_mean, 4),
                "hh_hl_score": hh_hl,
                "window": n,
            },
        }

    def _reset_signal_flags(self) -> None:
        """Resetea flags y el snapshot cuando aún no se puede formar señal."""
        self.close_long = False
        self.close_short = False
        self.last_cond_long = False
        self.last_cond_short = False
        self.last_condition = None

    def on_candle_close(self, ohlc: dict) -> Optional[dict]:
        """Procesa el cierre de una vela y retorna señal BUY/SELL si corresponde.

        Espera llaves: 'open', 'high', 'low', 'close', 'closed_at'.
        Actualiza indicadores, historiales y régimen; expone flags de cierre y
        `last_condition` para auditoría. La lógica de señales se mantiene intacta.
        """
        h, l, c, t = ohlc["high"], ohlc["low"], ohlc["close"], ohlc["closed_at"]

        # 1) Actualizar indicadores incrementales
        ema_10 = self.ema_fast.update(c)
        ema_55 = self.ema_slow.update(c)
        atr_v = self.atr.update(h, l, self.prev_close)
        adx_v = self.adx.update(h, l, c)
        lb_v = self.lb.update(h, l, c)
        self.prev_close = c

        # 2) Alimentar historiales de 200 velas (numéricos donde aplique)
        self.hist_close.append(c)
        self.hist_high.append(h)
        self.hist_low.append(l)
        self.ema10_hist.append(ema_10)
        self.ema55_hist.append(ema_55)
        if atr_v is not None:
            self.atr_hist.append(atr_v)
        if adx_v is not None:
            self.adx_hist.append(adx_v)  # mantener `adx_hist` solo con valores válidos
            self.adx_hist_long.append(float(adx_v))

        # Recalcular régimen cuando exista suficiente data
        if len(self.hist_close) >= 100:
            self.regime = self._analyze_regime()

        # 3) Si aún no hay datos suficientes/válidos, salir temprano
        if (ema_10 is None) or (ema_55 is None) or (adx_v is None) or (lb_v is None) or (len(self.adx_hist) < 3):
            self._lb_prev = lb_v
            self._reset_signal_flags()
            return None

        # 4) Pendiente ADX basada en los últimos 3 valores válidos
        a1, a2, a3 = self.adx_hist[-1], self.adx_hist[-2], self.adx_hist[-3]
        adx_pos_slope = a1 > a2 > a3
        adx_neg_slope = a1 < a2 < a3

        # 5) Colores LazyBear (idéntica lógica)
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

        # 6) Snapshot de condición de mercado (matriz)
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

        # 7) Precio vs EMAs
        price_above_emas = (c > ema_10) and (c > ema_55)
        price_below_emas = (c < ema_10) and (c < ema_55)

        # 8) Flags base de cierre (posición precio + relación EMAs)
        self.close_long = price_below_emas and (ema_10 < ema_55)
        self.close_short = price_above_emas and (ema_10 > ema_55)

        # 9) Condiciones de entrada
        cond_long = (
                price_above_emas and (ema_10 > ema_55) and (
                (darkred and adx_neg_slope) or
                (green and (adx_pos_slope or adx_neg_slope))
        )
        )

        cond_short = (
                price_below_emas and (ema_10 < ema_55) and (
                (darkgreen and adx_neg_slope) or
                (red and (adx_pos_slope or adx_neg_slope))
        )
        )

        # Guardar últimas condiciones de señal
        self.last_cond_long = bool(cond_long)
        self.last_cond_short = bool(cond_short)

        # 10) Señal opuesta también cierra
        self.close_long = bool(self.close_long or cond_short)
        self.close_short = bool(self.close_short or cond_long)

        if not (cond_long or cond_short):
            return None

        # 11) Filtro por régimen para no ir contra tendencia dominante
        if self.regime:
            dir_reg = self.regime.get("direction")
            conf_reg = float(self.regime.get("confidence", 0.0))
            if cond_long and dir_reg == "DOWN" and conf_reg >= 0.3:
                return None
            if cond_short and dir_reg == "UP" and conf_reg >= 0.3:
                return None

        signal_type = "BUY" if cond_long else "SELL"
        return {
            "symbol": self.symbol,
            "interval": self.interval,
            "type": signal_type,
            "price": c,
            # valores crudos para cálculos
            "ema_fast_raw": float(ema_10),
            "ema_slow_raw": float(ema_55),
            # valores redondeados solo para presentación
            "ema_fast": round(ema_10, 4),
            "ema_slow": round(ema_55, 4),
            "atr": round(atr_v, 2) if atr_v is not None else None,
            "adx": round(float(adx_v), 4),
            "adx_trend": adx_trend_char(adx_pos_slope, adx_neg_slope),
            "lazybear": round(lb_v, 4),
            "regime_direction": (self.regime or {}).get("direction", "UNKNOWN"),
            "regime_confidence": (self.regime or {}).get("confidence", 0.0),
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
        section = price_section(price, ema_10, ema_55)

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
        adx_trend = adx_trend_char(adx_pos_slope, adx_neg_slope)
        adx_key = "+" if adx_trend == "+" else "-"  # para mapeo (≈ trata como -)

        # Mapeos de descripción
        desc = ""
        if section == "ARRIBA":
            if lb_color == "Verde claro" and adx_key == "+":
                desc = "Subida fuerte"
            elif lb_color == "Verde claro" and adx_key == "-":
                desc = "Subida un poco débil → posible retroceso a EMA55"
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
            # valores crudos para cálculos/debug
            "price_raw": float(price),
            "ema_fast_raw": float(ema_10),
            "ema_slow_raw": float(ema_55),
            # valores redondeados para presentación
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
            "regime_direction": (self.regime or {}).get("direction", "UNKNOWN"),
            "regime_confidence": (self.regime or {}).get("confidence", 0.0),
            "regime_metrics": (self.regime or {}).get("metrics", {}),
        }

    def update_only(self, ohlc: dict) -> None:
        """Actualiza todos los indicadores sin evaluar condiciones de señal."""
        h = float(ohlc["high"])
        l = float(ohlc["low"])
        c = float(ohlc["close"])
        # EMA/ATR/ADX/LazyBear incrementales
        ema_10 = self.ema_fast.update(c)
        ema_55 = self.ema_slow.update(c)
        atr_v = self.atr.update(h, l, self.prev_close)
        adx_v = self.adx.update(h, l, c)
        self.adx_hist.append(adx_v)
        lb_v = self.lb.update(h, l, c)
        self._lb_prev = lb_v
        self.prev_close = c

        # Alimentar historiales de 200 velas
        self.hist_close.append(c)
        self.hist_high.append(h)
        self.hist_low.append(l)
        self.ema10_hist.append(ema_10)
        self.ema55_hist.append(ema_55)
        if atr_v is not None:
            self.atr_hist.append(atr_v)
        if adx_v is not None:
            self.adx_hist_long.append(float(adx_v))

        # Recalcular régimen si hay suficiente data
        if len(self.hist_close) >= 100:
            self.regime = self._analyze_regime()
