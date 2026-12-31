"""Estrategia en tiempo real basada en EMA(10/55) + ADX(14) + LazyBear.

Notas de diseño:
- Estado incremental por indicador para minimizar uso de memoria y CPU.
- Historiales circulares (deque) limitados a 200 velas para análisis de régimen.
- Exposición de instantáneas (last_condition) para auditoría y telemetría.
- Cálculo vectorizado del régimen a partir de 100 velas cerradas.
"""

from collections import deque
from dataclasses import dataclass
from typing import TypeGuard

import numpy as np
from numpy.typing import NDArray

from bot.indicators.adx import ADXState
from bot.indicators.atr import ATRState
from bot.indicators.ema import EMAState
from bot.indicators.lazybear import LazyBearState
from bot.utils.helpers import adx_trend_char, price_section


def _as_array(history: deque[float]) -> NDArray[np.float64]:
    """Convierte la ventana directamente desde el deque, sin una lista intermedia."""
    return np.fromiter(history, dtype=np.float64, count=len(history))


def _ratio(mask: NDArray[np.bool_], total: int) -> float:
    # Usar el redondeo de float de Python también en las proporciones, p. ej. 26/160.
    return int(np.count_nonzero(mask)) / total


def _window_mean(values: NDArray[np.float64]) -> float:
    """Corrige el error de redondeo de la media cerca de los umbrales de régimen."""
    if not values.size:
        return 0.0
    avg = float(values.mean())
    return avg + float((values - avg).mean())


@dataclass(frozen=True)
class IndicatorSnapshot[T: float | None]:
    """Instantánea de valores calculados por los indicadores incrementales."""

    ema_fast: T
    ema_slow: T
    atr: float | None
    adx: T
    lazybear: T


class StrategyRT:
    """EMA(10/55) + ADX(14) + LazyBear (en cierre de vela)."""

    def __init__(
        self,
        symbol: str,
        interval: str,
        refractory_seconds: int = 300,
        *,
        strict_entry_lb: bool = False,
        chandelier_period: int = 14,
        collect_chart: bool = False,
    ):
        """Prepara estado incremental, historiales y banderas de la estrategia."""
        self.symbol = symbol
        self.interval = interval
        self.ema_fast = EMAState(period=10)
        self.ema_slow = EMAState(period=55)
        self.atr = ATRState(period=14)
        self.adx = ADXState(period=14)
        self.lb = LazyBearState()
        self.last_closed_at: int | None = None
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
        # Solo faltan la hora, la apertura y LazyBear para reconstruir las velas e
        # indicadores exactos del bot a partir de las ventanas existentes.
        self.chart_history: deque[tuple[int, float, float | None]] = deque(maxlen=200 if collect_chart else 0)
        # Estado
        self.prev_close: float | None = None
        self._lb_prev: float | None = None  # para colores lazybear
        self._lb_greens_since_flip: int = 0
        self._lb_armed_by_darkred: bool = False
        self._lb_reds_since_flip: int = 0
        self._lb_armed_by_darkgreen: bool = False
        self.refractory_seconds = refractory_seconds
        # Exponer condiciones de cierre por vela (para BUY/SELL)
        self.close_long: bool = False
        self.close_short: bool = False
        # Exponer últimas condiciones de señal evaluadas
        self.last_cond_long: bool = False
        self.last_cond_short: bool = False
        # Cierre de la última vela en la que LazyBear perdió fuerza a favor de cada lado
        self.weak_long_at: int | None = None
        self.weak_short_at: int | None = None
        # Última condición de mercado calculada en cierre de vela
        self.last_condition: dict | None = None
        # Régimen (UP/DOWN/RANGE/TRANSITION)
        self.regime: dict | None = None
        # Modo estricto para TF de entrada (quita green/red en entrada)
        self.strict_entry_lb: bool = bool(strict_entry_lb)
        self.chandelier_atr = self.atr
        self.set_chandelier_period(chandelier_period)

    def set_chandelier_period(self, period: int) -> None:
        """Cambia solo el ATR de seguimiento. Conserva el ATR de 14 velas de la estrategia."""
        if period < 1:
            raise ValueError("CHAND_PERIOD debe ser positivo")
        if self.chandelier_atr.period == period:
            return
        if period == self.atr.period:
            self.chandelier_atr = self.atr
            return
        atr = ATRState(period=period)
        previous = None
        for high, low, close in zip(self.hist_high, self.hist_low, self.hist_close, strict=True):
            atr.update(high, low, previous)
            previous = close
        self.chandelier_atr = atr

    def set_strict_entry_lb(self, v: bool):
        """Activa o desactiva el modo estricto LazyBear para este timeframe."""
        self.strict_entry_lb = bool(v)

    def _hh_hl_score(self, highs, lows, pivot: int = 2) -> int:
        """Puntúa la evolución de máximos y mínimos estrictos entre sus vecinos."""
        n = len(highs)
        if n < pivot * 2 + 3:
            return 0

        def score(history, compare) -> int:
            values = _as_array(history)
            center = values[pivot : n - pivot]
            mask = np.ones(center.size, dtype=bool)
            for offset in range(1, pivot + 1):
                mask &= compare(center, values[pivot - offset : n - pivot - offset])
                mask &= compare(center, values[pivot + offset : n - pivot + offset])
            return int(np.sign(np.diff(center[mask])).sum())

        return score(highs, np.greater) + score(lows, np.less)

    def _analyze_regime(self) -> dict | None:
        """Clasifica el régimen de mercado (UP/DOWN/RANGE/TRANSITION)."""
        n = len(self.hist_close)
        if n < 100:
            return None
        closes = _as_array(self.hist_close)
        price_avg = _window_mean(closes)
        if price_avg == 0:
            return None

        ema10 = _as_array(self.ema10_hist)
        ema55 = _as_array(self.ema55_hist)
        # Si falta alguna muestra, el denominador sigue siendo la ventana completa.
        common = min(n, ema10.size, ema55.size)
        prices, fast, slow = closes[:common], ema10[:common], ema55[:common]
        above_both = _ratio((prices > fast) & (prices > slow), n)
        below_both = _ratio((prices < fast) & (prices < slow), n)
        ema10_above_ema55 = _ratio(fast > slow, n)
        between_emas = max(0.0, 1.0 - (above_both + below_both))

        x = np.arange(n, dtype=np.float64) - (n - 1) / 2
        # El signo decide la puntuación. La suma compensada de Python conserva el cero en series simétricas.
        numerator = sum((x * (closes - price_avg)).tolist())
        lr_slope_norm = numerator / float(x @ x) / price_avg
        # La suma de los cambios consecutivos es la diferencia entre ambos extremos.
        ema55_slope_norm = float(ema55[-1] - ema55[0]) / (ema55.size - 1) / price_avg if ema55.size > 1 else 0.0

        adx = _as_array(self.adx_hist_long)
        adx_mean = _window_mean(adx)
        rising = adx[1:] > adx[:-1]
        adx_up_ratio = _ratio(rising[1:] & rising[:-1], max(1, adx.size - 2))

        atr = _as_array(self.atr_hist)[:n]
        atr_prices = closes[: atr.size]
        valid = atr_prices > 0
        atr_pct_mean = _window_mean(atr[valid] / atr_prices[valid])
        hh_hl = self._hh_hl_score(self.hist_high, self.hist_low)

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

    def _update_indicators(self, high: float, low: float, close: float) -> IndicatorSnapshot[float | None]:
        """Actualiza los indicadores incrementales y retorna sus valores."""
        ema_fast = self.ema_fast.update(close)
        ema_slow = self.ema_slow.update(close)
        atr_value = self.atr.update(high, low, self.prev_close)
        if self.chandelier_atr is not self.atr:
            self.chandelier_atr.update(high, low, self.prev_close)
        adx_value = self.adx.update(high, low, close)
        lb_value = self.lb.update(high, low, close)
        self.prev_close = close
        return IndicatorSnapshot(
            ema_fast=ema_fast,
            ema_slow=ema_slow,
            atr=atr_value,
            adx=adx_value,
            lazybear=lb_value,
        )

    def _update_price_histories(
        self, price: float, high: float, low: float, ema_fast: float | None, ema_slow: float | None
    ) -> None:
        """Actualiza los deques de precios y EMAs para análisis posterior."""
        self.hist_close.append(price)
        self.hist_high.append(high)
        self.hist_low.append(low)
        self.ema10_hist.append(ema_fast)
        self.ema55_hist.append(ema_slow)

    def _store_atr_history(self, atr_value: float | None) -> None:
        """Registra valores de ATR disponibles para cálculos de régimen."""
        if atr_value is not None:
            self.atr_hist.append(atr_value)

    def _store_adx_histories(self, adx_value: float | None, allow_none_short: bool = False) -> None:
        """Guarda muestras recientes de ADX en buffers cortos y largos."""
        if adx_value is None:
            if allow_none_short:
                self.adx_hist.append(adx_value)
            return
        self.adx_hist.append(adx_value)
        self.adx_hist_long.append(float(adx_value))

    def _maybe_update_regime(self) -> None:
        """Recalcula el régimen cuando existe historial suficiente."""
        if len(self.hist_close) >= 100:
            self.regime = self._analyze_regime()

    def _has_valid_signal_inputs(
        self, snapshot: IndicatorSnapshot[float | None]
    ) -> TypeGuard[IndicatorSnapshot[float]]:
        """Comprueba si todos los indicadores clave están listos para generar señal."""
        return (
            all(value is not None for value in (snapshot.ema_fast, snapshot.ema_slow, snapshot.adx, snapshot.lazybear))
            and len(self.adx_hist) >= 3
        )

    def _compute_adx_slopes(self) -> tuple[bool, bool]:
        """Determina si el ADX muestra pendiente positiva o negativa sostenida."""
        a1, a2, a3 = self.adx_hist[-1], self.adx_hist[-2], self.adx_hist[-3]
        adx_pos_slope = a1 > a2 > a3
        adx_neg_slope = a1 < a2 < a3
        return adx_pos_slope, adx_neg_slope

    def _lazybear_flags(self, lb_value: float) -> dict[str, bool]:
        """Marca el color del LazyBear respecto al valor previo para describir momentum."""
        darkgreen = green = red = darkred = False
        if self._lb_prev is not None:
            if lb_value > 0 and (self._lb_prev > lb_value):
                darkgreen = True
            elif lb_value > 0:
                green = True
            if lb_value < 0 and (self._lb_prev > lb_value):
                red = True
            elif lb_value < 0:
                darkred = True
        self._lb_prev = lb_value
        return {
            "green": bool(green),
            "darkgreen": bool(darkgreen),
            "red": bool(red),
            "darkred": bool(darkred),
        }

    def _price_position(self, price: float, ema_fast: float, ema_slow: float) -> tuple[bool, bool]:
        """Indica si el precio está por encima o por debajo de ambas EMAs."""
        price_above = (price > ema_fast) and (price > ema_slow)
        price_below = (price < ema_fast) and (price < ema_slow)
        return price_above, price_below

    def _base_close_flags(
        self, price_above: bool, price_below: bool, ema_fast: float, ema_slow: float
    ) -> tuple[bool, bool]:
        """Calcula cierres base cuando el precio cruza con sesgo contrario a las EMAs."""
        close_long = price_below and (ema_fast < ema_slow)
        close_short = price_above and (ema_fast > ema_slow)
        return bool(close_long), bool(close_short)

    def _entry_conditions(
        self,
        price_above: bool,
        price_below: bool,
        ema_fast: float,
        ema_slow: float,
        lb_flags: dict[str, bool],
        adx_pos_slope: bool,
        adx_neg_slope: bool,
    ) -> tuple[bool, bool]:
        """Evalúa condiciones de entrada larga y corta usando EMAs, LazyBear y ADX.

        Requisito adicional: ADX debe estar por encima de 23 para habilitar entradas.
        Se evalúa aquí para centralizar la lógica de filtros de entrada.
        """
        # Umbral mínimo de fuerza de tendencia para habilitar entradas
        adx_value = self.adx_hist[-1] if len(self.adx_hist) > 0 else None
        adx_ok = (adx_value is not None) and (23 < adx_value <= 34)

        if self.strict_entry_lb:
            # Modo ESTRICTO para el TF de ENTRADA:
            # Long: darkred + pendiente ADX negativa, o green + pendiente ADX positiva,
            #       pero si es green, solo si van <= 6 greens desde la última darkred.
            # Short: darkgreen + pendiente ADX negativa, o red + pendiente ADX positiva,
            #       pero si es red, solo si van <= 6 reds desde la última darkgreen.

            green_branch = lb_flags.get("green") and (self._lb_greens_since_flip <= 5)
            red_branch = lb_flags.get("red") and (self._lb_reds_since_flip <= 5)

            cond_long = (
                price_above
                and (ema_fast > ema_slow)
                and adx_ok
                and (
                    (lb_flags.get("darkred") and adx_neg_slope)
                    or (lb_flags.get("green") and adx_pos_slope and green_branch)
                )
            )
            cond_short = (
                price_below
                and (ema_fast < ema_slow)
                and adx_ok
                and (
                    (lb_flags.get("darkgreen") and adx_neg_slope)
                    or (lb_flags.get("red") and adx_pos_slope and red_branch)
                )
            )
        else:
            # Lógica estándar para TFs que solo VALIDAN (dependencias superiores)
            cond_long = (
                price_above
                and (ema_fast > ema_slow)
                and adx_ok
                and ((lb_flags.get("darkred") and adx_neg_slope) or (lb_flags.get("green") and adx_pos_slope))
            )
            cond_short = (
                price_below
                and (ema_fast < ema_slow)
                and adx_ok
                and ((lb_flags.get("darkgreen") and adx_neg_slope) or (lb_flags.get("red") and adx_pos_slope))
            )
        return bool(cond_long), bool(cond_short)

    def _apply_opposite_signal_closes(self, cond_long: bool, cond_short: bool) -> None:
        """Fuerza cierre del lado opuesto cuando aparece señal contraria."""
        self.close_long = bool(self.close_long or cond_short)
        self.close_short = bool(self.close_short or cond_long)

    def _regime_allows_signal(self, cond_long: bool, cond_short: bool) -> bool:
        """Permite extender lógica para bloquear señales según régimen actual."""
        # Bloqueo por régimen deshabilitado: siempre permitir señales
        return True

    def _compose_signal(
        self,
        *,
        price: float,
        closed_at: int,
        snapshot: IndicatorSnapshot[float],
        adx_pos_slope: bool,
        adx_neg_slope: bool,
        cond_long: bool,
    ) -> dict:
        """Construye el diccionario de señal listo para consumo aguas arriba."""
        signal_type = "BUY" if cond_long else "SELL"
        return {
            "symbol": self.symbol,
            "interval": self.interval,
            "type": signal_type,
            "price": price,
            "ema_fast_raw": float(snapshot.ema_fast),
            "ema_slow_raw": float(snapshot.ema_slow),
            "ema_fast": round(snapshot.ema_fast, 4),
            "ema_slow": round(snapshot.ema_slow, 4),
            "atr": round(snapshot.atr, 2) if snapshot.atr is not None else None,
            "adx": round(float(snapshot.adx), 4),
            "adx_trend": adx_trend_char(adx_pos_slope, adx_neg_slope),
            "lazybear": round(snapshot.lazybear, 4),
            "closed_at": closed_at,
        }

    def replay(self, candles: list[dict]) -> None:
        """Recupera el estado completo sin publicar señales de velas históricas."""
        for index, bar in enumerate(candles):
            self.on_candle_close(bar, compute_regime=index == len(candles) - 1)

    def on_candle_close(self, ohlc: dict, *, compute_regime: bool = True) -> dict | None:
        """Procesa el cierre de una vela y retorna señal BUY/SELL si corresponde.

        Espera llaves: 'open', 'high', 'low', 'close', 'closed_at'.
        Actualiza indicadores, historiales y régimen; expone flags de cierre y
        `last_condition` para auditoría. La lógica de señales se mantiene intacta.
        """
        h, low, c, t = ohlc["high"], ohlc["low"], ohlc["close"], ohlc["closed_at"]

        if self.last_closed_at is not None and t <= self.last_closed_at:
            return None
        self.last_closed_at = t
        snapshot = self._update_indicators(h, low, c)
        self._update_price_histories(c, h, low, snapshot.ema_fast, snapshot.ema_slow)
        self._store_atr_history(snapshot.atr)
        self._store_adx_histories(snapshot.adx)
        if self.chart_history.maxlen:
            self.chart_history.append((t, ohlc.get("open", c), snapshot.lazybear))
        if compute_regime:
            self._maybe_update_regime()

        if not self._has_valid_signal_inputs(snapshot):
            self._lb_prev = snapshot.lazybear
            self._reset_signal_flags()
            # Resetear contadores LazyBear cuando aún no hay inputs válidos
            self._lb_armed_by_darkred = False
            self._lb_greens_since_flip = 0
            self._lb_armed_by_darkgreen = False
            self._lb_reds_since_flip = 0
            return None

        adx_pos_slope, adx_neg_slope = self._compute_adx_slopes()
        lb_flags = self._lazybear_flags(snapshot.lazybear)
        # Un largo pierde fuerza al salir del verde claro hacia abajo. Un corto, al salir del rojo claro hacia arriba.
        if lb_flags["darkgreen"] or lb_flags["red"]:
            self.weak_long_at = t
        elif lb_flags["darkred"] or lb_flags["green"]:
            self.weak_short_at = t
        # === NUEVO: mantener conteo de greens desde darkred y reds desde darkgreen ===
        if lb_flags.get("darkred"):
            # Arma ventana para tramo de greens
            self._lb_armed_by_darkred = True
            self._lb_greens_since_flip = 0
        elif lb_flags.get("green"):
            if self._lb_armed_by_darkred:
                self._lb_greens_since_flip += 1
            else:
                self._lb_greens_since_flip = 0
        else:
            # Cualquier color diferente de green rompe el tramo de greens
            if not lb_flags.get("darkred"):
                self._lb_armed_by_darkred = False
                self._lb_greens_since_flip = 0

        if lb_flags.get("darkgreen"):
            # Arma ventana para tramo de reds
            self._lb_armed_by_darkgreen = True
            self._lb_reds_since_flip = 0
        elif lb_flags.get("red"):
            if self._lb_armed_by_darkgreen:
                self._lb_reds_since_flip += 1
            else:
                self._lb_reds_since_flip = 0
        else:
            # Cualquier color diferente de red rompe el tramo de reds
            if not lb_flags.get("darkgreen"):
                self._lb_armed_by_darkgreen = False
                self._lb_reds_since_flip = 0
        # === FIN NUEVO ===
        self.last_condition = self._build_market_condition(
            price=c,
            ema_10=snapshot.ema_fast,
            ema_55=snapshot.ema_slow,
            adx=float(snapshot.adx),
            lb=snapshot.lazybear,
            adx_pos_slope=adx_pos_slope,
            adx_neg_slope=adx_neg_slope,
            lb_flags=lb_flags,
            closed_at=t,
        )

        price_above, price_below = self._price_position(c, snapshot.ema_fast, snapshot.ema_slow)
        self.close_long, self.close_short = self._base_close_flags(
            price_above, price_below, snapshot.ema_fast, snapshot.ema_slow
        )

        cond_long, cond_short = self._entry_conditions(
            price_above,
            price_below,
            snapshot.ema_fast,
            snapshot.ema_slow,
            lb_flags,
            adx_pos_slope,
            adx_neg_slope,
        )

        self.last_cond_long = bool(cond_long)
        self.last_cond_short = bool(cond_short)

        self._apply_opposite_signal_closes(cond_long, cond_short)

        if not (cond_long or cond_short):
            return None

        if not self._regime_allows_signal(cond_long, cond_short):
            return None

        return self._compose_signal(
            price=c,
            closed_at=t,
            snapshot=snapshot,
            adx_pos_slope=adx_pos_slope,
            adx_neg_slope=adx_neg_slope,
            cond_long=cond_long,
        )

    def _lazybear_color(self, lb_flags: dict[str, bool]) -> str:
        """Traduce los flags del LazyBear a una etiqueta legible."""
        if lb_flags.get("green"):
            return "Verde claro"
        if lb_flags.get("darkgreen"):
            return "Verde oscuro"
        if lb_flags.get("red"):
            return "Rojo claro"
        if lb_flags.get("darkred"):
            return "Rojo oscuro"
        return "Neutro"

    def _describe_market_condition(self, section: str, lb_color: str, adx_trend: str, lb_flags: dict[str, bool]) -> str:
        """Devuelve una descripción en texto del contexto de mercado."""
        adx_key = "+" if adx_trend == "+" else "-"  # para mapeo (≈ trata como -)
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
        return desc

    def _build_market_condition(
        self,
        price: float,
        ema_10: float,
        ema_55: float,
        adx: float,
        lb: float,
        adx_pos_slope: bool,
        adx_neg_slope: bool,
        lb_flags: dict,
        closed_at: int,
    ) -> dict:
        """Construye un dict con la condición de mercado según la matriz provista."""
        section = price_section(price, ema_10, ema_55)
        lb_color = self._lazybear_color(lb_flags)
        adx_trend = adx_trend_char(adx_pos_slope, adx_neg_slope)
        description = self._describe_market_condition(section, lb_color, adx_trend, lb_flags)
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
            "description": description,
        }

    def update_only(self, ohlc: dict, *, compute_regime: bool = True) -> None:
        """Actualiza todos los indicadores sin evaluar condiciones de señal."""
        if "closed_at" in ohlc:
            t = int(ohlc["closed_at"])
            if self.last_closed_at is not None and t <= self.last_closed_at:
                return
            self.last_closed_at = t
        h = float(ohlc["high"])
        low = float(ohlc["low"])
        c = float(ohlc["close"])

        snapshot = self._update_indicators(h, low, c)
        self._update_price_histories(c, h, low, snapshot.ema_fast, snapshot.ema_slow)
        self._store_atr_history(snapshot.atr)
        self._store_adx_histories(snapshot.adx, allow_none_short=True)
        self._lb_prev = snapshot.lazybear
        if compute_regime:
            self._maybe_update_regime()
