import contextlib
import logging
import math
import time
from collections.abc import Callable, Iterator
from decimal import ROUND_DOWN, ROUND_UP, Decimal, getcontext
from typing import Any
from uuid import uuid4

from pybit.exceptions import FailedRequestError, InvalidRequestError
from pybit.unified_trading import HTTP

from bot.spot import entry_usdt, is_spot_usdt

# Bybit responde con estos códigos cuando no sabe si llegó a procesar la solicitud.
UNKNOWN_OUTCOME = frozenset({10000, 10016, 110079, 170001, 170007, 170032, 170035, 170146})
# El servidor web rechazó la solicitud, o el SDK agotó los reintentos de una que Bybit no aceptó.
REFUSED_HTTP = frozenset({400, 401, 403, 404, 429})


class OrderNotSent(RuntimeError):
    """Falló una consulta previa o Bybit rechazó la orden. No hay nada ejecutándose."""


class OrderUncertain(RuntimeError):
    """La orden salió, pero no hay respuesta fiable. Se debe consultar antes de enviar otra."""

    def __init__(self, link_id: str):
        super().__init__("Orden sin confirmar")
        self.link_id = link_id


@contextlib.contextmanager
def _before_sending() -> Iterator[None]:
    """Un fallo al leer los límites o la posición no deja ninguna orden en curso."""
    try:
        yield
    except ValueError:
        raise
    except Exception as exc:
        raise OrderNotSent(type(exc).__name__) from exc


class BybitTrader:
    """Cliente REST de Bybit V5 para spot y contratos lineales de cuentas unificadas."""

    def __init__(self, api_key: str, api_secret: str, testnet: bool = False, category: str = "linear"):
        """Crea el cliente HTTP y caches auxiliares para operar en Bybit."""
        self.set_category(category)
        # El cliente HTTP de pybit es síncrono
        # pybit dormiría ante un límite de frecuencia y podría fallar en esa espera. Aquí es un rechazo claro.
        self._http = HTTP(api_key=api_key, api_secret=api_secret, testnet=testnet, retry_codes={10002})
        self._log = logging.getLogger("BybitTrader")
        # Configurar precisión decimal razonable
        getcontext().prec = 28
        # Cache de instrumentos por (category, symbol)
        self._instrument_cache: dict[tuple[str, str], tuple[float, dict]] = {}
        # Registro simple de última orden activa por símbolo
        self._active_orders: dict[str, dict] = {}

    @staticmethod
    def _call(endpoint: Callable[..., object], /, **params: Any) -> dict[str, Any]:
        """Valida la forma de la respuesta en la frontera con el SDK síncrono."""
        response = endpoint(**params)
        if not isinstance(response, dict):
            raise RuntimeError("Respuesta inesperada del cliente de Bybit")
        return response

    def _submit(self, **req: Any) -> dict[str, Any]:
        """Envía la orden una sola vez y separa el rechazo explícito del resultado desconocido."""
        try:
            return self._call(self._http.place_order, **req)
        except InvalidRequestError as exc:
            if exc.status_code in UNKNOWN_OUTCOME:
                raise OrderUncertain(req["orderLinkId"]) from exc
            raise
        except FailedRequestError as exc:
            if exc.status_code in REFUSED_HTTP:
                raise OrderNotSent(f"HTTP {exc.status_code}") from exc
            raise OrderUncertain(req["orderLinkId"]) from exc
        except Exception as exc:
            raise OrderUncertain(req["orderLinkId"]) from exc

    def close(self):
        """Libera el pool de conexiones del cliente HTTP de pybit."""
        self._http.client.close()

    def set_category(self, category: str):
        """Actualiza la categoría activa asegurando valores válidos."""
        category = str(category or "spot").lower()
        if category not in ("spot", "linear"):
            raise ValueError("category inválida: use 'spot' o 'linear'")
        self.category = category

    def _normalize_tif(self, time_in_force: str | None) -> str:
        """Normaliza la política time-in-force al formato que espera Bybit."""
        allowed = {
            "GTC": "GTC",
            "IOC": "IOC",
            "FOK": "FOK",
            "POSTONLY": "PostOnly",
        }
        key = str(time_in_force or "GTC").upper()
        return allowed.get(key, "GTC")

    def _get_instrument_info(self, symbol: str, *, category: str | None = None, closing: bool = False) -> dict:
        """Un cierre usa los límites ya conocidos, aunque hayan caducado. No espera otra consulta."""
        sym = symbol.upper()
        category = category or self.category
        key = (category, sym)
        cached = self._instrument_cache.get(key)
        if cached and (closing or time.monotonic() - cached[0] < 900):
            return cached[1]
        resp = self._call(self._http.get_instruments_info, category=category, symbol=sym)
        items = resp["result"]["list"]
        inst = next((item for item in items if item.get("symbol") == sym), None)
        if not inst or inst.get("status", "Trading") != "Trading":
            raise ValueError(f"Instrumento no disponible: {sym} ({category})")
        self._instrument_cache[key] = (time.monotonic(), inst)
        return inst

    @staticmethod
    def market_quantity(lot: dict, qty: float, price: float | None = None) -> Decimal:
        """Aplica filtros V5 a la cantidad base antes de comparar el importe."""
        step = Decimal(str(lot.get("qtyStep") or lot.get("basePrecision") or lot.get("stepSize") or 0))
        if not math.isfinite(qty) or qty <= 0 or not step.is_finite() or step <= 0:
            raise ValueError("Cantidad o paso inválido")
        adjusted = (Decimal(str(qty)) / step).to_integral_value(rounding=ROUND_DOWN) * step
        minimum = Decimal(str(lot.get("minOrderQty") or lot.get("minQty") or 0))
        maximum = Decimal(str(lot.get("maxMktOrderQty") or lot.get("maxMarketOrderQty") or lot.get("maxOrderQty") or 0))
        if adjusted <= 0 or adjusted < minimum:
            raise ValueError(f"Cantidad {adjusted} inferior al mínimo permitido")
        if maximum and adjusted > maximum:
            raise ValueError(f"Cantidad {adjusted} superior al máximo de mercado {maximum}")
        if price is not None:
            if not math.isfinite(price) or price <= 0:
                raise ValueError("Precio de referencia inválido")
            notional = adjusted * Decimal(str(price))
            min_amount = Decimal(
                str(lot.get("minNotionalValue") or lot.get("minOrderAmt") or lot.get("minOrderValue") or 0)
            )
            max_amount = Decimal(str(lot.get("maxOrderAmt") or 0))
            if notional < min_amount or (max_amount and notional > max_amount):
                raise ValueError(f"Importe {notional} fuera de los límites del instrumento")
        return adjusted

    @staticmethod
    def _floor_to_step(value: float | str | Decimal, step: float | str | Decimal) -> Decimal:
        """Redondea hacia abajo respetando el tamaño de paso proporcionado."""
        try:
            d = Decimal(str(value))
            s = Decimal(str(step))
            if s == 0:
                return d
            return (d / s).to_integral_value(rounding=ROUND_DOWN) * s
        except Exception:
            # fallback sin ajuste
            return Decimal(str(value))

    @staticmethod
    def _ceil_to_step(value: float | str | Decimal, step: float | str | Decimal) -> Decimal:
        """Redondea hacia arriba manteniendo múltiplos válidos del paso."""
        try:
            d = Decimal(str(value))
            s = Decimal(str(step))
            if s == 0:
                return d
            return (d / s).to_integral_value(rounding=ROUND_UP) * s
        except Exception:
            # fallback sin ajuste
            return Decimal(str(value))

    @staticmethod
    def _quantize_to_step(value: Decimal | float | str, step: float | str | Decimal, rounding=ROUND_DOWN) -> Decimal:
        """Fija el número al mismo número de decimales que `step` (por ejemplo, tickSize),
        manteniendo un múltiplo válido. Devuelve Decimal (con ceros de relleno si aplica)."""
        try:
            d = value if isinstance(value, Decimal) else Decimal(str(value))
            s = Decimal(str(step))
            if s == 0:
                return d
            return d.quantize(s, rounding=rounding)
        except Exception:
            return Decimal(str(value))

    def _adjust_qty_price(self, symbol: str, qty: float, price: float) -> tuple[str, str]:
        """Ajusta cantidad y precio según los filtros del instrumento."""
        inst = self._get_instrument_info(symbol)
        lot = inst.get("lotSizeFilter", {}) or {}
        pricef = inst.get("priceFilter", {}) or {}
        # Leer pasos y mínimos (con fallbacks correctos para SPOT)
        qty_step = (
            lot.get("qtyStep")
            or lot.get("stepSize")
            or lot.get("basePrecision")  # SPOT
            or "0"
        )
        min_qty = lot.get("minOrderQty") or lot.get("minQty") or "0"
        max_qty = lot.get("maxLimitOrderQty") or lot.get("maxOrderQty") or lot.get("maxQty")
        tick = pricef.get("tickSize") or "0"
        min_price = pricef.get("minPrice") or "0"
        max_price = pricef.get("maxPrice")

        adj_qty = self._floor_to_step(qty, qty_step if qty_step not in (None, "", "0") else 0)
        adj_price = self._floor_to_step(price, tick if tick not in (None, "", "0") else 0)

        # Enforzar mínimos de qty
        try:
            min_qty_d = Decimal(str(min_qty or 0))
        except Exception:
            min_qty_d = Decimal("0")
        if min_qty_d > 0 and adj_qty < min_qty_d:
            raise ValueError(f"qty {format(adj_qty, 'f')} < minOrderQty {min_qty}")

        # price: si está por debajo del mínimo, ajustar al mínimo permitido
        try:
            min_price_d = Decimal(str(min_price or 0))
            if min_price_d > 0 and adj_price < min_price_d:
                adj_price = min_price_d
        except Exception:
            pass

        # Enforzar máximos (si existen)
        try:
            if max_qty is not None:
                max_qty_d = Decimal(str(max_qty))
                if adj_qty > max_qty_d:
                    adj_qty = self._floor_to_step(max_qty_d, qty_step or 0)
        except Exception:
            pass
        try:
            if max_price is not None:
                max_price_d = Decimal(str(max_price))
                if adj_price > max_price_d:
                    adj_price = self._floor_to_step(max_price_d, tick or 0)
        except Exception:
            pass

        # Mínimo nocional (SPOT: minOrderAmt; LINEAR: minNotionalValue)
        min_amt = lot.get("minOrderAmt") or lot.get("minNotionalValue")
        if adj_qty <= 0 or adj_price <= 0:
            raise ValueError("Precio o cantidad nulos después de redondear")
        if min_amt and adj_qty * adj_price < Decimal(str(min_amt)):
            raise ValueError(f"Importe {adj_qty * adj_price} inferior al mínimo {min_amt}")

        # Forzar representación con la máxima cantidad de decimales permitida
        q_out = adj_qty
        p_out = adj_price
        if qty_step not in (None, "", "0"):
            q_out = self._quantize_to_step(adj_qty, qty_step, ROUND_DOWN)
        if tick not in (None, "", "0"):
            p_out = self._quantize_to_step(adj_price, tick, ROUND_DOWN)

        return (format(q_out, "f"), format(p_out, "f"))

    @staticmethod
    def _count_decimals(value: str | float | Decimal | None) -> int:
        """Cuenta los decimales significativos de un valor numérico."""
        try:
            d = Decimal(str(value))
            exp = d.as_tuple().exponent
            return -exp if isinstance(exp, int) and exp < 0 else 0
        except Exception:
            return 0

    def get_symbol_filters(self, symbol: str) -> dict:
        """Devuelve filtros crudos del símbolo (lotSizeFilter y priceFilter)."""
        inst = self._get_instrument_info(symbol)
        return {
            "symbol": str(symbol or "").upper(),
            "category": self.category,
            "lotSizeFilter": inst.get("lotSizeFilter", {}) or {},
            "priceFilter": inst.get("priceFilter", {}) or {},
            "leverageFilter": inst.get("leverageFilter", {}) or {},
        }

    def get_symbol_precisions(self, symbol: str) -> dict:
        """Calcula decimales máximos permitidos a partir de qtyStep/basePrecision y tickSize/priceScale.

        Retorna: {qtyStep, qty_decimals, tickSize, price_decimals}
        """
        inst = self._get_instrument_info(symbol)
        lot = inst.get("lotSizeFilter") or {}
        pricef = inst.get("priceFilter") or {}
        qty_step = lot.get("qtyStep") or lot.get("stepSize") or lot.get("basePrecision") or "0"
        tick = pricef.get("tickSize") or "0"
        if tick in (None, "", "0"):
            # Fallback a priceScale si está disponible (frecuente en LINEAR)
            ps = inst.get("priceScale")
            try:
                ps_i = int(str(ps))
                if ps_i > 0:
                    tick = format(Decimal(1).scaleb(-ps_i), "f")
            except Exception:
                pass
        return {
            "symbol": str(symbol or "").upper(),
            "category": self.category,
            "qtyStep": qty_step,
            "qty_decimals": self._count_decimals(qty_step),
            "tickSize": tick,
            "price_decimals": self._count_decimals(tick),
        }

    def place_limit_order(self, symbol: str, side: str, qty: float, price: float, time_in_force: str = "GTC") -> dict:
        """Crea una orden LIMIT con validación previa de stepSize/tickSize.

        Args:
            symbol: p.ej. "BTCUSDT"
            side: "BUY" o "SELL"
            qty: cantidad (contratos/coin) acorde al símbolo
            price: precio límite
            time_in_force: política de tiempo (GTC/IOC/FOK/PostOnly). Por defecto GTC.
        Returns:
            Respuesta cruda del API de Bybit (dict)
        Raises:
            ValueError si qty/price inválidos o por debajo de mínimos.
        """
        side = side.upper()
        if side not in ("BUY", "SELL"):
            raise ValueError("side debe ser BUY o SELL")
        if qty is None or not math.isfinite(qty) or qty <= 0:
            raise ValueError("qty debe ser > 0")
        if price is None or not math.isfinite(price) or price <= 0:
            raise ValueError("price debe ser > 0")

        tif = self._normalize_tif(time_in_force)
        q_adj, p_adj = self._adjust_qty_price(symbol, qty, price)
        if str(q_adj) != str(qty) or str(p_adj) != str(price):
            self._log.info(
                "Ajuste por filtros de instrumento %s: qty %s->%s, price %s->%s",
                symbol,
                qty,
                q_adj,
                price,
                p_adj,
            )

        self._log.info("Placing LIMIT order %s %s qty=%s @ %s (cat=%s)", symbol, side, q_adj, p_adj, self.category)
        req: dict[str, str | int] = {
            "category": self.category,
            "symbol": symbol.upper(),
            "side": "Buy" if side == "BUY" else "Sell",
            "orderType": "Limit",
            "qty": str(q_adj),
            "price": str(p_adj),
            "timeInForce": tif,
        }
        # Añadir positionIdx automáticamente en Hedge (solo linear): BUY→1, SELL→2
        if self.category == "linear" and self.is_hedge_mode(symbol):
            req["positionIdx"] = 1 if side == "BUY" else 2
        resp = self._call(self._http.place_order, **req)
        self._log.debug("Bybit place_order resp: %s", resp)
        # Validación básica de retCode y registro de orden activa
        try:
            rc = resp.get("retCode")
            if rc in (0, "0"):
                result = (resp or {}).get("result") or {}
                order_id = result.get("orderId") or result.get("order_id")
                link_id = result.get("orderLinkId") or result.get("order_link_id")
                if order_id or link_id:
                    self._active_orders[symbol.upper()] = {
                        "symbol": symbol.upper(),
                        "category": self.category,
                        "side": side,
                        "qty": str(q_adj),
                        "price": str(p_adj),
                        "orderId": order_id,
                        "orderLinkId": link_id,
                    }
            else:
                self._log.warning("Bybit retCode=%s retMsg=%s", rc, resp.get("retMsg"))
        except Exception:
            pass
        return resp

    def get_order_status(self, symbol: str, category: str, order_id: str) -> dict:
        return self.find_order(symbol, category, order_id=order_id)

    def find_order(
        self, symbol: str, category: str, *, order_id: str | None = None, link_id: str | None = None
    ) -> dict:
        """Busca primero entre las órdenes recientes, porque el historial puede publicarlas con retraso."""
        name, value = ("orderId", order_id) if order_id else ("orderLinkId", link_id)
        if not value:
            raise ValueError("Falta el identificador de la orden")
        for endpoint in (self._http.get_open_orders, self._http.get_order_history):
            rows = self._call(endpoint, category=category, symbol=symbol, **{name: value})["result"]["list"]
            for row in rows:
                if row.get(name) == value:
                    return row
        return {}

    def get_active_order(self, symbol: str) -> dict | None:
        """Devuelve la última orden activa registrada para el símbolo (si existe)."""
        try:
            return self._active_orders.get(str(symbol or "").upper())
        except Exception:
            return None

    def cancel_active_order(self, symbol: str) -> dict:
        """Cancela la última orden activa registrada para el símbolo (best-effort).

        Usa orderId u orderLinkId guardados. Si cancela con éxito, limpia el registro.
        """
        sym = str(symbol or "").upper()
        current = self._active_orders.get(sym)
        if not current:
            return {"skipped": True, "reason": "no_active_order"}
        req = {
            "category": current.get("category") or self.category,
            "symbol": sym,
        }
        if current.get("orderId"):
            req["orderId"] = current["orderId"]
        elif current.get("orderLinkId"):
            req["orderLinkId"] = current["orderLinkId"]
        else:
            return {"skipped": True, "reason": "missing_ids"}
        try:
            resp = self._call(self._http.cancel_order, **req)
            rc = (resp or {}).get("retCode")
            if rc in (0, "0"):
                # Limpia registro local
                self._active_orders.pop(sym, None)
            else:
                self._log.warning("cancel_active_order retCode=%s retMsg=%s", rc, (resp or {}).get("retMsg"))
            return resp
        except Exception as e:
            self._log.warning("cancel_active_order error: %s", e)
            return {"error": str(e)}

    def _linear_positions(self, **filters) -> list[dict]:
        """Un error de lectura nunca equivale a una posición de tamaño cero."""
        rows = []
        seen_cursors = set()
        while True:
            resp = self._call(self._http.get_positions, category="linear", **filters)
            if resp.get("retCode") not in (0, "0"):
                raise RuntimeError("Bybit no pudo consultar posiciones")
            result = resp["result"]
            if not isinstance(result.get("list"), list):
                raise ValueError("Respuesta de posiciones incompleta")
            for item in result["list"]:
                size = float(item["size"])
                if not math.isfinite(size) or size < 0:
                    raise ValueError("Tamaño de posición inválido")
                if size > 0:
                    if item.get("side") not in ("Buy", "Sell"):
                        raise ValueError("Lado de posición inválido")
                    rows.append(item)
            cursor = result.get("nextPageCursor")
            if not cursor:
                return rows
            if cursor in seen_cursors:
                raise ValueError("Cursor de posiciones repetido")
            seen_cursors.add(cursor)
            filters["cursor"] = cursor

    def list_linear_positions(self) -> list[dict]:
        """Consulta todas las páginas USDT y USDC, incluso sin streams activos."""
        return [item for coin in ("USDT", "USDC") for item in self._linear_positions(settleCoin=coin, limit=200)]

    def has_open_position(self, symbol: str) -> bool:
        return bool(self.get_position(symbol))

    def get_position(self, symbol: str) -> dict | None:
        """Devuelve la posición normalizada, o None cuando Bybit confirma que no hay posición."""
        if self.category != "linear":
            return None
        rows = self._linear_positions(symbol=symbol.upper())
        if not rows:
            return None
        item = rows[0]
        return {
            "symbol": symbol.upper(),
            "side": item["side"].upper(),
            "size": float(item["size"]),
            "avgPrice": float(item.get("avgPrice") or 0),
            "leverage": int(float(item.get("leverage") or 0)) or None,
            "tradeMode": item.get("tradeMode"),
            "sides": {row["side"].upper() for row in rows},
        }

    def is_hedge_mode(self, symbol: str | None = None) -> bool:
        """Incluye piernas vacías y evita reutilizar el modo tras un cambio en Bybit."""
        if self.category != "linear":
            return False
        if not symbol:
            items = self.list_linear_positions()
        else:
            response = self._call(self._http.get_positions, category="linear", symbol=symbol.upper())
            if response.get("retCode") not in (0, "0"):
                raise RuntimeError("No se pudo determinar el modo de posición")
            items = response["result"]["list"]
        return any(int(item.get("positionIdx") or 0) in (1, 2) for item in items)

    def get_positions_map(self, symbol: str) -> dict:
        """Retorna {'long': {..}|None, 'short': {..}|None, 'raw': [..]} para linear.
        Cada leg contiene: {positionIdx, side(BUY/SELL), size, avgPrice}.
        """
        out = {"long": None, "short": None, "raw": []}
        if str(self.category).lower() != "linear":
            return out
        items = self._linear_positions(symbol=symbol.upper())
        out["raw"] = items
        for it in items:
            try:
                sz = float(it.get("size") or it.get("positionQty") or it.get("qty") or 0)
            except Exception:
                sz = 0.0
            if sz <= 0:
                continue
            side_raw = str(it.get("side") or it.get("positionSide") or "").lower()
            side = "BUY" if side_raw.startswith("buy") or side_raw.startswith("long") else "SELL"
            avg = 0.0
            with contextlib.suppress(Exception):
                avg = float(it.get("avgPrice") or it.get("entryPrice") or it.get("avgEntryPrice") or 0)
            pid = int(it.get("positionIdx") or it.get("position_index") or 0)
            leg = {"positionIdx": pid, "side": side, "size": float(sz), "avgPrice": avg}
            # Bybit envía una cadena vacía si no hay precio de liquidación o stop.
            leg.update({key: float(it.get(key) or 0) for key in ("liqPrice", "stopLoss")})
            if side == "BUY":
                out["long"] = leg
            else:
                out["short"] = leg
        return out

    def place_reduce_only_order(
        self, symbol: str, side: str, qty: float, price: float, time_in_force: str = "GTC"
    ) -> dict:
        """Crea una orden LIMIT reduce-only para cerrar/reducir posición (solo linear)."""
        if str(self.category).lower() != "linear":
            raise ValueError("reduceOnly solo aplica a category=linear")
        side = side.upper()
        if side not in ("BUY", "SELL"):
            raise ValueError("side debe ser BUY o SELL")
        if qty is None or not math.isfinite(qty) or qty <= 0:
            raise ValueError("qty debe ser > 0")
        if price is None or not math.isfinite(price) or price <= 0:
            raise ValueError("price debe ser > 0")
        tif = self._normalize_tif(time_in_force)
        q_adj, p_adj = self._adjust_qty_price(symbol, qty, price)
        self._log.info("Placing REDUCE-ONLY %s %s qty=%s @ %s", symbol, side, q_adj, p_adj)
        req = {
            "category": "linear",
            "symbol": symbol.upper(),
            "side": "Buy" if side == "BUY" else "Sell",
            "orderType": "Limit",
            "qty": str(q_adj),
            "price": str(p_adj),
            "timeInForce": tif,
            "reduceOnly": True,
        }
        # Añadir positionIdx cuando estamos en Hedge: BUY cierra short (idx=2), SELL cierra long (idx=1)
        if self.is_hedge_mode(symbol):
            req["positionIdx"] = 2 if side == "BUY" else 1
        resp = self._call(self._http.place_order, **req)
        self._log.debug("Bybit reduceOnly place_order resp: %s", resp)
        return resp

    def has_pending_order(self, symbol: str) -> bool:
        """Devuelve True si hay órdenes abiertas/pendientes para el símbolo.

        Consulta el API (v5 get_open_orders). Si no hay órdenes, limpia la caché local.
        """
        try:
            sym = str(symbol or "").upper()
            # Consulta remota autoritativa
            resp = self._call(self._http.get_open_orders, category=self.category, symbol=sym)
            result = (resp or {}).get("result") or {}
            items = result.get("list") or []
            has_any = bool(items)
            if not has_any:
                # Si no hay órdenes abiertas, limpiar caché local si quedara rastro
                self._active_orders.pop(sym, None)
            return has_any
        except Exception as e:
            self._log.warning("has_pending_order error: %s", e)
            # En caso de error, usar caché como última referencia (best-effort)
            return str(symbol or "").upper() in self._active_orders

    def set_leverage(self, symbol: str, leverage: int) -> dict:
        """Solicita el mismo apalancamiento en las dos direcciones del contrato lineal."""
        if self.category != "linear" or not 1 <= int(leverage) <= 125:
            raise ValueError("Apalancamiento o mercado inválido")
        value = str(int(leverage))
        try:
            response = self._call(
                self._http.set_leverage,
                category="linear",
                symbol=symbol.upper(),
                buyLeverage=value,
                sellLeverage=value,
            )
        except InvalidRequestError as exc:
            if str(exc.status_code) == "110043":
                return {"ok": True, "note": "leverage_not_modified"}
            raise
        if str(response.get("retCode")) not in {"0", "110043"}:
            raise RuntimeError("Bybit rechazó el apalancamiento")
        return response

    def set_isolated(self, symbol: str, leverage: int | None = None) -> dict:
        return self.switch_margin_mode(symbol, "isolated", leverage)

    def set_cross(self, symbol: str, leverage: int | None = None) -> dict:
        return self.switch_margin_mode(symbol, "cross", leverage)

    def switch_margin_mode(self, symbol: str, mode: str, leverage: int | None = None) -> dict:
        """Un cambio de símbolo nunca debe convertirse en un cambio de toda la cuenta."""
        if self.category != "linear" or mode not in {"isolated", "cross"}:
            raise ValueError("Modo de margen o mercado inválido")
        if self.margin_switch_scope() != "symbol":
            raise RuntimeError("La cuenta requiere un cambio explícito de margen global")
        if leverage is None or not 1 <= int(leverage) <= 125:
            raise ValueError("El cambio por símbolo requiere apalancamiento")
        response = self._call(
            self._http.switch_margin_mode,
            category="linear",
            symbol=symbol.upper(),
            tradeMode=int(mode == "isolated"),
            buyLeverage=str(int(leverage)),
            sellLeverage=str(int(leverage)),
        )
        if str(response.get("retCode")) != "0":
            raise RuntimeError("Bybit rechazó el margen del símbolo")
        return response

    def list_open_orders(self, symbol: str | None = None) -> list[dict]:
        """Lista órdenes abiertas para la categoría actual. Si `symbol` es None, retorna todas (si el API lo permite).
        Estructura: lista de dicts crudos tal como los entrega Bybit v5 (result.list).
        """
        try:
            sym = str(symbol or "").upper() if symbol else None
            kwargs = {"category": self.category}
            if sym:
                kwargs["symbol"] = sym
            resp = self._call(self._http.get_open_orders, **kwargs)
            result = (resp or {}).get("result") or {}
            return result.get("list") or []
        except Exception as e:
            self._log.warning("list_open_orders error: %s", e)
            return []

    def cancel_all_orders(self, symbol: str) -> dict:
        """Cancela todas las órdenes abiertas para el símbolo en la categoría actual.
        Retorna resumen con cantidad cancelada y últimas respuestas.
        """
        sym = str(symbol or "").upper()
        try:
            resp = self._call(self._http.get_open_orders, category=self.category, symbol=sym)
            result = (resp or {}).get("result") or {}
            items = result.get("list") or []
        except Exception as e:
            self._log.warning("cancel_all_orders: get_open_orders error: %s", e)
            items = []
        cancelled = 0
        last = None
        for it in items or []:
            req = {"category": self.category, "symbol": sym}
            oid = it.get("orderId") or it.get("order_id")
            olid = it.get("orderLinkId") or it.get("order_link_id")
            if oid:
                req["orderId"] = oid
            elif olid:
                req["orderLinkId"] = olid
            else:
                continue
            try:
                r = self._call(self._http.cancel_order, **req)
                last = r
                rc = (r or {}).get("retCode")
                if rc in (0, "0"):
                    cancelled += 1
            except Exception as e:
                self._log.info("cancel_all_orders: error cancelando orden %s/%s: %s", oid, olid, e)
                continue
        # limpiar caché local si no quedan
        if cancelled > 0:
            with contextlib.suppress(Exception):
                self._active_orders.pop(sym, None)
        return {"symbol": sym, "cancelled": cancelled, "last": last}

    # ======== SPOT helpers ========
    def _parse_base_asset(self, symbol: str) -> str:
        """Extrae la divisa base del par spot indicado."""
        sym = str(symbol or "").upper()
        for q in ("USDT", "USDC", "USD", "BTC", "ETH", "EUR", "TRY"):
            if sym.endswith(q):
                return sym[: -len(q)]
        # fallback: assume first half up to 'U' if contains USDT-like; else sym as-is
        return sym.rstrip()

    @staticmethod
    def _spot_available(coin: dict) -> float:
        """Estimación conservadora en UTA, sin usar availableToWithdraw (obsoleto)."""
        for key in ("free", "availableBalance"):
            if coin.get(key) not in (None, ""):
                return max(0.0, float(coin[key]))
        balance = Decimal(str(coin.get("walletBalance") or 0))
        for key in ("locked", "spotBorrow", "bonus"):
            balance -= Decimal(str(coin.get(key) or 0))
        return max(0.0, float(balance))

    def _base_coin(self, symbol: str) -> dict:
        base = self._parse_base_asset(symbol)
        coins = self._call(self._http.get_wallet_balance, accountType="UNIFIED", coin=base)["result"]["list"][0]["coin"]
        return next((c for c in coins if c["coin"] == base), {})

    def get_spot_available_base(self, symbol: str) -> float:
        return self._spot_available(self._base_coin(symbol))

    def is_flat(self, symbol: str, side: str, qty: float) -> bool:
        """Confirma que ya no queda inventario de esa posición, sin contar el saldo retenido por otra orden."""
        if self.category == "linear":
            held = self.get_position(symbol)
            return held is None or side.upper() not in held["sides"]
        lot = self._get_instrument_info(symbol, category="spot", closing=True)["lotSizeFilter"]
        owned = float(self._base_coin(symbol).get("walletBalance") or 0)
        try:
            self.market_quantity(lot, min(qty, owned))
        except ValueError:
            return True
        return False

    def still_held(self, symbol: str, side: str, qty: float) -> float:
        """Cuánto queda en la cuenta de una cantidad propia. Lo que añada el usuario no cuenta."""
        if self.category == "linear":
            leg = self.get_positions_map(symbol)["long" if side.upper() == "BUY" else "short"]
            return min(qty, leg["size"]) if leg else 0.0
        lot = self._get_instrument_info(symbol, category="spot", closing=True)["lotSizeFilter"]
        owned = float(self._base_coin(symbol).get("walletBalance") or 0)
        return float(self._floor_to_step(min(qty, owned), lot.get("basePrecision") or lot.get("qtyStep") or 0))

    def get_reductions(self, symbol: str, side: str, entry_id: str | None = None, pages: int = 5) -> list[dict]:
        """Ejecuciones de signo contrario a la entrada y posteriores a ella, desde la más reciente."""
        against = "Sell" if side.upper() == "BUY" else "Buy"
        params: dict[str, Any] = {"category": self.category, "symbol": symbol.upper(), "limit": 100}
        rows = []
        for _ in range(pages):
            response = self._call(self._http.get_executions, **params)
            if response.get("retCode") not in (0, "0"):
                raise RuntimeError("Bybit no pudo consultar las ejecuciones")
            result = response["result"]
            for row in result["list"]:
                # Bybit ordena de la más nueva a la más antigua. Antes de la entrada no hay nada que buscar.
                if entry_id and row.get("orderId") == entry_id:
                    return rows
                if row.get("side") == against:
                    rows.append(row)
            if not result.get("nextPageCursor"):
                break
            params["cursor"] = result["nextPageCursor"]
        return rows

    def protect_position(
        self, symbol: str, side: str, stop: float, margin: float, current: float | None = None
    ) -> float | None:
        """Coloca o mueve el stop de la posición en Bybit, más lejos que `stop`. None si no hay posición.

        `current` es el precio que dejó el bot la última vez. Si hay otro más ajustado, lo puso el usuario y se respeta.
        """
        if self.category != "linear":
            raise ValueError("El stop de protección solo aplica a category=linear")
        if not math.isfinite(stop) or stop <= 0 or not 0 < margin < 1:
            raise ValueError("Stop o margen no válido")
        sym, long = symbol.upper(), side.upper() == "BUY"
        sign = 1 if long else -1
        leg = self.get_positions_map(sym)["long" if long else "short"]
        if not leg:
            return None
        level = stop * (1 - sign * margin)
        liquidation = leg["liqPrice"]
        if liquidation > 0 and (stop - liquidation) * sign > 0:
            # Más allá de la liquidación no protegería nada.
            middle = (stop + liquidation) / 2
            level = max(level, middle) if long else min(level, middle)
        tick = (self._get_instrument_info(sym, closing=True).get("priceFilter") or {}).get("tickSize") or 0
        price = self._floor_to_step(level, tick) if long else self._ceil_to_step(level, tick)
        if price <= 0:
            raise ValueError("Stop nulo después de redondear")
        held = leg["stopLoss"]
        if current is not None and held > 0 and not math.isclose(held, current) and (held - float(price)) * sign >= 0:
            return current
        try:
            self._call(
                self._http.set_trading_stop,
                category="linear",
                symbol=sym,
                positionIdx=leg["positionIdx"],
                tpslMode="Full",
                stopLoss=format(price, "f"),
                slTriggerBy="MarkPrice",
                slOrderType="Market",
            )
        except InvalidRequestError as exc:
            # 34040 indica que el stop ya tenía ese valor, por ejemplo tras una respuesta perdida.
            if str(exc.status_code) != "34040":
                raise
        return float(price)

    def place_spot_market_sell(self, symbol: str, qty: float) -> dict | None:
        """Vende solo la cantidad pedida y disponible. None si el saldo libre ya no alcanza el mínimo."""
        with _before_sending():
            lot = self._get_instrument_info(symbol, category="spot", closing=True)["lotSizeFilter"]
            self.market_quantity(lot, qty)
            available = self.get_spot_available_base(symbol)
        try:
            adjusted = self.market_quantity(lot, min(qty, available))
        except ValueError:
            return None
        return self._submit(
            category="spot",
            symbol=symbol.upper(),
            side="Sell",
            orderType="Market",
            qty=format(adjusted, "f"),
            marketUnit="baseCoin",
            orderLinkId=uuid4().hex,
        )

    def place_reduce_only_market(self, symbol: str, side: str, qty: float) -> dict | None:
        """Reduce únicamente la pierna correspondiente y como máximo la cantidad pedida."""
        if self.category != "linear":
            raise ValueError("reduceOnly solo aplica a category=linear")
        side = str(side).upper()
        if side not in {"BUY", "SELL"} or not math.isfinite(qty) or qty <= 0:
            raise ValueError("Dirección o cantidad no válida")
        sym = symbol.upper()
        with _before_sending():
            lot = self._get_instrument_info(sym, closing=True)["lotSizeFilter"]
        cap = float(lot.get("maxMktOrderQty") or lot.get("maxOrderQty") or qty)
        for attempt in range(2):
            with _before_sending():
                leg = self.get_positions_map(sym)["short" if side == "BUY" else "long"]
            if not leg:
                return None
            try:
                amount = self.market_quantity(lot, min(qty, leg["size"], cap))
            except ValueError:
                return None
            req = {
                "category": "linear",
                "symbol": sym,
                "side": side.title(),
                "orderType": "Market",
                "qty": format(amount, "f"),
                "reduceOnly": True,
                "orderLinkId": uuid4().hex,
            }
            if leg["positionIdx"] in (1, 2):
                req["positionIdx"] = leg["positionIdx"]
            try:
                return self._submit(**req)
            except InvalidRequestError as exc:
                # Bybit rechazó explícitamente la reducción. Releer la pierna una vez.
                if attempt or exc.status_code != 110017:
                    raise
        return None

    def get_wallet_overview(self) -> dict:
        """Solo se habilita el cliente si se pudo consultar la cuenta unificada."""
        response = self._call(self._http.get_wallet_balance, accountType="UNIFIED")
        if response.get("retCode") not in (0, "0"):
            raise RuntimeError("No se pudo consultar el saldo unificado")
        account = response["result"]["list"][0]
        total = float(account.get("totalEquity") or account.get("totalWalletBalance") or 0)
        available = float(account.get("totalAvailableBalance") or 0)
        if not math.isfinite(total) or not math.isfinite(available):
            raise ValueError("Saldo inválido")
        return {"accountType": "UNIFIED", "total": total, "available": available}

    def get_account_profile(self) -> dict:
        """Lee el tipo y el margen real de la cuenta sin inferirlos ante errores de red."""
        response = self._call(
            self._http.get_account_info,
        )
        if response.get("retCode") not in (0, "0"):
            raise RuntimeError("Bybit no pudo consultar el tipo de cuenta")
        result = response.get("result") or {}
        labels = {1: "Classic", 3: "UTA1.0", 4: "UTA1.0 Pro", 5: "UTA2.0", 6: "UTA2.0 Pro"}
        try:
            status = int(result["unifiedMarginStatus"])
            label = labels[status]
        except (KeyError, ValueError, TypeError):
            raise RuntimeError("Tipo de cuenta de Bybit desconocido") from None
        return {
            "unifiedMarginStatus": status,
            "account_label": label,
            "is_unified": status in (3, 4, 5, 6),
            "is_uta2": status in (5, 6),
            "marginMode": result.get("marginMode"),
            "spotHedgingStatus": result.get("spotHedgingStatus"),
            "raw": response,
        }

    def margin_switch_scope(self, profile: dict | None = None) -> str:
        """Los contratos lineales de UTA 1.0 y 2.0 comparten el modo de cuenta."""
        if profile is None:
            profile = self.get_account_profile()
        if profile.get("is_unified") is True:
            return "account"
        if profile.get("unifiedMarginStatus") == 1:
            return "symbol"
        raise RuntimeError("No se pudo determinar el alcance del margen")

    def set_account_margin_mode(self, target: str) -> dict:
        """Solicita un cambio explícito de margen para toda la cuenta unificada."""
        # Normalizar destino
        t = str(target or "").strip().upper()
        # Aceptar alias comunes
        if t in {"REGULAR", "REGULAR_MARGIN", "CROSS", "CROSS_MARGIN"}:
            t = "REGULAR_MARGIN"
        elif t in {"ISOLATED", "ISOLATED_MARGIN"}:
            t = "ISOLATED_MARGIN"
        elif t in {"PORTFOLIO", "PORTFOLIO_MARGIN", "PM"}:
            t = "PORTFOLIO_MARGIN"
        else:
            raise ValueError("target inválido: use ISOLATED_MARGIN | REGULAR_MARGIN | PORTFOLIO_MARGIN")

        response = self._call(self._http.set_margin_mode, setMarginMode=t)
        if response.get("retCode") not in (0, "0") or (response.get("result") or {}).get("reasons") != []:
            raise RuntimeError("Bybit no confirmó el cambio de margen")
        return response

    def get_trade_history(self, category: str, limit: int, *, closed: bool = False) -> list[dict]:
        """Consulta las ejecuciones recientes o el PnL cerrado de contratos lineales."""
        if category not in {"linear", "spot"} or (closed and category != "linear"):
            raise ValueError("Categoría inválida para el historial")
        endpoint = self._http.get_closed_pnl if closed else self._http.get_executions
        response = self._call(endpoint, category=category, limit=max(1, min(int(limit), 100)))
        if response.get("retCode") not in (0, "0"):
            raise RuntimeError("Bybit no pudo consultar el historial")
        return response["result"]["list"]

    def get_funding_fees(self, symbol: str, start_ms: int, end_ms: int) -> dict:
        """Suma funding cobrado (+) o pagado (-) en ventanas de siete días de la cuenta UTA."""
        sym = symbol.upper()
        items = []
        if self.category != "linear":
            return {"symbol": sym, "total": 0.0, "items": []}
        if start_ms < 0 or end_ms < start_ms:
            raise ValueError("Rango temporal inválido para funding")
        start = start_ms
        while start <= end_ms:
            end = min(start + 7 * 86_400_000 - 1, end_ms)
            params = dict(category="linear", startTime=start, endTime=end, limit=50, type="SETTLEMENT")
            cursors = set()
            while True:
                response = self._call(self._http.get_transaction_log, **params)
                if response.get("retCode") not in (0, "0"):
                    raise RuntimeError("Bybit no pudo consultar el funding")
                result = response["result"]
                for row in result["list"]:
                    if row.get("symbol") != sym or row.get("funding") in (None, ""):
                        continue
                    # cashFlow en un settlement USDC puede incluir PnL de sesión.
                    value = float(row["funding"])
                    timestamp = int(row["transactionTime"])
                    if start <= timestamp <= end and math.isfinite(value):
                        items.append({"ts": timestamp, "amount": value})
                cursor = result.get("nextPageCursor")
                if not cursor:
                    break
                if cursor in cursors:
                    raise ValueError("Cursor de funding repetido")
                cursors.add(cursor)
                params["cursor"] = cursor
            start = end + 1
        return {"symbol": sym, "total": math.fsum(item["amount"] for item in items), "items": items}

    def close_all_positions_market(self, symbol: str) -> dict:
        """Interfaz anterior respaldada por el mismo cierre verificado que Telegram."""
        result = self.flatten_position(symbol)
        if result.get("skipped"):
            return result
        legs = [
            {
                "src_side": "BUY" if action["side"] == "SELL" else "SELL",
                "qty": action["qty"],
                "close_side": action["side"],
                "resp": action["resp"],
                "sweep": action["retry"],
            }
            for action in result["actions"]
        ]
        return {
            **result,
            "legs": legs,
            "sweeps": result["retries"],
            "closed": len({leg["src_side"] for leg in legs}) if result["remaining"] == 0 else 0,
        }

    def place_market_order(self, symbol: str, side: str, qty: float, *, quote_amount: Decimal | None = None) -> dict:
        """Crea una orden MARKET (apertura) respetando los pasos de cantidad por instrumento.

        - Para category=linear: usa qty en contratos/coin, ajustada a qtyStep/stepSize.
        - Las compras spot contra USDT requieren el presupuesto en moneda cotizada.
        - Las ventas usan la cantidad base, sin el mínimo de compra.
        """
        side_u = str(side or "").upper()
        if side_u not in ("BUY", "SELL"):
            raise ValueError("side debe ser BUY o SELL")
        if qty is None or not math.isfinite(qty) or qty <= 0:
            raise ValueError("qty debe ser > 0")

        cat = str(self.category).lower()
        sym = str(symbol or "").upper()
        buy_usdt = side_u == "BUY" and is_spot_usdt(cat, sym)
        if buy_usdt != (quote_amount is not None):
            raise ValueError("El presupuesto en USDT solo corresponde a una compra spot contra USDT")

        with _before_sending():
            lot = self._get_instrument_info(sym)["lotSizeFilter"]
        q_out = self.market_quantity(lot, qty)

        if cat == "linear":
            req: dict[str, str | int] = {
                "category": "linear",
                "symbol": sym,
                "side": "Buy" if side_u == "BUY" else "Sell",
                "orderType": "Market",
                "orderLinkId": uuid4().hex,
                "qty": format(q_out, "f"),
            }
            # Añadir positionIdx en Hedge: BUY→1, SELL→2
            with _before_sending():
                hedge = self.is_hedge_mode(sym)
            if hedge:
                req["positionIdx"] = 1 if side_u == "BUY" else 2
            self._log.info(
                "Placing LINEAR MARKET %s %s qty=%s%s",
                sym,
                side_u,
                req["qty"],
                f" pid={req.get('positionIdx')}" if "positionIdx" in req else "",
            )
            resp = self._submit(**req)
            self._log.debug("Bybit place_order MARKET resp: %s", resp)
            return resp
        elif cat == "spot":
            if quote_amount is not None:
                # Fijar exactamente el gasto pedido evita bajar de 10 USDT al
                # redondear las unidades de BTC o al cambiar el precio de referencia.
                q_out = entry_usdt(quote_amount, lot)
            req = {
                "category": "spot",
                "symbol": sym,
                "side": "Buy" if side_u == "BUY" else "Sell",
                "orderType": "Market",
                "orderLinkId": uuid4().hex,
                "qty": format(q_out, "f"),
                "marketUnit": "quoteCoin" if buy_usdt else "baseCoin",
                "isLeverage": 0,
            }
            self._log.info("Placing SPOT MARKET %s %s qty=%s (%s)", sym, side_u, req["qty"], req["marketUnit"])
            resp = self._submit(**req)
            self._log.debug("SPOT MARKET place_order resp: %s", resp)
            return resp
        else:
            # Otras categorías (inverse, option, etc.) no soportadas explícitamente
            raise ValueError(f"category no soportada para MARKET: {self.category}")

    def get_unified_balances(self) -> list[dict]:
        """Lista balances por moneda desde cuenta UNIFIED.

        Retorna lista de dicts: [{coin, available, total, raw}] solo con available>0.
        """
        try:
            resp = self._call(self._http.get_wallet_balance, accountType="UNIFIED")
            result = (resp or {}).get("result") or {}
            list_items = result.get("list") or []
            if not list_items:
                return []
            item = list_items[0] or {}
            coins = item.get("coin") or []
        except Exception as e:
            self._log.info("get_unified_balances error: %s", e)
            return []
        out: list[dict] = []
        for c in coins or []:
            try:
                coin = str(c.get("coin") or "").upper()
            except Exception:
                coin = c.get("coin")
            avail = self._spot_available(c)
            if not avail or avail <= 0:
                continue
            total = None
            for k in ("walletBalance", "equity", "total"):
                v = c.get(k)
                if v is not None:
                    try:
                        total = float(v)
                        break
                    except Exception:
                        continue
            out.append({"coin": coin, "available": float(avail or 0.0), "total": float(total or 0.0), "raw": c})
        try:
            out.sort(key=lambda x: x.get("available", 0.0), reverse=True)
        except Exception:
            pass
        return out

    def flatten_position(self, symbol: str, max_retries: int = 8, poll: float = 0.25) -> dict:
        """Cierra la posición LINEAR por completo usando órdenes MARKET reduceOnly hasta quedar en 0.

        - No cancela órdenes ajenas ni amplía la cantidad al redondear.
        - Lee el tamaño real en Bybit en cada iteración.
        - Repite hasta que el tamaño sea 0 o se agoten los reintentos.
        - Devuelve un resumen con acciones y tamaño remanente final.
        """
        if str(self.category).lower() != "linear":
            return {"skipped": True, "reason": "not linear", "symbol": str(symbol or "").upper()}
        sym = str(symbol or "").upper()
        actions: list[dict] = []
        retries = 0
        while True:
            rows = self._linear_positions(symbol=sym)
            remaining = sum(float(item["size"]) for item in rows)
            if not remaining or retries >= max_retries:
                break
            retries += 1
            sent = False
            for item in rows:
                side = "SELL" if item["side"] == "Buy" else "BUY"
                qty = float(item["size"])
                result = self.place_reduce_only_market(sym, side, qty)
                if result and result.get("retCode") in (0, "0"):
                    sent = True
                    actions.append({"side": side, "qty": qty, "resp": result, "retry": retries})
            if not sent:
                break
            time.sleep(poll)
        return {"symbol": sym, "actions": actions, "retries": retries, "remaining": float(remaining)}
