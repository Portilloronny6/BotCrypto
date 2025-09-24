import logging
import contextlib
import time
from decimal import Decimal, ROUND_DOWN, ROUND_UP, getcontext

from pybit.unified_trading import HTTP
from pybit.exceptions import InvalidRequestError


class BybitTrader:
    """Wrapper mínimo sobre pybit HTTP (Unified Trading v5) para órdenes y utilidades.

    - Permite category genérico ("spot" | "linear").
    - place_limit_order para BUY/SELL (siempre LIMIT).
    - get_wallet_overview para mostrar balance disponible/total en USDT.
    - set_leverage (solo futuros lineales).
    - set_isolated (solo futuros lineales, mejor esfuerzo).
    - get_position (solo lineal): obtiene lado/tamaño/margen de la posición.
    - place_reduce_only_order (solo lineal): para cerrar/reducir posiciones.
    - switch_margin_mode (isolated|cross) y set_cross helper.
    - get_account_profile(): obtiene tipo de cuenta y modo de margen actual (v5/account/info).
    - margin_switch_scope(): indica si el cambio es por cuenta (UTA2.0) o por símbolo (Classic/UTA1.0).
    - cancel_all_orders(symbol): cancela todas las órdenes abiertas del símbolo.
    - place_reduce_only_market: cierre inmediato de posición con orden de mercado.
    - place_spot_market_sell: venta a mercado en Spot con qty en moneda base.
    - get_spot_available_base: consulta balance disponible de la moneda base del par Spot.
    """

    def __init__(self, api_key: str, api_secret: str, testnet: bool = False, category: str = "linear"):
        """Crea el cliente HTTP y caches auxiliares para operar en Bybit."""
        self.category = category
        # El cliente HTTP de pybit es síncrono
        self._http = HTTP(api_key=api_key, api_secret=api_secret, testnet=testnet)
        self._log = logging.getLogger("BybitTrader")
        # Configurar precisión decimal razonable
        getcontext().prec = 28
        # Cache de instrumentos por (category, symbol)
        self._instrument_cache: dict[tuple[str, str], dict] = {}
        # Registro simple de última orden activa por símbolo
        self._active_orders: dict[str, dict] = {}
        # Cache local de apalancamiento por símbolo (por instancia/usuario)
        self._lev_cache: dict[str, int] = {}
        # Flag para evitar reintentos de cambio de margen si la cuenta es UNIFIED (ErrCode 100028)
        self._margin_switch_supported: bool = True
        self._margin_switch_forbidden_logged: bool = False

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

    def _get_instrument_info(self, symbol: str) -> dict:
        """Obtiene y cachea la información del instrumento desde Bybit."""
        sym = str(symbol or "").upper()
        key = (str(self.category).lower(), sym)
        if key in self._instrument_cache:
            return self._instrument_cache[key]
        resp = self._http.get_instruments_info(category=self.category, symbol=sym)
        result = (resp or {}).get("result") or {}
        items = result.get("list") or []
        if not items:
            raise ValueError(f"No instruments-info for {sym} ({self.category})")
        inst = items[0] or {}
        self._instrument_cache[key] = inst
        return inst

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
        max_qty = lot.get("maxOrderQty") or lot.get("maxQty")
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
        if min_amt:
            try:
                min_amt_d = Decimal(str(min_amt))
                notional = adj_qty * adj_price
                if notional < min_amt_d:
                    # Comportamiento consistente con qty mínima: lanzamos error
                    raise ValueError(
                        f"notional {format(notional, 'f')} < mínimo {min_amt}. "
                        f"qty_step={qty_step}, tick={tick}"
                    )
            except Exception:
                pass

        # Forzar representación con la máxima cantidad de decimales permitida
        q_out = adj_qty
        p_out = adj_price
        if qty_step not in (None, "", "0"):
            q_out = self._quantize_to_step(adj_qty, qty_step, ROUND_DOWN)
        if tick not in (None, "", "0"):
            p_out = self._quantize_to_step(adj_price, tick, ROUND_DOWN)

        return (format(q_out, 'f'), format(p_out, 'f'))

    @staticmethod
    def _count_decimals(value: str | float | Decimal) -> int:
        """Cuenta los decimales significativos de un valor numérico."""
        try:
            d = Decimal(str(value))
            exp = d.as_tuple().exponent
            return int(-exp) if exp < 0 else 0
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
        }

    def get_symbol_precisions(self, symbol: str) -> dict:
        """Calcula decimales máximos permitidos a partir de qtyStep/basePrecision y tickSize/priceScale.

        Retorna: {qtyStep, qty_decimals, tickSize, price_decimals}
        """
        inst = self._get_instrument_info(symbol)
        lot = (inst.get("lotSizeFilter") or {})
        pricef = (inst.get("priceFilter") or {})
        qty_step = lot.get("qtyStep") or lot.get("stepSize") or lot.get("basePrecision") or "0"
        tick = pricef.get("tickSize") or "0"
        if tick in (None, "", "0"):
            # Fallback a priceScale si está disponible (frecuente en LINEAR)
            ps = inst.get("priceScale")
            try:
                ps_i = int(str(ps))
                if ps_i > 0:
                    tick = format(Decimal(1).scaleb(-ps_i), 'f')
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
        if qty is None or qty <= 0:
            raise ValueError("qty debe ser > 0")
        if price is None or price <= 0:
            raise ValueError("price debe ser > 0")

        tif = self._normalize_tif(time_in_force)
        q_adj, p_adj = self._adjust_qty_price(symbol, qty, price)
        if str(q_adj) != str(qty) or str(p_adj) != str(price):
            self._log.info(
                "Ajuste por filtros de instrumento %s: qty %s->%s, price %s->%s",
                symbol, qty, q_adj, price, p_adj,
            )

        self._log.info("Placing LIMIT order %s %s qty=%s @ %s (cat=%s)", symbol, side, q_adj, p_adj, self.category)
        req = {
            "category": self.category,
            "symbol": symbol.upper(),
            "side": "Buy" if side == "BUY" else "Sell",
            "orderType": "Limit",
            "qty": str(q_adj),
            "price": str(p_adj),
            "timeInForce": tif,
        }
        # Añadir positionIdx automáticamente en Hedge (solo linear): BUY→1, SELL→2
        try:
            if str(self.category).lower() == "linear" and self.is_hedge_mode(symbol):
                req["positionIdx"] = 1 if side == "BUY" else 2
        except Exception:
            pass
        resp = self._http.place_order(**req)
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
            resp = self._http.cancel_order(**req)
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

    def has_open_position(self, symbol: str) -> bool:
        """Devuelve True si existe posición abierta para el símbolo (solo linear)."""
        try:
            if str(self.category).lower() != "linear":
                return False
            sym = str(symbol or "").upper()
            resp = self._http.get_positions(category="linear", symbol=sym)
            result = (resp or {}).get("result") or {}
            items = result.get("list") or []
            for it in items or []:
                size_str = it.get("size") or it.get("positionQty") or it.get("qty")
                try:
                    if size_str is None:
                        continue
                    if float(size_str) > 0:
                        return True
                except Exception:
                    continue
            return False
        except Exception as e:
            self._log.warning("has_open_position error: %s", e)
            return False

    def get_position(self, symbol: str) -> dict | None:
        """Devuelve información básica de la posición lineal actual para el símbolo.

        Retorna dict con claves: {side: "BUY"|"SELL", size: float, avgPrice: float,
        leverage: int|None, tradeMode: int|None} o None si no hay posición.
        """
        try:
            if str(self.category).lower() != "linear":
                return None
            sym = str(symbol or "").upper()
            resp = self._http.get_positions(category="linear", symbol=sym)
            result = (resp or {}).get("result") or {}
            items = result.get("list") or []
            for it in items or []:
                size_str = it.get("size") or it.get("positionQty") or it.get("qty")
                try:
                    sz = float(size_str or 0)
                except Exception:
                    sz = 0.0
                if sz and sz > 0:
                    side_raw = (it.get("side") or it.get("positionSide") or "").strip()
                    side = "BUY" if str(side_raw).lower().startswith("buy") or str(side_raw).lower().startswith(
                        "long") else "SELL"
                    avg = 0.0
                    with contextlib.suppress(Exception):
                        avg = float(it.get("avgPrice") or it.get("entryPrice") or it.get("avgEntryPrice") or 0)
                    lev = None
                    with contextlib.suppress(Exception):
                        lev = int(float(it.get("leverage") or 0)) or None
                    tmode = None
                    with contextlib.suppress(Exception):
                        tmode = int(it.get("tradeMode")) if it.get("tradeMode") is not None else None
                    return {"symbol": sym, "side": side, "size": sz, "avgPrice": avg, "leverage": lev,
                            "tradeMode": tmode}
            return None
        except Exception as e:
            self._log.warning("get_position error: %s", e)
            return None

    def is_hedge_mode(self, symbol: str | None = None) -> bool:
        """Inferir si el símbolo/cuenta opera en modo Hedge (dos piernas) usando positions v5.

        Devuelve True si encontramos positionIdx 1 o 2 en las posiciones del símbolo indicado.
        Cachea el resultado por símbolo para evitar llamadas repetidas.
        """
        try:
            if str(self.category).lower() != "linear":
                return False
            sym = str(symbol or "").upper() if symbol else None
            cache_key = f"hedge::{sym or '*'}"
            self._cache_flags = getattr(self, "_cache_flags", {})
            hit = self._cache_flags.get(cache_key)
            if isinstance(hit, bool):
                return hit
            if sym:
                resp = self._http.get_positions(category="linear", symbol=sym)
            else:
                resp = self._http.get_positions(category="linear")
            items = ((resp or {}).get("result") or {}).get("list") or []
            hedge = False
            for it in items:
                with contextlib.suppress(Exception):
                    pid = int(it.get("positionIdx") or it.get("position_index") or 0)
                    if pid in (1, 2):
                        hedge = True
                        break
            self._cache_flags[cache_key] = hedge
            return hedge
        except Exception:
            return False

    def get_positions_map(self, symbol: str) -> dict:
        """Retorna {'long': {..}|None, 'short': {..}|None, 'raw': [..]} para linear.
        Cada leg contiene: {positionIdx, side(BUY/SELL), size, avgPrice}.
        """
        out = {"long": None, "short": None, "raw": []}
        if str(self.category).lower() != "linear":
            return out
        sym = str(symbol or "").upper()
        try:
            resp = self._http.get_positions(category="linear", symbol=sym)
            items = ((resp or {}).get("result") or {}).get("list") or []
        except Exception:
            items = []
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
            with contextlib.suppress(Exception):
                pid = int(it.get("positionIdx") or it.get("position_index") or 0)
            leg = {"positionIdx": pid, "side": side, "size": float(sz), "avgPrice": avg}
            if side == "BUY":
                out["long"] = leg
            else:
                out["short"] = leg
        return out

    def place_reduce_only_order(self, symbol: str, side: str, qty: float, price: float,
                                time_in_force: str = "GTC") -> dict:
        """Crea una orden LIMIT reduce-only para cerrar/reducir posición (solo linear)."""
        if str(self.category).lower() != "linear":
            raise ValueError("reduceOnly solo aplica a category=linear")
        side = side.upper()
        if side not in ("BUY", "SELL"):
            raise ValueError("side debe ser BUY o SELL")
        if qty is None or qty <= 0:
            raise ValueError("qty debe ser > 0")
        if price is None or price <= 0:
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
        try:
            if self.is_hedge_mode(symbol):
                # Para reduceOnly, el side es el de la orden, que es opuesto a la pierna a cerrar
                pos_map = self.get_positions_map(symbol)
                leg = pos_map.get("short") if side == "BUY" else pos_map.get("long")
                pid = int((leg or {}).get("positionIdx") or 0)
                if pid in (1, 2):
                    req["positionIdx"] = pid
        except Exception:
            pass
        resp = self._http.place_order(**req)
        self._log.debug("Bybit reduceOnly place_order resp: %s", resp)
        return resp

    def has_pending_order(self, symbol: str) -> bool:
        """Devuelve True si hay órdenes abiertas/pendientes para el símbolo.

        Consulta el API (v5 get_open_orders). Si no hay órdenes, limpia la caché local.
        """
        try:
            sym = str(symbol or "").upper()
            # Consulta remota autoritativa
            resp = self._http.get_open_orders(category=self.category, symbol=sym)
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
        """Configura apalancamiento para futuros lineales. Ignorado si category!=linear."""
        if str(self.category).lower() != "linear":
            return {"skipped": True, "reason": "not linear"}
        sym = str(symbol or "").upper()
        lev = int(leverage)
        lev = max(1, min(125, lev))
        # Cache local: si ya tenemos el mismo valor, evitar llamada remota
        try:
            if self._lev_cache.get(sym) == lev:
                return {"skipped": True, "reason": "leverage_cached"}
        except Exception:
            pass
        req = {
            "category": "linear",
            "symbol": sym,
            "buyLeverage": str(lev),
            "sellLeverage": str(lev),
        }
        try:
            resp = self._http.set_leverage(**req)
            self._log.debug("set_leverage resp: %s", resp)
            # Actualizar cache si éxito
            try:
                rc = (resp or {}).get("retCode")
                if rc in (0, "0"):
                    self._lev_cache[sym] = lev
            except Exception:
                pass
            return resp
        except Exception as e:
            msg = str(e)
            low = msg.lower()
            if "110043" in msg or "not modified" in low or "leverage not modified" in low:
                # Bybit 110043: leverage not modified -> tratar como no-op y actualizar caché
                try:
                    self._lev_cache[sym] = lev
                except Exception:
                    pass
                self._log.info("set_leverage: ya estaba establecido (no-op): %s", msg)
                return {"ok": True, "note": "leverage_not_modified", "message": msg}
            self._log.warning("set_leverage error: %s", msg)
            return {"error": msg}

    def set_isolated(self, symbol: str, leverage: int | None = None) -> dict:
        """Intenta forzar modo AISLADO en futuros lineales (mejor esfuerzo)."""
        if str(self.category).lower() != "linear":
            # Si la cuenta es UTA2.x, el cambio es a NIVEL DE CUENTA
            try:
                if self.margin_switch_scope() == "account":
                    resp = self.set_account_margin_mode("ISOLATED_MARGIN")
                    return {"uta2_account_switch": True, "resp": resp}
            except Exception:
                pass
        # Si ya sabemos que el cambio está prohibido en cuenta unificada, evitar llamadas
        if not getattr(self, "_margin_switch_supported", True):
            return {"skipped": True, "reason": "margin_switch_forbidden_unified"}
        lev = None
        if leverage is not None:
            try:
                lev = max(1, min(125, int(leverage)))
            except Exception:
                lev = None
        # Algunos clientes pybit llaman distinto este endpoint, probamos varias opciones.
        req = {
            "category": "linear",
            "symbol": symbol.upper(),
            "tradeMode": 1,  # 1 = Isolated (Bybit v5)
        }
        if lev is not None:
            req["buyLeverage"] = str(lev)
            req["sellLeverage"] = str(lev)
        # Intento 1
        try:
            resp = self._http.switch_margin_mode(**req)
            self._log.debug("switch_margin_mode resp: %s", resp)
            # Si la API devuelve retCode distinto de 0, evaluar si es un no-op benigno
            try:
                rc = (resp or {}).get("retCode")
                if rc not in (None, 0):
                    rmsg = str((resp or {}).get("retMsg", ""))
                    low_msg = rmsg.lower()
                    if rc in (100028, "100028") or "unified account" in low_msg:
                        # Prohibido en cuenta unificada: desactivar futuros intentos y no spamear
                        self._margin_switch_supported = False
                        if not getattr(self, "_margin_switch_forbidden_logged", False):
                            self._log.info(
                                "Cuenta UNIFIED: Bybit prohíbe cambiar modo de margen (retCode 100028). Se omitirán futuros intentos.")
                            self._margin_switch_forbidden_logged = True
                        return {"ok": True, "note": "unified_forbidden", "resp": resp}
                    if "not modified" in low_msg or "already" in low_msg:
                        self._log.info("switch_margin_mode: ya estaba en aislado/no-op: %s", rmsg)
                        return {"ok": True, "note": "margin_mode_not_modified", "resp": resp}
                    # En otros códigos, informar pero sin elevar a warning por ser best-effort
                    self._log.info("switch_margin_mode retCode=%s: %s", rc, rmsg)
            except Exception:
                pass
            return resp
        except Exception as e:
            msg = str(e)
            low = msg.lower()
            if "100028" in low or "unified account" in low:
                # Prohibido en cuenta unificada: desactivar futuros intentos y no spamear
                self._margin_switch_supported = False
                if not getattr(self, "_margin_switch_forbidden_logged", False):
                    self._log.info(
                        "Cuenta UNIFIED: Bybit prohíbe cambiar modo de margen (retCode 100028). Se omitirán futuros intentos.")
                    self._margin_switch_forbidden_logged = True
                return {"ok": True, "note": "unified_forbidden", "message": msg}
            if (
                    "already" in low and "isolat" in low) or "not modified" in low or "not available" in low or "not supported" in low:
                self._log.info("No-op al forzar modo aislado: %s", msg)
                return {"ok": True, "note": "unable_or_already_isolated", "message": msg}
            self._log.info("No se pudo forzar modo aislado: %s", msg)
            return {"warning": "unable_to_set_isolated", "error": msg}

    def switch_margin_mode(self, symbol: str, mode: str, leverage: int | None = None) -> dict:
        """Cambia el modo de margen para el símbolo (isolated|cross) en lineal.
        Best-effort: acepta leverage para reenviar buy/sell leverage en el mismo llamado.
        """
        if str(self.category).lower() != "linear":
            return {"skipped": True, "reason": "not linear"}
        # Evitar intentar si ya sabemos que está prohibido en UNIFIED
        if not getattr(self, "_margin_switch_supported", True):
            return {"skipped": True, "reason": "margin_switch_forbidden_unified"}
        m = str(mode or "isolated").strip().lower()
        # En UTA2.x, cambiar a NIVEL DE CUENTA con set-margin-mode
        try:
            if self.margin_switch_scope() == "account":
                target = "ISOLATED_MARGIN" if m == "isolated" else "REGULAR_MARGIN"
                resp = self.set_account_margin_mode(target)
                return {"uta2_account_switch": True, "resp": resp}
        except Exception:
            pass

        trade_mode = 1 if m == "isolated" else 0
        lev = None
        if leverage is not None:
            try:
                lev = max(1, min(125, int(leverage)))
            except Exception:
                lev = None
        req = {
            "category": "linear",
            "symbol": symbol.upper(),
            "tradeMode": trade_mode,
        }
        if lev is not None:
            req["buyLeverage"] = str(lev)
            req["sellLeverage"] = str(lev)
        try:
            resp = self._http.switch_margin_mode(**req)
            self._log.debug("switch_margin_mode(%s) resp: %s", m, resp)
            try:
                rc = (resp or {}).get("retCode")
                if rc not in (None, 0):
                    rmsg = str((resp or {}).get("retMsg", ""))
                    low_msg = rmsg.lower()
                    if rc in (100028, "100028") or "unified account" in low_msg:
                        self._margin_switch_supported = False
                        if not getattr(self, "_margin_switch_forbidden_logged", False):
                            self._log.info(
                                "Cuenta UNIFIED: Bybit prohíbe cambiar modo de margen (retCode 100028). Se omitirán futuros intentos.")
                            self._margin_switch_forbidden_logged = True
                        return {"ok": True, "note": "unified_forbidden", "resp": resp}
                    if "not modified" in low_msg or "already" in low_msg:
                        return {"ok": True, "note": "margin_mode_not_modified", "resp": resp}
                    self._log.info("switch_margin_mode retCode=%s: %s", rc, rmsg)
            except Exception:
                pass
            return resp
        except Exception as e:
            msg = str(e)
            low = msg.lower()
            if "100028" in low or "unified account" in low:
                self._margin_switch_supported = False
                if not getattr(self, "_margin_switch_forbidden_logged", False):
                    self._log.info(
                        "Cuenta UNIFIED: Bybit prohíbe cambiar modo de margen (retCode 100028). Se omitirán futuros intentos.")
                    self._margin_switch_forbidden_logged = True
                return {"ok": True, "note": "unified_forbidden", "message": msg}
            if ("already" in low and ("isolat" in low or "cross" in low)) or "not modified" in low:
                return {"ok": True, "note": "margin_mode_noop", "message": msg}
            # Dejar como info para no spamear warnings
            self._log.info("switch_margin_mode error: %s", msg)
            return {"warning": "unable_to_switch_margin_mode", "error": msg}

    def set_cross(self, symbol: str, leverage: int | None = None) -> dict:
        """Convenience: cambia a CROSS (tradeMode=0)."""
        return self.switch_margin_mode(symbol, "cross", leverage)

    def list_open_orders(self, symbol: str | None = None) -> list[dict]:
        """Lista órdenes abiertas para la categoría actual. Si `symbol` es None, retorna todas (si el API lo permite).
        Estructura: lista de dicts crudos tal como los entrega Bybit v5 (result.list).
        """
        try:
            sym = str(symbol or "").upper() if symbol else None
            kwargs = {"category": self.category}
            if sym:
                kwargs["symbol"] = sym
            resp = self._http.get_open_orders(**kwargs)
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
            resp = self._http.get_open_orders(category=self.category, symbol=sym)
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
                r = self._http.cancel_order(**req)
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

    def get_spot_available_base(self, symbol: str) -> float:
        """Obtiene el balance disponible (base coin) para un par spot, p.ej. BTC de BTCUSDT.
        Requiere consultar únicamente la cuenta UNIFIED.
        """
        base = self._parse_base_asset(symbol)
        last_err = None
        try:
            resp = self._http.get_wallet_balance(accountType="UNIFIED")
            result = (resp or {}).get("result") or {}
            list_items = result.get("list") or []
            if list_items:
                item = list_items[0] or {}
                coins = item.get("coin") or []
                for c in coins:
                    if str(c.get("coin")).upper() == base:
                        # Prefer availableToWithdraw; fallback to free/availableBalance/walletBalance/equity
                        for key in ("availableToWithdraw", "free", "availableBalance", "walletBalance", "equity"):
                            v = c.get(key)
                            if v is not None:
                                try:
                                    return float(v)
                                except Exception:
                                    continue
                        return 0.0
        except Exception as e:
            last_err = str(e)
        self._log.info("get_spot_available_base(UNIFIED) fallback 0 (last_err=%s)", last_err)
        return 0.0

    def place_spot_market_sell(self, symbol: str, qty: float) -> dict:
        """Coloca una orden SPOT de mercado de venta usando cantidad en moneda base.
        Ajusta la cantidad al paso permitido por el instrumento.
        """
        if qty is None or qty <= 0:
            raise ValueError("qty debe ser > 0")
        # Asegurar categoría SPOT
        cat_prev = self.category
        self.set_category("spot")
        inst = self._get_instrument_info(symbol)
        lot = inst.get("lotSizeFilter", {}) or {}
        qty_step = lot.get("qtyStep") or lot.get("basePrecision") or lot.get("stepSize") or "0"

        # Best‑effort: cancelar órdenes SPOT abiertas del símbolo para liberar base bloqueada
        with contextlib.suppress(Exception):
            self.cancel_all_orders(symbol)

        # Cantidad pedida, ajustada a step
        q_adj = self._floor_to_step(qty, qty_step if qty_step not in (None, "", "0") else 0)

        # Consultar base disponible real en wallet (prefiere SPOT, luego UNIFIED)
        available = 0.0
        with contextlib.suppress(Exception):
            available = float(self.get_spot_available_base(symbol))

        # Limitar a lo disponible (p. ej., compras previas descuentan comisión y queda un poco menos)
        if available and float(q_adj) > available:
            cap = self._floor_to_step(available, qty_step if qty_step not in (None, "", "0") else 0)
            self._log.info(
                "SPOT SELL %s: qty solicitada %s > disponible %.12f; se limita a %s",
                symbol, format(q_adj, 'f'), available, format(cap, 'f')
            )
            q_adj = cap

        # Cuantizar salida con el máximo de decimales permitido
        q_out = q_adj
        if qty_step not in (None, "", "0"):
            q_out = self._quantize_to_step(q_adj, qty_step, ROUND_DOWN)

        # Validar mínimo de cantidad si aplica
        min_qty = lot.get("minOrderQty") or lot.get("minQty") or "0"
        try:
            min_qty_d = Decimal(str(min_qty))
        except Exception:
            min_qty_d = Decimal("0")
        if min_qty_d > 0 and Decimal(str(q_out)) < min_qty_d:
            raise ValueError(f"qty {format(Decimal(str(q_out)), 'f')} < minOrderQty {min_qty}")

        req = {
            "category": "spot",
            "symbol": symbol.upper(),
            "side": "Sell",
            "orderType": "Market",
            "qty": format(q_out, 'f'),
            "marketUnit": "baseCoin",
        }
        self._log.info("Placing SPOT MARKET SELL %s qty=%s", symbol, req["qty"])
        try:
            resp = self._http.place_order(**req)
            self._log.debug("SPOT market sell resp: %s", resp)
            return resp
        finally:
            # restaurar categoría original
            with contextlib.suppress(Exception):
                self.set_category(cat_prev)

    def place_reduce_only_market(self, symbol: str, side: str, qty: float) -> dict | None:
        """Cierra/reduce posición con orden MARKET reduceOnly (solo linear) de forma segura.

        - Selecciona la pierna correcta en Hedge usando positionIdx.
        - Limita la qty a la pierna correspondiente y respeta qtyStep/minOrderQty.
        - Reintenta una vez tras código 110017 releyendo la leg.
        - Devuelve None si no hay pierna que cerrar o si la qty válida es 0.
        """
        if str(self.category).lower() != "linear":
            raise ValueError("reduceOnly solo aplica a category=linear")
        side = str(side or "").upper()
        if side not in ("BUY", "SELL"):
            raise ValueError("side debe ser BUY o SELL")
        if qty is None or qty <= 0:
            raise ValueError("qty debe ser > 0")

        sym = str(symbol or "").upper()

        # Info de instrumento para pasos y mínimos
        inst = self._get_instrument_info(sym)
        lot = inst.get("lotSizeFilter", {}) or {}
        qty_step = lot.get("qtyStep") or lot.get("stepSize") or "0"
        min_qty = lot.get("minOrderQty") or lot.get("minQty") or "0"
        try:
            min_qty_d = Decimal(str(min_qty))
        except Exception:
            min_qty_d = Decimal("0")

        # Seleccionar la leg objetivo: BUY reduceOnly cierra short; SELL reduceOnly cierra long
        pos_map = self.get_positions_map(sym)
        leg = pos_map.get("short") if side == "BUY" else pos_map.get("long")
        pos_qty = float((leg or {}).get("size") or 0.0)
        pos_pid = int((leg or {}).get("positionIdx") or 0)
        if pos_qty <= 0:
            self._log.info("[reduceOnly] %s sin pierna elegible para side=%s. Omitiendo MARKET close.", sym, side)
            return None

        # Limitar a la posición y redondear hacia abajo al step
        try:
            raw = min(float(qty), float(pos_qty))
        except Exception:
            raw = float(pos_qty)
        q_adj = self._floor_to_step(raw, qty_step if qty_step not in (None, "", "0") else 0)

        # Validar mínimos
        try:
            if q_adj <= 0 or (min_qty_d > 0 and Decimal(str(q_adj)) < min_qty_d):
                self._log.info(
                    "[reduceOnly] %s qty inválida tras ajuste (qty=%s, min=%s, step=%s). Omitiendo.",
                    sym, format(q_adj, 'f'), min_qty, qty_step,
                )
                return None
        except Exception:
            if q_adj <= 0:
                self._log.info("[reduceOnly] %s qty<=0 tras ajuste. Omitiendo.", sym)
                return None

        req = {
            "category": "linear",
            "symbol": sym,
            "side": "Buy" if side == "BUY" else "Sell",
            "orderType": "Market",
            "qty": format(q_adj, 'f'),
            "reduceOnly": True,
            "orderLinkId": f"closeMkt-{sym}-{int(time.time()*1000)}",
        }
        # Incluir positionIdx si estamos en Hedge
        if self.is_hedge_mode(sym) and pos_pid in (1, 2):
            req["positionIdx"] = pos_pid

        self._log.info(
            "Placing REDUCE-ONLY MARKET %s side=%s qty=%s (pos_qty=%.12f step=%s min=%s pid=%s)",
            sym, side, req["qty"], float(pos_qty), qty_step, min_qty, pos_pid if pos_pid else "-",
        )
        try:
            resp = self._http.place_order(**req)
            self._log.debug("reduceOnly MARKET place_order resp: %s", resp)
            return resp
        except InvalidRequestError as e:
            msg = str(e)
            if "110017" in msg:
                # Releer pierna y decidir si reintentar o salir silenciosamente
                pos_map2 = self.get_positions_map(sym)
                leg2 = pos_map2.get("short") if side == "BUY" else pos_map2.get("long")
                pos2_qty = float((leg2 or {}).get("size") or 0.0)
                pos2_pid = int((leg2 or {}).get("positionIdx") or 0)
                if pos2_qty <= 0:
                    self._log.info("[reduceOnly] %s ya está en 0 (110017). Nada que cerrar.", sym)
                    return None
                # Recalcular qty y reintentar una vez
                raw2 = min(float(qty), float(pos2_qty))
                q2 = self._floor_to_step(raw2, qty_step if qty_step not in (None, "", "0") else 0)
                try:
                    if q2 <= 0 or (min_qty_d > 0 and Decimal(str(q2)) < min_qty_d):
                        self._log.info("[reduceOnly] %s qty inválida tras reintento: %s. Omitiendo.", sym, format(q2, 'f'))
                        return None
                except Exception:
                    if q2 <= 0:
                        self._log.info("[reduceOnly] %s qty<=0 tras reintento. Omitiendo.", sym)
                        return None
                req["qty"] = format(q2, 'f')
                req["orderLinkId"] = req["orderLinkId"] + "-retry"
                if self.is_hedge_mode(sym) and pos2_pid in (1, 2):
                    req["positionIdx"] = pos2_pid
                self._log.info("[reduceOnly] Reintentando MARKET %s qty=%s (pid=%s)", sym, req["qty"], pos2_pid or "-")
                return self._http.place_order(**req)
            # Otros errores: propagar para que el caller maneje/loggee
            raise
        except Exception as e:
            # Por si pybit lanza otra excepción que no sea InvalidRequestError pero contiene código
            msg = str(e)
            if "110017" in msg:
                self._log.info("[reduceOnly] %s posición 0 detectada. Nada que cerrar.", sym)
                return None
            raise

    def get_wallet_overview(self) -> dict:
        """Obtiene resumen simple de balance en USDT.

        Retorna: {accountType, total, available}
        - En cuentas unificadas (futuros lineales) intenta UNIFIED.
        - En spot intenta SPOT. Hace fallbacks si es necesario.
        """
        # Orden de intento según categoría
        prefs = ["UNIFIED", "CONTRACT"] if str(self.category).lower() == "linear" else ["SPOT", "UNIFIED"]
        last_err = None
        for acc in prefs:
            try:
                resp = self._http.get_wallet_balance(accountType=acc)
                # Formato esperado v5: result:list[balance]
                result = (resp or {}).get("result") or {}
                list_items = result.get("list") or []
                if not list_items:
                    continue
                item = list_items[0] or {}
                total = None
                available = None
                # Campos posibles
                # totalEquity (unified), totalAvailableBalance, availableBalance, walletBalance
                for key in ("totalEquity", "walletBalance", "totalWalletBalance"):
                    v = item.get(key)
                    if v is not None:
                        try:
                            total = float(v)
                            break
                        except Exception:
                            pass
                for key in ("totalAvailableBalance", "availableBalance"):
                    v = item.get(key)
                    if v is not None:
                        try:
                            available = float(v)
                            break
                        except Exception:
                            pass
                if total is None and available is None:
                    continue
                return {"accountType": acc, "total": float(total or 0.0), "available": float(available or 0.0)}
            except Exception as e:
                last_err = str(e)
                continue
        self._log.warning("get_wallet_overview fallback, last_err=%s", last_err)
        return {"accountType": str(prefs[0]), "total": 0.0, "available": 0.0}

    def get_account_profile(self) -> dict:
        """Devuelve un perfil claro del modo de cuenta Bybit usando /v5/account/info.

        Campos:
          - unifiedMarginStatus: int | None
          - account_label: str ("Classic", "UTA1.0", "UTA1.0 Pro", "UTA2.0", "UTA2.0 Pro", "Unknown")
          - is_unified: bool (True si es cualquier UTA: 1.0/1.0 Pro/2.0/2.0 Pro)
          - is_uta2: bool (True si es UTA 2.0 ó UTA 2.0 Pro)
          - marginMode: str | None ("ISOLATED_MARGIN" | "REGULAR_MARGIN" | "PORTFOLIO_MARGIN")
          - spotHedgingStatus: str | None ("ON"|"OFF")
          - raw: dict (respuesta cruda del API por si se requiere inspección)
        """
        try:
            resp = self._http.get_account_info()
        except Exception as e:
            # Devuelve un paquete mínimo con el error capturado
            return {
                "error": str(e),
                "unifiedMarginStatus": None,
                "account_label": "Unknown",
                "is_unified": None,
                "is_uta2": None,
                "marginMode": None,
                "spotHedgingStatus": None,
                "raw": None,
            }

        result = (resp or {}).get("result") or {}

        # unifiedMarginStatus -> mapa a etiqueta humana
        status_raw = result.get("unifiedMarginStatus")
        try:
            status = int(status_raw) if status_raw is not None else None
        except Exception:
            status = None

        label_map = {
            1: "Classic",
            3: "UTA1.0",
            4: "UTA1.0 Pro",
            5: "UTA2.0",
            6: "UTA2.0 Pro",
        }
        label = label_map.get(status, "Unknown")

        is_unified = status in (3, 4, 5, 6) if status is not None else None
        is_uta2 = status in (5, 6) if status is not None else None

        return {
            "unifiedMarginStatus": status,
            "account_label": label,
            "is_unified": is_unified,
            "is_uta2": is_uta2,
            "marginMode": result.get("marginMode"),
            "spotHedgingStatus": result.get("spotHedgingStatus"),
            "raw": resp,
        }

    def margin_switch_scope(self) -> str:
        """Indica el alcance del cambio de modo de margen.

        Retorna:
          - "account" si es UTA 2.0 / UTA 2.0 Pro (el modo se cambia a nivel de cuenta)
          - "symbol" en otros casos (Classic / UTA 1.0 / UTA 1.0 Pro)
        Nota: En UTA 1.0, el modo por-símbolo aplica especialmente a *inverse*,
        pero esta función simplifica el criterio para la mayoría de usos.
        """
        prof = self.get_account_profile()
        # Si hubo error, asumir por seguridad alcance por símbolo para no romper flujos
        if isinstance(prof, dict) and prof.get("is_uta2") is True:
            return "account"
        return "symbol"

    def set_account_margin_mode(self, target: str) -> dict:
        """Establece el modo de margen a nivel de cuenta (UTA 2.0): ISOLATED_MARGIN, REGULAR_MARGIN (Cross) o PORTFOLIO_MARGIN.
        ...
        """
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

        try:
            resp = self._http.set_margin_mode(setMarginMode=t)
            self._log.debug("set_account_margin_mode(%s) resp: %s", t, resp)
            return resp
        except Exception as e:
            msg1 = str(e)
            try:
                resp = self._http.set_margin_mode(marginMode=t)
                self._log.debug("set_account_margin_mode alt(%s) resp: %s", t, resp)
                return resp
            except Exception as e2:
                self._log.info("set_account_margin_mode error primario=%s alterno=%s", msg1, e2)
                return {"warning": "unable_to_set_account_margin_mode", "error": f"{msg1} | {e2}"}

    def get_funding_fees(self, symbol: str, start_ms: int, end_ms: int) -> dict:
        """Suma funding pagado/recibido (USDT) para un símbolo en un rango de tiempo.

        Usa /v5/account/transaction-log con type=Funding. Retorna:
          {symbol, total, items}
        Donde 'total' es la suma del campo 'funding' (positivo=gasto, negativo=rebate) y 'items' lista los registros.
        """
        sym = str(symbol or "?").upper()
        out_items: list[dict] = []
        total = 0.0
        if str(self.category).lower() != "linear":
            return {"symbol": sym, "total": 0.0, "items": []}
        # Paginación simple con cursor por si hay más de 50
        cursor = None
        tries = 0
        while True:
            tries += 1
            try:
                resp = self._http.get_transaction_log(
                    category="linear",
                    startTime=int(start_ms),
                    endTime=int(end_ms),
                    limit=50,
                    cursor=cursor,
                    type="Funding",
                )
            except Exception as e:
                self._log.info("get_funding_fees error: %s", e)
                break
            result = (resp or {}).get("result") or {}
            list_items = result.get("list") or []
            # Parsear items
            for it in list_items:
                try:
                    it_sym = str(it.get("symbol") or sym).upper()
                except Exception:
                    it_sym = sym
                if it_sym != sym:
                    # si Bybit lista múltiples símbolos, filtrar sólo el deseado
                    continue
                # Campos posibles para importe específico de funding: funding, y fallbacks cashFlow/amount/change
                amt = None
                for k in ("funding", "cashFlow", "amount", "change"):
                    v = it.get(k)
                    if v is not None:
                        try:
                            amt = float(v)
                            break
                        except Exception:
                            continue
                if amt is None:
                    continue
                # timestamp
                ts = it.get("execTime") or it.get("transactionTime") or it.get("ts")
                try:
                    ts = int(ts) if ts is not None else None
                except Exception:
                    ts = None
                out_items.append({"ts": ts, "amount": float(amt)})
                try:
                    total += float(amt)
                except Exception:
                    pass
            # Cursor
            cursor = result.get("nextPageCursor") or result.get("cursor")
            if not cursor:
                break
            if tries > 5:
                break
        return {"symbol": sym, "total": float(total), "items": out_items}

    def close_all_positions_market(self, symbol: str) -> dict:
        """Cierra todas las piernas abiertas (hedge o one-way) con órdenes MARKET reduceOnly.

        Retorna un resumen: {
          symbol, closed: int, legs: [ {src_side, qty, close_side, resp}|{src_side, qty, close_side, error} ], sweeps: int
        }
        """
        if str(self.category).lower() != "linear":
            return {"skipped": True, "reason": "not linear", "symbol": str(symbol or "").upper()}
        sym = str(symbol or "").upper()
        legs: list[dict] = []
        closed = 0

        # Preparar step de cantidad para ceilear envíos en barridos
        try:
            inst = self._get_instrument_info(sym)
            lot = (inst.get("lotSizeFilter") or {})
            qty_step = lot.get("qtyStep") or lot.get("stepSize") or "0"
            min_qty_str = lot.get("minOrderQty") or lot.get("minQty") or "0"
            try:
                min_qty_d = Decimal(str(min_qty_str))
            except Exception:
                min_qty_d = Decimal("0")
        except Exception:
            qty_step = "0"
            min_qty_d = Decimal("0")

        def _ceil_to_step_val(val: float) -> float:
            """Redondea hacia arriba respetando el tamaño de paso de cantidad."""
            try:
                s = Decimal(str(qty_step))
                if s == 0:
                    return float(val)
                return float((Decimal(str(val)) / s).to_integral_value(rounding=ROUND_UP) * s)
            except Exception:
                return float(val)

        sweeps = 0
        max_sweeps = 3
        while sweeps < max_sweeps:
            sweeps += 1
            # Consultar posiciones actuales
            try:
                resp = self._http.get_positions(category="linear", symbol=sym)
                result = (resp or {}).get("result") or {}
                items = result.get("list") or []
            except Exception as e:
                self._log.warning("close_all_positions_market: get_positions error: %s", e)
                items = []

            did_any = False
            remaining = 0.0
            for it in items or []:
                size_str = it.get("size") or it.get("positionQty") or it.get("qty")
                try:
                    sz = float(size_str or 0)
                except Exception:
                    sz = 0.0
                if not sz or sz <= 0:
                    continue
                remaining += sz
                side_raw = (it.get("side") or it.get("positionSide") or "").strip()
                side = "BUY" if str(side_raw).lower().startswith("buy") or str(side_raw).lower().startswith(
                    "long") else "SELL"
                close_side = "SELL" if side == "BUY" else "BUY"

                # Respetar minOrderQty si aplica para evitar rechazos por tamaño demasiado pequeño
                base_qty = sz
                try:
                    if min_qty_d > 0 and Decimal(str(sz)) < min_qty_d:
                        base_qty = float(min_qty_d)
                except Exception:
                    base_qty = sz
                q_to_send = _ceil_to_step_val(base_qty)
                try:
                    r = self.place_reduce_only_market(sym, close_side, q_to_send)
                    legs.append(
                        {"src_side": side, "qty": q_to_send, "close_side": close_side, "resp": r, "sweep": sweeps})
                    # Considerar 'closed' solo en primer barrido para compatibilidad con resumen previo
                    if sweeps == 1:
                        closed += 1
                    did_any = True
                except Exception as e:
                    legs.append({"src_side": side, "qty": q_to_send, "close_side": close_side, "error": str(e),
                                 "sweep": sweeps})
                    self._log.info("close_all_positions_market: error cerrando %s %s (sweep %s): %s", sym, side, sweeps,
                                   e)

            # Si no había nada que hacer, salir
            if not did_any:
                break

            # Si ya no queda tamaño, salir
            try:
                if remaining <= 0:
                    break
            except Exception:
                break

        return {"symbol": sym, "closed": closed, "legs": legs, "sweeps": sweeps}

    def place_market_order(self, symbol: str, side: str, qty: float) -> dict:
        """Crea una orden MARKET (apertura) respetando los pasos de cantidad por instrumento.

        - Para category=linear: usa qty en contratos/coin, ajustada a qtyStep/stepSize.
        - Para category=spot: usa qty de la moneda base (marketUnit=baseCoin), ajustada a qtyStep.
        """
        side_u = str(side or "").upper()
        if side_u not in ("BUY", "SELL"):
            raise ValueError("side debe ser BUY o SELL")
        if qty is None or qty <= 0:
            raise ValueError("qty debe ser > 0")

        cat = str(self.category).lower()
        sym = str(symbol or "").upper()

        # Leer filtros del instrumento para ajustar la cantidad
        inst = self._get_instrument_info(sym)
        lot = (inst.get("lotSizeFilter") or {})
        qty_step = lot.get("qtyStep") or lot.get("stepSize") or lot.get("basePrecision") or "0"

        # Ajustar cantidad al paso permitido
        q_adj = self._floor_to_step(qty, qty_step if qty_step not in (None, "", "0") else 0)
        # Validar mínimos si están presentes
        min_qty = lot.get("minOrderQty") or lot.get("minQty") or "0"
        try:
            min_qty_d = Decimal(str(min_qty))
        except Exception:
            min_qty_d = Decimal("0")
        if min_qty_d > 0 and Decimal(str(q_adj)) < min_qty_d:
            raise ValueError(f"qty {format(Decimal(str(q_adj)), 'f')} < minOrderQty {min_qty}")

        # Cuantizar salida según paso
        q_out = q_adj
        if qty_step not in (None, "", "0"):
            q_out = self._quantize_to_step(q_adj, qty_step, ROUND_DOWN)

        if cat == "linear":
            req = {
                "category": "linear",
                "symbol": sym,
                "side": "Buy" if side_u == "BUY" else "Sell",
                "orderType": "Market",
                "qty": format(q_out, 'f'),
            }
            # Añadir positionIdx en Hedge: BUY→1, SELL→2
            try:
                if self.is_hedge_mode(sym):
                    req["positionIdx"] = 1 if side_u == "BUY" else 2
            except Exception:
                pass
            self._log.info("Placing LINEAR MARKET %s %s qty=%s%s", sym, side_u, req["qty"],
                           f" pid={req.get('positionIdx')}" if "positionIdx" in req else "")
            resp = self._http.place_order(**req)
            self._log.debug("Bybit place_order MARKET resp: %s", resp)
            return resp
        elif cat == "spot":
            req = {
                "category": "spot",
                "symbol": sym,
                "side": "Buy" if side_u == "BUY" else "Sell",
                "orderType": "Market",
                "qty": format(q_out, 'f'),
                "marketUnit": "baseCoin",
            }
            self._log.info("Placing SPOT MARKET %s %s qty=%s (baseCoin)", sym, side_u, req["qty"])
            resp = self._http.place_order(**req)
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
            resp = self._http.get_wallet_balance(accountType="UNIFIED")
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
            # available preferente
            avail = None
            for k in ("availableToWithdraw", "free", "availableBalance", "walletBalance", "equity"):
                v = c.get(k)
                if v is not None:
                    try:
                        avail = float(v)
                        break
                    except Exception:
                        continue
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

        - Cancela órdenes abiertas del símbolo para evitar bloqueos.
        - Lee el tamaño real en Bybit en cada iteración y envía la cantidad adecuada,
          respetando qtyStep y minOrderQty (ceiled para cubrir remanentes).
        - Repite hasta que el tamaño sea 0 o se agoten los reintentos.
        - Devuelve un resumen con acciones y tamaño remanente final.
        """
        if str(self.category).lower() != "linear":
            return {"skipped": True, "reason": "not linear", "symbol": str(symbol or '').upper()}
        sym = str(symbol or '').upper()
        actions: list[dict] = []
        # Filtros del instrumento
        try:
            inst = self._get_instrument_info(sym)
            lot = (inst.get("lotSizeFilter") or {})
            qty_step = lot.get("qtyStep") or lot.get("stepSize") or "0"
            min_qty_str = lot.get("minOrderQty") or lot.get("minQty") or "0"
            try:
                min_qty_d = Decimal(str(min_qty_str))
            except Exception:
                min_qty_d = Decimal("0")
        except Exception:
            qty_step = "0"
            min_qty_d = Decimal("0")

        def _ceil_step(val: float) -> float:
            try:
                s = Decimal(str(qty_step))
                if s == 0:
                    return float(val)
                return float((Decimal(str(val)) / s).to_integral_value(rounding=ROUND_UP) * s)
            except Exception:
                return float(val)

        # Cancelar órdenes abiertas (best-effort)
        with contextlib.suppress(Exception):
            self.cancel_all_orders(sym)

        retries = 0
        last_remaining = 0.0
        while retries < int(max_retries):
            retries += 1
            # Leer tamaño actual
            try:
                resp = self._http.get_positions(category="linear", symbol=sym)
                result = (resp or {}).get("result") or {}
                items = result.get("list") or []
            except Exception as e:
                self._log.info("flatten_position: get_positions error: %s", e)
                items = []

            # Calcular tamaño total remanente y cerrar cada pierna detectada
            total_sz = 0.0
            did = False
            for it in items or []:
                size_str = it.get("size") or it.get("positionQty") or it.get("qty")
                try:
                    sz = float(size_str or 0)
                except Exception:
                    sz = 0.0
                if not sz or sz <= 0:
                    continue
                total_sz += sz
                side_raw = (it.get("side") or it.get("positionSide") or "").strip()
                cur_side = "BUY" if str(side_raw).lower().startswith("buy") or str(side_raw).lower().startswith("long") else "SELL"
                close_side = "SELL" if cur_side == "BUY" else "BUY"
                base_qty = sz
                try:
                    if min_qty_d > 0 and Decimal(str(sz)) < min_qty_d:
                        base_qty = float(min_qty_d)
                except Exception:
                    base_qty = sz
                q_send = _ceil_step(base_qty)
                # Over-ask ligeramente para asegurar cierre completo; reduceOnly limita al tamaño real
                try:
                    q_send = float(q_send) * 1.02
                except Exception:
                    pass
                try:
                    resp = self.place_reduce_only_market(sym, close_side, float(q_send))
                    actions.append({"side": close_side, "qty": float(q_send), "resp": resp, "retry": retries})
                    did = True
                except Exception as e:
                    actions.append({"side": close_side, "qty": float(q_send), "error": str(e), "retry": retries})
                    self._log.info("flatten_position: error cerrando %s %s: %s", sym, cur_side, e)
            last_remaining = float(total_sz)
            if total_sz <= 0:
                break
            # Si no hicimos nada en esta iteración, salir para evitar bucle muerto
            if not did:
                break
            # Esperar un poco para que el estado se asiente
            try:
                time.sleep(float(poll))
            except Exception:
                pass

        return {"symbol": sym, "actions": actions, "retries": retries, "remaining": float(last_remaining)}
