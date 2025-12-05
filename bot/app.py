"""Aplicación principal del bot de trading.

Se encarga de:
- Configurar logging y leer la configuración.
- Inicializar el PositionManager y los notifiers (Telegram/Consola).
- Construir y ejecutar workers de WebSocket (kline, ticker, trade) por símbolo/intervalo.
- Consumir cierres de velas, actualizar indicadores y emitir señales/notificaciones.
"""

import asyncio
import os
import contextlib
import logging
import time
from typing import Dict, Tuple, Any, List

from pybit.unified_trading import HTTP

from bot.alerts.manager import AlertManager
from bot.alerts.liquidations import LiquidationManager
from bot.config import Config, INTERVAL_MAP, is_tf_ge_1h, is_production_env
from bot.notify.console import ConsoleNotifier
from bot.notify.telegram import TelegramNotifier
from bot.positions.manager import PositionManager
from bot.rest.bybit_rest import fetch_ohlcv, fetch_last_price, fetch_instrument_info
from bot.rest.bybit_trader import BybitTrader
from bot.strategy.realtime import StrategyRT
from bot.utils.helpers import fmt_ws_status, DEPENDENCY_PROFILES, DEPENDENCY_PROFILE_DISPLAY
from bot.utils.logging import setup_logging
from bot.ws.kline_worker import KlineWorker
from bot.ws.ticker_worker import TickerWorker
from bot.ws.trade_worker import TradeWorker
from bot.ws.private_exec_worker import PrivateExecWorker

log = logging.getLogger("app")


class App:
    """Orquestador del bot: crea workers, estrategias y gestiona notificaciones.

    Attributes:
        cfg: Configuración del bot.
        pm: Gestor de posiciones para TP/SL.
        kline_queues: Colas por (símbolo, timeframe) que reciben cierres de vela.
        kline_workers: Lista de productores WS de klines.
        ticker_workers: Lista de productores WS de tickers (precio/bid/ask).
        trade_workers: Lista de productores WS de trades públicos (opcional para TP/SL).
        strategies: Estrategias por (símbolo, timeframe).

    Nota: Para verificar el estado de las conexiones WebSocket en tiempo real, use
    - los métodos de cada worker: is_connected(), get_status()
    - o App.get_ws_statuses() para obtener un resumen de todas las conexiones.
    """

    def __init__(self, cfg: Config):
        """Inicializa la aplicación y construye workers/estrategias por símbolo/TF.

        Args:
            cfg: Instancia de Config con parámetros y símbolos/intervalos.
        """
        setup_logging(os.getenv("LOG_LEVEL", "INFO"))
        self.cfg = cfg
        self.cfg.symbols_by_tf = getattr(self.cfg, "symbols_by_tf", {}) or {}
        self.pm = PositionManager()
        # Gestores de posiciones por usuario (chat_id)
        self.pm_by_user: Dict[int, PositionManager] = {}
        self.kline_queues: Dict[Tuple[str, str], asyncio.Queue] = {}
        # Cache de instrumentos para validación de tamaños mínimos
        self._instr_cache: Dict[Tuple[str, str], Dict[str, Any]] = {}
        # Estructuras para workers y estrategias
        self.kline_workers: Dict[Tuple[str, str], KlineWorker] = {}
        self.kline_worker_tasks: Dict[Tuple[str, str], asyncio.Task] = {}
        self.kline_consumer_tasks: Dict[Tuple[str, str], asyncio.Task] = {}
        self.ticker_workers: Dict[str, TickerWorker] = {}
        self.ticker_tasks: Dict[str, asyncio.Task] = {}
        self.trade_workers: Dict[str, TradeWorker] = {}
        self.trade_tasks: Dict[str, asyncio.Task] = {}
        # Private executions WS (fills) cache and worker
        self._fills_by_order: Dict[str, Dict[str, Any]] = {}
        self._private_exec_worker: Any | None = None
        self._private_exec_task: asyncio.Task | None = None
        self.strategies: Dict[Tuple[str, str], StrategyRT] = {}
        self.stream_refs: Dict[Tuple[str, str], int] = {}
        self.symbol_refs: Dict[str, int] = {}
        # Perfiles MTF por símbolo
        self.dep_profiles = dict(DEPENDENCY_PROFILES)
        self.default_dep_profile_name: str = 'light'
        self.profile_by_symbol: Dict[str, str] = {}
        # Raíz de entrada elegida por símbolo (TF de ejecución permitida)
        self.entry_root_by_symbol: Dict[str, str] = {}
        # Últimos precios en vivo por símbolo (desde TickerWorker)
        self.last_prices: Dict[str, float] = {}
        # Trader de Bybit si ejecución está habilitada
        self.trader = None
        try:
            # Normalizar credenciales (evitar strings vacíos/espacios)
            api_key = (self.cfg.bybit_api_key or "").strip()
            api_secret = (self.cfg.bybit_api_secret or "").strip()
            market_ok = str(self.cfg.market).lower() in {"spot", "linear"}
            if self.cfg.execute_orders and api_key and api_secret and market_ok:
                self.trader = BybitTrader(
                    api_key=api_key,
                    api_secret=api_secret,
                    testnet=self.cfg.bybit_testnet,
                    category=str(self.cfg.market).lower(),
                )
                # Pre-cargar balance (bloqueante al inicio, aceptable en arranque)
                try:
                    wb = self.trader.get_wallet_overview()
                    self._wallet_cache = wb
                except Exception:
                    self._wallet_cache = None
                log.info("BybitTrader inicializado (market=%s, testnet=%s)", self.cfg.market, self.cfg.bybit_testnet)
            else:
                self._wallet_cache = None
                if self.cfg.execute_orders and (not api_key or not api_secret or not market_ok):
                    # Forzar desactivación si se intentó habilitar sin credenciales/mercado válido
                    self.cfg.execute_orders = False
                    log.warning(
                        "Ejecución real deshabilitada: faltan credenciales de Bybit o market inválido.")
        except Exception:
            logging.exception("No se pudo inicializar BybitTrader")

        # Notifier
        if self.cfg.telegram_token:
            self.notifier = TelegramNotifier(
                self.cfg.telegram_token,
                get_open_positions=self._get_open_positions_for_chat,
                get_stats=self._get_stats_for_chat,
                get_indicators=self.get_indicators_snapshot,
            )
            # Inyectar callbacks de configuración avanzada
            try:
                self.notifier.get_wallet_overview = self.tg_get_wallet_overview
                self.notifier.get_unified_balances = self.tg_get_unified_balances
                self.notifier.spot_sell_base = self.tg_spot_sell_base
                self.notifier.set_market_and_leverage = self.tg_set_market_and_leverage
                self.notifier.set_order_pct = self.tg_set_order_pct
                self.notifier.get_current_settings = self.tg_get_current_settings
                # Nuevo: toggle de ejecución real
                self.notifier.set_execute_orders = self.tg_set_execute_orders
                # Nuevo: cambiar modo de margen (isolated|cross)
                self.notifier.set_margin_mode = self.tg_set_margin_mode
                # Nuevo: cerrar posición desde Telegram
                self.notifier.close_user_position = self.tg_close_position
                # Trades en vivo sincronizados con Bybit y Spot
                self.notifier.get_live_trades = self.get_live_trades_text
                self.notifier.list_live_linear_positions = self.list_live_linear_position_symbols
                self.notifier.bybit_close_symbol = self.tg_bybit_close_symbol
                self.notifier.bybit_close_all = self.tg_bybit_close_all
                self.notifier.get_spot_trades = self.get_spot_trades_text
                # Nuevo: últimos fills/ejecuciones por categoría (linear|spot)
                self.notifier.get_last_fills = self.tg_get_last_fills
                # Exponer condiciones de mercado en vivo para comandos Telegram
                self.notifier.get_last_condition = self.get_last_condition
                self.notifier.get_all_last_conditions = self.get_all_last_conditions
                # Perfiles MTF por símbolo
                self.notifier.get_dependencies_for_symbol = self.get_dependencies_for_symbol
                self.notifier.get_symbol_dependency_profile = self.get_symbol_dependency_profile
                self.notifier.get_dependency_profile_names = lambda: list(self.dep_profiles.keys())
                # Etiquetas con iconos para UI
                self.notifier.get_dependency_profile_display_names = lambda: dict(DEPENDENCY_PROFILE_DISPLAY)
                import asyncio as _asyncio
                self.notifier.on_set_symbol_dependency_profile = lambda sym, name: _asyncio.to_thread(
                    self.set_symbol_dependency_profile, sym, name)
                # Nuevo: fijar raíz de entrada por símbolo
                self.notifier.on_set_entry_root = lambda sym, tf: _asyncio.to_thread(self.set_entry_root, sym, tf)
            except Exception:
                pass
            self._use_on_demand = True
            # Inicializar gestor de alertas (símbolo-only, bajo demanda)
            self.alerts = None
            try:
                if hasattr(self.notifier, 'send_to_chat'):
                    allowed = list(self.cfg.symbols_by_tf.keys())
                    self.alerts = AlertManager(
                        allowed_symbols=allowed,
                        send_to_chat=self.notifier.send_to_chat,
                        retain_symbol=self.retain_symbol,
                        release_symbol=self.release_symbol,
                        send_to_chat_thread=getattr(self.notifier, 'send_to_chat_thread', None),
                    )
            except Exception:
                logging.exception("No se pudo inicializar AlertManager")
            # Espejo: replicar automáticamente mensajes desde tu chat al canal (opcional, controlado por env)
            try:
                admin_id = int(os.getenv("TG_ADMIN_CHAT_ID", "0") or "0")
            except Exception:
                admin_id = 0
            try:
                channel_id = int(os.getenv("TG_CHANNEL_ID", "0") or "0")
            except Exception:
                channel_id = 0
            mirror_enabled = str(os.getenv("TG_MIRROR_ENABLED", "1")).strip() not in {"0", "false", "False", "no"}
            # Enviar solo cuando la fuente es el chat admin; evita duplicados e interfiere lo mínimo
            if mirror_enabled and (admin_id or channel_id):
                # Wrapper para textos directos
                if hasattr(self.notifier, "send_to_chat"):
                    _send_to_chat_orig = self.notifier.send_to_chat

                    async def _send_to_chat_mirror(chat_id: int, text: str):
                        await _send_to_chat_orig(chat_id, text)
                        if channel_id and (chat_id == admin_id) and (channel_id != chat_id):
                            # Respetar preferencia del admin para 'Condición de mercado'
                            try:
                                t = str(text or "").strip().replace("<b>", "").replace("</b>", "")
                                tl = t.lower()
                                is_mc = ("condición de mercado" in tl) or ("condicion de mercado" in tl)
                            except Exception:
                                is_mc = False
                            if is_mc:
                                try:
                                    prefs = getattr(self.notifier, "user_market_updates_enabled", {}) or {}
                                    admin_wants = bool(prefs.get(admin_id, False))
                                except Exception:
                                    admin_wants = False
                                if not admin_wants:
                                    return
                            await _send_to_chat_orig(channel_id, text)

                    self.notifier.send_to_chat = _send_to_chat_mirror  # type: ignore[attr-defined]
                # Wrapper para hilos (threaded replies)
                if hasattr(self.notifier, "send_to_chat_thread"):
                    _send_to_chat_thread_orig = self.notifier.send_to_chat_thread

                    async def _send_to_chat_thread_mirror(chat_id: int, thread_key: str, text: str):
                        await _send_to_chat_thread_orig(chat_id, thread_key, text)
                        if channel_id and (chat_id == admin_id) and (channel_id != chat_id):
                            # Respetar preferencia del admin para 'Condición de mercado'
                            try:
                                t = str(text or "").strip().replace("<b>", "").replace("</b>", "")
                                tl = t.lower()
                                is_mc = ("condición de mercado" in tl) or ("condicion de mercado" in tl)
                            except Exception:
                                is_mc = False
                            if is_mc:
                                try:
                                    prefs = getattr(self.notifier, "user_market_updates_enabled", {}) or {}
                                    admin_wants = bool(prefs.get(admin_id, False))
                                except Exception:
                                    admin_wants = False
                                if not admin_wants:
                                    return
                            await _send_to_chat_thread_orig(channel_id, thread_key, text)

                    self.notifier.send_to_chat_thread = _send_to_chat_thread_mirror  # type: ignore[attr-defined]
                # Wrapper para gráficos/captions
                if hasattr(self.notifier, "create_and_send_candle_chart"):
                    _create_and_send_chart_orig = self.notifier.create_and_send_candle_chart

                    async def _create_and_send_candle_chart_mirror(chat_id: int, ev, thread_key, caption=None):
                        await _create_and_send_chart_orig(chat_id, ev, thread_key, caption=caption)
                        if channel_id and (chat_id == admin_id) and (channel_id != chat_id):
                            # Respetar preferencia del admin si el caption es 'Condición de mercado'
                            is_mc = False
                            try:
                                if caption:
                                    t = str(caption or "").strip().replace("<b>", "").replace("</b>", "")
                                    tl = t.lower()
                                    is_mc = ("condición de mercado" in tl) or ("condicion de mercado" in tl)
                            except Exception:
                                is_mc = False
                            if is_mc:
                                try:
                                    prefs = getattr(self.notifier, "user_market_updates_enabled", {}) or {}
                                    admin_wants = bool(prefs.get(admin_id, False))
                                except Exception:
                                    admin_wants = False
                                if not admin_wants:
                                    return
                            # Evitar duplicados para TP parciales/Trailing: el original delega a create_and_send_close_album,
                            # que ya está envuelto con mirror y enviará al canal una vez.
                            try:
                                t_ev = str((ev or {}).get('type') or '').upper()
                            except Exception:
                                t_ev = ""
                            if t_ev in ('TP_PARTIAL', 'TRAIL_STOP'):
                                return
                            await _create_and_send_chart_orig(channel_id, ev, thread_key, caption=caption)

                    self.notifier.create_and_send_candle_chart = _create_and_send_candle_chart_mirror  # type: ignore[attr-defined]
                # Wrapper para cierre: álbum (media group)
                if hasattr(self.notifier, "create_and_send_close_album"):
                    _create_and_send_close_album_orig = self.notifier.create_and_send_close_album

                    async def _create_and_send_close_album_mirror(chat_id: int, ev, thread_key, caption=None):
                        await _create_and_send_close_album_orig(chat_id, ev, thread_key, caption=caption)
                        if channel_id and (chat_id == admin_id) and (channel_id != chat_id):
                            await _create_and_send_close_album_orig(channel_id, ev, thread_key, caption=caption)

                    self.notifier.create_and_send_close_album = _create_and_send_close_album_mirror  # type: ignore[attr-defined]
                # Wrapper para cierre: trade card
                if hasattr(self.notifier, "create_and_send_trade_card"):
                    _create_and_send_trade_card_orig = self.notifier.create_and_send_trade_card

                    async def _create_and_send_trade_card_mirror(chat_id: int, ev, thread_key, caption=None):
                        await _create_and_send_trade_card_orig(chat_id, ev, thread_key, caption=caption)
                        if channel_id and (chat_id == admin_id) and (channel_id != chat_id):
                            await _create_and_send_trade_card_orig(channel_id, ev, thread_key, caption=caption)

                    self.notifier.create_and_send_trade_card = _create_and_send_trade_card_mirror  # type: ignore[attr-defined]
                # Wrapper para envíos filtrados por suscripción (market conditions, etc.)
                if hasattr(self.notifier, "send_for"):
                    _send_for_orig = self.notifier.send_for

                    async def _send_for_mirror(symbol: str, interval: str, text: str):
                        await _send_for_orig(symbol, interval, text)
                        try:
                            if admin_id and channel_id:
                                subs = getattr(self.notifier, "subscriptions", {}) or {}
                                targets = [uid for uid, subs_set in subs.items() if
                                           ((symbol or "").upper(), interval) in subs_set]
                                if admin_id in targets:
                                    # Respetar la preferencia del admin para 'Condición de mercado'
                                    try:
                                        t = str(text or "").strip().replace("<b>", "").replace("</b>", "")
                                        tl = t.lower()
                                        is_mc = ("condición de mercado" in tl) or ("condicion de mercado" in tl)
                                    except Exception:
                                        is_mc = False
                                    if is_mc:
                                        try:
                                            prefs = getattr(self.notifier, "user_market_updates_enabled", {}) or {}
                                            admin_wants = bool(prefs.get(admin_id, False))
                                        except Exception:
                                            admin_wants = False
                                        if not admin_wants:
                                            return
                                    await self.notifier.send_to_chat(channel_id, text)
                        except Exception:
                            pass

                    self.notifier.send_for = _send_for_mirror  # type: ignore[attr-defined]
        else:
            self.notifier = ConsoleNotifier()  # fallback
            self._use_on_demand = False

        # Si no es bajo demanda (consola), preconstruir workers como antes
        if not self._use_on_demand:
            prod = is_production_env(getattr(self.cfg, 'app_env', None))
            for sym, tfs in self.cfg.symbols_by_tf.items():
                for tf in tfs:
                    if prod and not is_tf_ge_1h(tf):
                        continue
                    interval_code = INTERVAL_MAP[tf]
                    q = asyncio.Queue(maxsize=self.cfg.queue_maxsize)
                    self.kline_queues[(sym, tf)] = q
                    w = KlineWorker(
                        market=self.cfg.market,
                        symbol=sym,
                        bybit_interval=interval_code,
                        queue=q,
                        ping_every=self.cfg.ws_ping_interval,
                        ping_timeout=self.cfg.ws_ping_timeout,
                    )
                    self.kline_workers[(sym, tf)] = w
                    self.strategies[(sym, tf)] = StrategyRT(sym, tf, refractory_seconds=self.cfg.refractory_seconds)
                # Aplicar modo estricto al TF de entrada del símbolo
                self._apply_strict_entry_flag_for_symbol(sym)
                # ticker/trade per symbol
                tw = TickerWorker(
                    market=self.cfg.market,
                    symbol=sym,
                    position_callback=self._on_tick_price,
                    ping_every=self.cfg.ws_ping_interval,
                    ping_timeout=self.cfg.ws_ping_timeout,
                )
                self.ticker_workers[sym] = tw
                if self.cfg.use_trades_for_tpsl:
                    trw = TradeWorker(
                        market=self.cfg.market,
                        symbol=sym,
                        trade_callback=self._on_trade_price,
                        ping_every=self.cfg.ws_ping_interval,
                        ping_timeout=self.cfg.ws_ping_timeout,
                    )
                    self.trade_workers[sym] = trw

    def _get_pm_for(self, chat_id: int) -> PositionManager:
        """Obtiene (o crea) el gestor de posiciones dedicado al chat indicado."""
        try:
            cid = int(chat_id)
        except Exception:
            cid = chat_id
        return self.pm_by_user.setdefault(cid, PositionManager())

    def _get_open_positions_for_chat(self, chat_id: int):
        """Devuelve la lista de posiciones abiertas asociadas al chat."""
        pmu = self._get_pm_for(chat_id)
        return pmu.list_open()

    def _get_stats_for_chat(self, chat_id: int):
        """Recupera las estadísticas consolidada de TP/SL del usuario."""
        pmu = self._get_pm_for(chat_id)
        return pmu.get_stats()

    async def tg_close_position(self, chat_id: int, symbol: str, interval: str, exit_price: float, closed_at: int) -> \
            Dict[str, Any]:
        """Cierra la posición del usuario (chat) para symbol+interval y devuelve el evento de cierre.

        - En futuros (linear) y si la ejecución real está habilitada, envía CLOSE a mercado (reduceOnly) vía Bybit.
        - En spot, ejecuta una venta a MARKET del activo disponible (qty) antes del cierre lógico.
        """
        sym = str(symbol).upper()
        tf = str(interval)
        pmu = self._get_pm_for(chat_id)
        # Resolver TF si viene 'ALL' y hay exactamente una posición abierta para el símbolo
        if tf == 'ALL':
            try:
                opens = [pp for pp in pmu.list_open(sym) if (pp.meta or {}).get('interval')]
            except Exception:
                opens = []
            if len(opens) == 1:
                tf = str((opens[0].meta or {}).get('interval'))
            else:
                raise ValueError("Selecciona la posición específica (TF) para cerrar")
        p = pmu.get_open(sym, tf)
        if p is None:
            raise ValueError(f"No hay posición abierta para {sym} (TF={tf})")
        od_msg = None
        # Calcular funding si aplica (linear) antes del cierre lógico, para incluirlo en PnL neto
        try:
            if self.cfg.execute_orders and getattr(self, 'trader', None) and str(self.cfg.market).lower() == 'linear':
                # Tomar ventana [entry_at, closed_at]
                try:
                    ent_s = int((p.meta or {}).get('entry_at'))
                except Exception:
                    ent_s = None
                if ent_s and int(closed_at):
                    start_ms = int(ent_s) * 1000 if ent_s < 10_000_000_000 else int(ent_s)
                    end_ms = int(closed_at) * 1000 if int(closed_at) < 10_000_000_000 else int(closed_at)
                    try:
                        fund = await asyncio.to_thread(self.trader.get_funding_fees, sym, start_ms, end_ms)
                        total_funding = float((fund or {}).get('total') or 0.0)
                        # Guardar en meta de la posición para que PM lo aplique al cerrar
                        if isinstance(p.meta, dict):
                            p.meta['funding_usdt'] = float(total_funding)
                            p.meta['funding_items'] = (fund or {}).get('items') or []
                            p.meta['funding_applied'] = True
                            p.meta['category'] = 'linear'
                        else:
                            p.meta = {'funding_usdt': float(total_funding),
                                      'funding_items': (fund or {}).get('items') or [], 'funding_applied': True,
                                      'category': 'linear', 'interval': tf}
                    except Exception:
                        logging.exception("No se pudo obtener funding para %s", sym)
        except Exception:
            logging.exception("Error preparando funding para cierre")
        # Ejecutar cierre real si aplica
        if self.cfg.execute_orders and getattr(self, 'trader', None):
            market = str(self.cfg.market).lower()
            if market == 'linear':
                try:
                    od = await self._validate_and_place(sym, {"symbol": sym, "interval": tf, "type": "CLOSE",
                                                              "price": float(exit_price), "closed_at": int(closed_at)})
                    if isinstance(od, dict):
                        od_msg = self._build_order_msg(od)
                except Exception:
                    logging.exception("Error ejecutando cierre real (linear) para %s %s", sym, tf)
            elif market == 'spot':
                try:
                    # 1) Cancelar órdenes abiertas spot (best-effort)
                    with contextlib.suppress(Exception):
                        await asyncio.to_thread(self.trader.cancel_all_orders, sym)
                    # 2) Determinar qty a vender: preferir meta.qty, si no usar balance disponible
                    qty = 0.0
                    try:
                        qty = float((p.meta or {}).get('qty') or 0.0)
                    except Exception:
                        qty = 0.0
                    if qty <= 0:
                        qty = await asyncio.to_thread(self.trader.get_spot_available_base, sym)
                    if qty is None or qty <= 0:
                        raise ValueError("No hay balance SPOT disponible para vender")
                    # 3) Ejecutar venta a MARKET en spot
                    resp = await asyncio.to_thread(self.trader.place_spot_market_sell, sym, float(qty))
                    # 4) Adjuntar detalles de la orden y fijar qty en meta si faltaba
                    try:
                        if isinstance(p.meta, dict):
                            if (p.meta.get('qty') is None) or float(p.meta.get('qty') or 0) <= 0:
                                p.meta['qty'] = float(qty)
                            p.meta['category'] = 'spot'
                        else:
                            p.meta = {'qty': float(qty), 'interval': tf, 'category': 'spot'}
                    except Exception:
                        pass
                    od_msg = {
                        'symbol': sym,
                        'category': 'spot',
                        'action': 'CLOSE',
                        'executed': True,
                        'side': 'SELL',
                        'orderType1': 'Market',
                        'liquidity': 'taker',
                        'qty': float(qty),
                        'resp': resp,
                    }
                except Exception as e:
                    logging.exception("Error ejecutando cierre real (spot) para %s %s", sym, tf)
                    # Propagar el error para que la UI de Telegram lo muestre y EVITAR cierre lógico
                    raise
        # Cierre lógico y cálculo de PnL/fees
        ev = pmu.close(sym, tf, exit_price=float(exit_price), closed_at=int(closed_at))
        if not ev:
            raise ValueError("No se pudo cerrar la posición (estado inconsistente)")
        if od_msg:
            ev["order_close"] = od_msg

        # Barrido final por si quedó remanente (lineal + ejecución habilitada)
        try:
            if self.cfg.execute_orders and getattr(self, 'trader', None) and str(self.cfg.market).lower() == 'linear':
                summary_flat = await asyncio.to_thread(self.trader.flatten_position, sym)
                ev.setdefault("order_close", {})
                ev["order_close"]["final_flatten"] = summary_flat
        except Exception:
            logging.exception("Barrido final post-close falló para %s", sym)

        # Liberar locks de símbolo tras cierre manual (best-effort)
        try:
            self._release_symbol_entry_lock(sym, 'BUY')
            self._release_symbol_entry_lock(sym, 'SELL')
        except Exception:
            pass
        return ev

    async def _maybe_execute_event_order(self, symbol: str, ev: dict, market: str, *, context: str) -> None:
        """Ejecuta (best-effort) TP/SL parciales en el exchange cuando corresponde.

        Args:
            symbol: Símbolo asociado al evento.
            ev: Evento generado por PositionManager.
            market: Mercado inferido (spot/linear).
            context: "tick" cuando proviene del ticker WS, "trade" cuando viene del stream de trades.
        """
        trader = getattr(self, 'trader', None)
        try:
            qty_ev = float(ev.get('qty') or 0.0)
        except Exception:
            qty_ev = 0.0
        if not (self.cfg.execute_orders and trader and qty_ev > 0):
            return
        ctx = str(context or '').lower()
        try:
            if hasattr(self.trader, 'set_category'):
                with contextlib.suppress(Exception):
                    self.trader.set_category(market)
            side_pos = str(ev.get('side') or '').lower()
            qty_to_exec = float(qty_ev)
            if market == 'linear':
                pos = await asyncio.to_thread(self.trader.get_position, symbol)
                exch_qty = 0.0
                if isinstance(pos, dict):
                    with contextlib.suppress(Exception):
                        exch_qty = float(pos.get('size') or pos.get('qty') or 0.0)
                if exch_qty > 0:
                    qty_to_exec = min(qty_to_exec, exch_qty)
                qty_step = None
                with contextlib.suppress(Exception):
                    filt = self.trader.get_symbol_filters(symbol)
                    lot = (filt or {}).get('lotSizeFilter') or {}
                    qty_step = lot.get('qtyStep') or lot.get('stepSize') or lot.get('basePrecision') or '0'
                if qty_step not in (None, '', '0'):
                    from decimal import Decimal, ROUND_DOWN
                    try:
                        qd = Decimal(str(qty_to_exec))
                        step = Decimal(str(qty_step))
                        if step > 0:
                            mul = (qd / step).to_integral_value(rounding=ROUND_DOWN)
                            qty_to_exec = float(mul * step)
                    except Exception:
                        pass
                if qty_to_exec <= 0:
                    if ctx == 'tick':
                        logging.warning(
                            "TP/TRAIL omitido: qty ajustada=0 para %s (evento=%.12f, pos=%.12f)",
                            symbol, float(qty_ev), float(exch_qty)
                        )
                    else:
                        logging.warning(
                            "TP/TRAIL omitido: qty ajustada=0 para %s (evento=%.12f)",
                            symbol, float(qty_ev)
                        )
                    if exch_qty > 0:
                        try:
                            order_side = 'SELL' if side_pos == 'long' else 'BUY'
                            qty_sweep = float(exch_qty)
                            try:
                                filt = self.trader.get_symbol_filters(symbol) or {}
                                lot = (filt.get('lotSizeFilter') or {})
                                step = lot.get('qtyStep') or lot.get('stepSize') or lot.get('basePrecision') or '0'
                                if step and step not in ('0', 0, None):
                                    from decimal import Decimal, ROUND_UP
                                    qty_sweep = float((Decimal(str(exch_qty)) / Decimal(str(step))).to_integral_value(
                                        rounding=ROUND_UP) * Decimal(str(step)))
                                    # enviar un poco más; reduceOnly recorta al tamaño disponible
                                    qty_sweep *= 1.03
                            except Exception:
                                pass
                            od = await asyncio.to_thread(
                                self.trader.place_reduce_only_market, symbol, order_side, float(qty_sweep)
                            )
                            ev.setdefault('order', {})
                            order_payload = {
                                'category': 'linear',
                                'executed': True,
                                'side': order_side,
                                'qty': float(qty_sweep),
                                'resp': od,
                            }
                            if ctx == 'tick':
                                order_payload.update({'orderType': 'Market', 'liquidity': 'taker'})
                            ev['order'] = order_payload
                            await self._attach_close_fee_to_event(symbol, ev)
                            if ctx == 'tick':
                                logging.info("Bybit reduce-only MARKET fallback (all) OK: %s", od)
                        except Exception:
                            if ctx == 'tick':
                                logging.exception("Error en fallback MARKET close-all para %s", symbol)
                            else:
                                logging.exception(
                                    "Error en fallback MARKET close-all (trade path) para %s", symbol
                                )
                                ev.setdefault('order', {})
                                ev['order'] = {
                                    'category': 'linear',
                                    'executed': False,
                                    'side': ('SELL' if side_pos == 'long' else 'BUY'),
                                    'qty': float(qty_to_exec),
                                    'reason': 'qty_to_exec==0 after step rounding/cap',
                                }
                    else:
                        ev.setdefault('order', {})
                        ev['order'] = {
                            'category': 'linear',
                            'executed': False,
                            'side': ('SELL' if side_pos == 'long' else 'BUY'),
                            'qty': float(qty_to_exec),
                            'reason': 'qty_to_exec==0 after step rounding/cap',
                        }
                else:
                    order_side = 'SELL' if side_pos == 'long' else 'BUY'
                    if ctx == 'tick':
                        logging.info(
                            "TP/TRAIL: market=linear side_pos=%s qty_ev=%.12f qty_exch=%.12f qty_exec=%.12f symbol=%s",
                            side_pos, float(qty_ev), float(exch_qty), float(qty_to_exec), symbol
                        )
                    od = await asyncio.to_thread(
                        self.trader.place_reduce_only_market, symbol, order_side, float(qty_to_exec)
                    )
                    ev.setdefault('order', {})
                    order_payload = {
                        'category': 'linear',
                        'executed': True,
                        'side': order_side,
                        'qty': float(qty_to_exec),
                        'resp': od,
                    }
                    if ctx == 'tick':
                        order_payload.update({'orderType': 'Market', 'liquidity': 'taker'})
                    ev['order'] = order_payload
                    await self._attach_close_fee_to_event(symbol, ev)
                    if ctx == 'tick':
                        logging.info("Bybit reduce-only MARKET OK: %s", od)
            elif market == 'spot' and side_pos == 'long':
                if ctx == 'tick':
                    logging.info("TP parcial SPOT SELL qty=%.12f %s", float(qty_to_exec), symbol)
                od = await asyncio.to_thread(
                    self.trader.place_spot_market_sell, symbol, float(qty_to_exec)
                )
                ev.setdefault('order', {})
                order_payload = {
                    'category': 'spot',
                    'executed': True,
                    'side': 'SELL',
                    'qty': float(qty_to_exec),
                    'resp': od,
                }
                if ctx == 'tick':
                    order_payload.update({'orderType': 'Market', 'liquidity': 'taker'})
                ev['order'] = order_payload
                await self._attach_close_fee_to_event(symbol, ev)
                if ctx == 'tick':
                    logging.info("SPOT SELL OK: %s", od)
        except Exception:
            if ctx == 'tick':
                logging.exception("Error ejecutando parcial/trailing real para %s", symbol)
            else:
                logging.exception("Error ejecutando parcial/trailing real (trade path) para %s", symbol)

    def _apply_offline_qty_defaults(self, ev: dict) -> None:
        """Completa cantidades estimadas cuando la ejecución real está deshabilitada.

        Mejora: en modo dry-run usamos la cantidad real de la posición (qty_init/qty_remain)
        para que los TP parciales muestren unidades reales en lugar de fracciones.
        """
        try:
            if self.cfg.execute_orders:
                return
            t_ev = str(ev.get('type') or '').upper()
            q = float(ev.get('qty') or 0.0)
            meta = ev.get('meta') or {}
            if q <= 0.0:
                try:
                    qty_init = float((meta or {}).get('qty_init') or (meta or {}).get('qty') or 0.0)
                except Exception:
                    qty_init = 0.0
                try:
                    qty_remain_meta = float((meta or {}).get('qty_remain') or 0.0)
                except Exception:
                    qty_remain_meta = 0.0
                if t_ev == 'TP_PARTIAL':
                    label = str(ev.get('label') or '').upper()
                    tp1_frac = float(meta.get('tp1_frac') or 0.5)
                    tp2_frac = float(meta.get('tp2_frac') or 0.25)
                    if qty_init > 0:
                        if label == 'TP1':
                            q_part = max(0.0, min(qty_init * float(tp1_frac), qty_init if qty_remain_meta <= 0 else qty_remain_meta))
                            ev['qty'] = float(q_part)
                            # actualizar remanente estimado
                            remain = (qty_remain_meta if qty_remain_meta > 0 else qty_init) - q_part
                            ev['qty_remain'] = max(0.0, float(remain))
                        elif label == 'TP2':
                            # Si ya descontamos TP1, usar qty_remain_meta como base
                            base = qty_remain_meta if qty_remain_meta > 0 else max(0.0, qty_init - qty_init * float(tp1_frac))
                            q_part = max(0.0, min(base, qty_init * float(tp2_frac)))
                            ev['qty'] = float(q_part)
                            ev['qty_remain'] = max(0.0, float(base - q_part))
                    else:
                        # Fallback a fracciones si no conocemos el tamaño
                        if label == 'TP1':
                            ev['qty'] = float(tp1_frac)
                            ev['qty_remain'] = max(0.0, 1.0 - float(tp1_frac))
                        elif label == 'TP2':
                            ev['qty'] = float(tp2_frac)
                            ev['qty_remain'] = max(0.0, 1.0 - float(tp1_frac) - float(tp2_frac))
                elif t_ev == 'TRAIL_STOP':
                    # Cierre total: usar el remanente si es conocido
                    if qty_remain_meta > 0:
                        ev['qty'] = float(qty_remain_meta)
                        ev['qty_remain'] = 0.0
                    elif qty_init > 0:
                        ev['qty'] = float(qty_init)
                        ev['qty_remain'] = 0.0
                    else:
                        ev['qty'] = 1.0
                        ev['qty_remain'] = 0.0
        except Exception:
            pass

    def _paper_active(self) -> bool:
        """Devuelve True si debemos usar capital ficticio y actualizar su balance."""
        try:
            return (not bool(getattr(self.cfg, 'execute_orders', False))) and bool(
                getattr(self.cfg, 'use_fake_capital_when_dry', True)
            )
        except Exception:
            return False

    def _paper_get_balance(self) -> float:
        """Obtiene el balance paper actual (inicializa desde cfg si no existe)."""
        try:
            bal = getattr(self, '_paper_balance', None)
            if bal is None:
                bal = float(getattr(self.cfg, 'fake_capital_usdt', 0.0) or 0.0)
                self._paper_balance = float(bal)
            return float(self._paper_balance)
        except Exception:
            return float(getattr(self.cfg, 'fake_capital_usdt', 0.0) or 0.0)

    def _paper_set_balance(self, value: float) -> float:
        """Actualiza balance paper y sincroniza cache visible de wallet."""
        try:
            v = max(0.0, float(value))
        except Exception:
            v = 0.0
        self._paper_balance = v
        # reflejar también en config y wallet cache para que Telegram lo vea
        try:
            self.cfg.fake_capital_usdt = float(v)
        except Exception:
            pass
        try:
            self._wallet_cache = {"accountType": "DRY", "total": float(v), "available": float(v)}
        except Exception:
            pass
        return v

    def _paper_apply_for_event(self, ev: dict) -> None:
        """Aplica el impacto del evento sobre el capital ficticio (si está activo).

        - TP_PARTIAL: usa pnl_part_bruto y fees_part_total si existen.
        - CLOSE: usa pnl_net si está, o bien pnl - fees + funding. Si no hay datos,
          intenta reconstruir PnL neto desde entry/exit/qty/side como fallback.
        Anota en meta: paper_delta y paper_balance.
        """
        try:
            if not self._paper_active():
                return
            t_ev = str(ev.get('type') or '').upper()
            meta = ev.get('meta') or {}
            delta = None
            if t_ev == 'TP_PARTIAL':
                try:
                    pnl_part = float(ev.get('pnl_part_bruto') or 0.0)
                except Exception:
                    pnl_part = 0.0
                try:
                    fees = float(ev.get('fees_part_total') or 0.0)
                except Exception:
                    fees = 0.0
                delta = float(pnl_part - fees)
            elif t_ev == 'CLOSE':
                try:
                    if ev.get('pnl_net') is not None:
                        pnl_net_all = float(ev.get('pnl_net'))
                    else:
                        pnl = float(ev.get('pnl') or 0.0)
                        fees = float(ev.get('fees') or 0.0)
                        funding = float(ev.get('funding') or 0.0)
                        pnl_net_all = float(pnl - fees + funding)
                except Exception:
                    pnl_net_all = None

                # Fallback extra para backtesting: reconstruir desde entry/exit/qty/side
                if pnl_net_all is None:
                    try:
                        entry = float(ev.get('entry'))
                        exit_ = float(ev.get('exit'))
                        # elegir cantidad a cerrar
                        qty_val = None
                        for qc in [
                            ev.get('qty'),
                            ev.get('qty_closed'),
                            (meta or {}).get('qty_closed'),
                            (meta or {}).get('qty'),
                        ]:
                            try:
                                if qc is not None:
                                    qty_val = float(qc)
                                    break
                            except Exception:
                                continue
                        if qty_val is None:
                            qty_val = 0.0
                        side = str(ev.get('side') or 'long').lower()
                        gross = (exit_ - entry) * qty_val if side == 'long' else (entry - exit_) * qty_val
                        fees = float(ev.get('fees') or 0.0)
                        funding = float(ev.get('funding') or 0.0)
                        pnl_net_all = float(gross - fees + funding)
                    except Exception:
                        pnl_net_all = None

                if pnl_net_all is None:
                    delta = None
                else:
                    # Evitar doble conteo: restar lo ya realizado en parciales (neto)
                    try:
                        meta2 = ev.get('meta') or {}
                        partial_bruto = float(meta2.get('partial_pnl_bruto') or 0.0)
                        partial_fees_tot = float(meta2.get('partial_fees_total') or 0.0)
                        partial_net = float(partial_bruto - partial_fees_tot)
                    except Exception:
                        partial_net = 0.0
                    delta = float(pnl_net_all - partial_net)
            if delta is None:
                return
            cur = self._paper_get_balance()
            new_bal = self._paper_set_balance(cur + float(delta))
            # anotar en meta para que Telegram lo muestre
            try:
                meta = dict(meta)
                meta['paper_delta'] = float(delta)
                meta['paper_balance'] = float(new_bal)
                ev['meta'] = meta
            except Exception:
                pass
        except Exception:
            pass

    async def _notify_trade_event(self, cid: int, symbol: str, ev: dict) -> None:
        """Envía la notificación correspondiente al evento TP/SL."""
        # Aplicar paper accounting si procede antes de notificar
        with contextlib.suppress(Exception):
            self._paper_apply_for_event(ev)
        text = self.notifier.fmt_tp_sl(ev) if hasattr(self.notifier, 'fmt_tp_sl') else str(ev)
        try:
            meta_ev = ev.get('meta') or {}
            interval_ev = str(meta_ev.get('interval') or 'ALL')
            op_id = meta_ev.get('entry_at')
        except Exception:
            interval_ev = 'ALL'
            op_id = None
        try:
            if hasattr(self.notifier, 'create_and_send_candle_chart'):
                if op_id is not None and hasattr(self.notifier, 'send_photo_to_chat_thread'):
                    thread_key = f"TRADE:{symbol.upper()}:{interval_ev}:{op_id}"
                    await self.notifier.create_and_send_candle_chart(cid, ev, thread_key, caption=text)
                else:
                    await self.notifier.create_and_send_candle_chart(cid, ev, None, caption=text)
            else:
                if hasattr(self.notifier, 'send_to_chat_thread') and op_id is not None:
                    thread_key = f"TRADE:{symbol.upper()}:{interval_ev}:{op_id}"
                    await self.notifier.send_to_chat_thread(cid, thread_key, text)
                elif hasattr(self.notifier, 'send_to_chat'):
                    await self.notifier.send_to_chat(cid, text)
                else:
                    await self.notifier.send_text(text)
        except Exception:
            try:
                if hasattr(self.notifier, 'send_to_chat_thread') and op_id is not None:
                    thread_key = f"TRADE:{symbol.upper()}:{interval_ev}:{op_id}"
                    await self.notifier.send_to_chat_thread(cid, thread_key, text)
                elif hasattr(self.notifier, 'send_to_chat'):
                    await self.notifier.send_to_chat(cid, text)
                else:
                    await self.notifier.send_text(text)
            except Exception:
                pass

    async def _on_tick_price(self, symbol: str, last: float, bid: float, ask: float):
        """Callback desde TickerWorker para evaluar TP/SL con bid/ask.

        Args:
            symbol: Símbolo en mayúsculas.
            last: Último precio o precio medio.
            bid: Mejor precio de compra.
            ask: Mejor precio de venta.
        """
        # Guardar último precio en vivo para snapshots
        try:
            self.last_prices[str(symbol).upper()] = float(last)
        except Exception:
            pass
        # Evaluar TPs/Trailing por usuario si está implementado en PositionManager
        for cid, pmu in list(self.pm_by_user.items()):
            events = pmu.on_price(symbol, last, bid, ask)
            for ev in events:
                # Filtrar TRAIL_UPDATE para evitar spam; mantener solo TP parciales y cierres
                try:
                    if str(ev.get('type') or '').upper() == 'TRAIL_UPDATE':
                        # solo actualizar meta/UI bajo demanda
                        continue
                except Exception:
                    pass
                # Ejecutar parcial/close reales si procede
                # Determinar mercado a usar: evento -> meta.category -> cfg.market
                try:
                    market = str(
                        (ev.get('market'))
                        or ((ev.get('meta') or {}).get('category'))
                        or self.cfg.market
                    ).lower()
                except Exception:
                    market = 'spot'
                await self._maybe_execute_event_order(symbol, ev, market, context="tick")
                # Si TRAIL_STOP implica cierre completo, cerrar lógicamente la posición
                try:
                    if ev.get('type') == 'TRAIL_STOP':
                        # Determinar TF desde meta
                        interval = str(((ev.get('meta') or {}).get('interval')) or 'ALL')
                        close_ev = pmu.close(symbol.upper(), interval, exit_price=float(last),
                                             closed_at=int(time.time()))
                        if close_ev:
                            # Marcar motivo de cierre por trailing stop
                            try:
                                close_ev['reason'] = 'TRAIL_STOP'
                            except Exception:
                                pass
                            # Adjuntar orden ejecutada si hay
                            if ev.get('order'):
                                close_ev['order'] = ev['order']
                            # Barrido final (lineal) para garantizar 100%
                            try:
                                if self.cfg.execute_orders and getattr(self, 'trader', None) and str(
                                        self.cfg.market).lower() == 'linear':
                                    summary_flat = await asyncio.to_thread(self.trader.flatten_position, symbol.upper())
                                    close_ev.setdefault('order', {})
                                    close_ev['order']['final_flatten'] = summary_flat
                            except Exception:
                                logging.exception("Barrido final post-TRAIL_STOP falló para %s", symbol)
                            # Actualizar capital ficticio (si aplica) antes de notificar
                            with contextlib.suppress(Exception):
                                self._paper_apply_for_event(close_ev)
                            # Notificar cierre
                            msg = self.notifier.fmt_close(close_ev) if hasattr(self.notifier, 'fmt_close') else str(
                                close_ev)
                            # Thread por operación (símbolo+TF+entry_at)
                            try:
                                op_id = (close_ev.get('meta') or {}).get('entry_at')
                            except Exception:
                                op_id = None
                            if op_id is not None:
                                thread_key = f"TRADE:{symbol.upper()}:{interval}:{op_id}"
                            else:
                                thread_key = f"TRADE:{symbol.upper()}:{interval}"
                            # Enviar álbum de cierre (gráfica + card) con la descripción del cierre
                            try:
                                if hasattr(self.notifier, 'create_and_send_close_album'):
                                    await self.notifier.create_and_send_close_album(cid, close_ev, thread_key,
                                                                                    caption=msg)
                                    with contextlib.suppress(Exception):
                                        if hasattr(self.notifier, 'record_trade'):
                                            self.notifier.record_trade(cid, close_ev)
                                elif hasattr(self.notifier, 'create_and_send_trade_card') and hasattr(self.notifier,
                                                                                                      'create_and_send_candle_chart'):
                                    # Fallback: enviar ambas imágenes por separado, usando el mensaje de cierre solo en la primera
                                    await self.notifier.create_and_send_candle_chart(cid, close_ev, thread_key,
                                                                                     caption=msg)
                                    await self.notifier.create_and_send_trade_card(cid, close_ev, thread_key,
                                                                                   caption=None)
                                    with contextlib.suppress(Exception):
                                        if hasattr(self.notifier, 'record_trade'):
                                            self.notifier.record_trade(cid, close_ev)
                                else:
                                    # Fallback: enviar texto si no hay soporte de imagen
                                    if hasattr(self.notifier, 'send_to_chat_thread'):
                                        await self.notifier.send_to_chat_thread(cid, thread_key, msg)
                                    elif hasattr(self.notifier, 'send_to_chat'):
                                        await self.notifier.send_to_chat(cid, msg)
                                    else:
                                        await self.notifier.send_text(msg)
                                    with contextlib.suppress(Exception):
                                        if hasattr(self.notifier, 'record_trade'):
                                            self.notifier.record_trade(cid, close_ev)
                            except Exception:
                                # En error al crear/enviar imagen, enviar texto como respaldo
                                try:
                                    if hasattr(self.notifier, 'send_to_chat_thread'):
                                        await self.notifier.send_to_chat_thread(cid, thread_key, msg)
                                    elif hasattr(self.notifier, 'send_to_chat'):
                                        await self.notifier.send_to_chat(cid, msg)
                                    else:
                                        await self.notifier.send_text(msg)
                                except Exception:
                                    pass
                            # Activar guardado de reentrada para esa dirección
                            try:
                                dir_key = 'BUY' if str(close_ev.get('side')).lower() == 'long' else 'SELL'
                                self._set_reentry_guard(symbol.upper(), interval, dir_key)
                            except Exception:
                                pass
                        continue  # ya notificado cierre; no imprimir TP msg
                except Exception:
                    logging.exception("Error cerrando lógicamente por TRAIL_STOP para %s", symbol)
                self._apply_offline_qty_defaults(ev)
                await self._notify_trade_event(cid, symbol, ev)
        # Alimentar motor de alertas con precios en vivo
        if getattr(self, 'alerts', None):
            try:
                await self.alerts.on_price(symbol, float(last))
            except Exception:
                pass

    async def _on_trade_price(self, symbol: str, last: float):
        """Callback desde TradeWorker para evaluar TP/SL usando trades públicos.

        Args:
            symbol: Símbolo en mayúsculas.
            last: Precio del último trade.
        """
        # Evaluar TP/SL por usuario si está implementado en PositionManager
        for cid, pmu in list(self.pm_by_user.items()):
            events = pmu.on_price(symbol, last, bid=None, ask=None)
            for ev in events:
                # Filtrar TRAIL_UPDATE para evitar spam; mantener solo TP parciales y cierres
                try:
                    if str(ev.get('type') or '').upper() == 'TRAIL_UPDATE':
                        continue
                except Exception:
                    pass
                # Ejecutar parcial/close reales si procede ANTES de notificar
                try:
                    market = str(
                        (ev.get('market'))
                        or ((ev.get('meta') or {}).get('category'))
                        or self.cfg.market
                    ).lower()
                except Exception:
                    market = 'spot'
                await self._maybe_execute_event_order(symbol, ev, market, context="trade")
                # Si es TRAIL_STOP, cerrar lógicamente la posición y notificar cierre una sola vez
                try:
                    if ev.get('type') == 'TRAIL_STOP':
                        interval = str(((ev.get('meta') or {}).get('interval')) or 'ALL')
                        close_ev = pmu.close(symbol.upper(), interval, exit_price=float(last),
                                             closed_at=int(time.time()))
                        if close_ev:
                            # Marcar motivo de cierre por trailing stop
                            try:
                                close_ev['reason'] = 'TRAIL_STOP'
                            except Exception:
                                pass
                            # Adjuntar orden ejecutada si hay
                            if ev.get('order'):
                                close_ev['order'] = ev['order']
                            # Actualizar capital ficticio (si aplica) antes de notificar
                            with contextlib.suppress(Exception):
                                self._paper_apply_for_event(close_ev)
                            # Notificar cierre (álbum si está disponible)
                            msg = self.notifier.fmt_close(close_ev) if hasattr(self.notifier, 'fmt_close') else str(
                                close_ev)
                            try:
                                op_id = (close_ev.get('meta') or {}).get('entry_at')
                            except Exception:
                                op_id = None
                            if op_id is not None:
                                thread_key = f"TRADE:{symbol.upper()}:{interval}:{op_id}"
                            else:
                                thread_key = f"TRADE:{symbol.upper()}:{interval}"
                            try:
                                if hasattr(self.notifier, 'create_and_send_close_album'):
                                    await self.notifier.create_and_send_close_album(cid, close_ev, thread_key,
                                                                                    caption=msg)
                                    with contextlib.suppress(Exception):
                                        if hasattr(self.notifier, 'record_trade'):
                                            self.notifier.record_trade(cid, close_ev)
                                elif hasattr(self.notifier, 'create_and_send_trade_card') and hasattr(self.notifier,
                                                                                                      'create_and_send_candle_chart'):
                                    # Fallback: enviar ambas imágenes por separado
                                    await self.notifier.create_and_send_candle_chart(cid, close_ev, thread_key,
                                                                                     caption=msg)
                                    await self.notifier.create_and_send_trade_card(cid, close_ev, thread_key,
                                                                                   caption=None)
                                    with contextlib.suppress(Exception):
                                        if hasattr(self.notifier, 'record_trade'):
                                            self.notifier.record_trade(cid, close_ev)
                                else:
                                    # Fallback: enviar texto
                                    if hasattr(self.notifier, 'send_to_chat_thread'):
                                        await self.notifier.send_to_chat_thread(cid, thread_key, msg)
                                    elif hasattr(self.notifier, 'send_to_chat'):
                                        await self.notifier.send_to_chat(cid, msg)
                                    else:
                                        await self.notifier.send_text(msg)
                                    with contextlib.suppress(Exception):
                                        if hasattr(self.notifier, 'record_trade'):
                                            self.notifier.record_trade(cid, close_ev)
                            except Exception:
                                # En error al crear/enviar imagen, enviar texto como respaldo
                                try:
                                    if hasattr(self.notifier, 'send_to_chat_thread'):
                                        await self.notifier.send_to_chat_thread(cid, thread_key, msg)
                                    elif hasattr(self.notifier, 'send_to_chat'):
                                        await self.notifier.send_to_chat(cid, msg)
                                    else:
                                        await self.notifier.send_text(msg)
                                except Exception:
                                    pass
                            # Activar guardado de reentrada para esa dirección
                            try:
                                dir_key = 'BUY' if str(close_ev.get('side')).lower() == 'long' else 'SELL'
                                self._set_reentry_guard(symbol.upper(), interval, dir_key)
                            except Exception:
                                pass
                        # En cualquier caso, no enviar el mensaje genérico de TRAIL_STOP para evitar duplicados
                        continue
                except Exception:
                    logging.exception("Error cerrando lógicamente por TRAIL_STOP (trade path) para %s", symbol)
                self._apply_offline_qty_defaults(ev)
                await self._notify_trade_event(cid, symbol, ev)

    # ===== Telegram callbacks (configuración avanzada) =====
    async def tg_get_wallet_overview(self) -> Dict[str, Any]:
        """Obtiene el resumen de billetera para responder a un comando de Telegram.

        En modo dry-run (execute_orders=False) y si está habilitado el capital ficticio,
        retorna el capital ficticio como total/disponible para que la UI refleje el "paper".
        """
        exec_on = bool(getattr(self.cfg, 'execute_orders', False))
        use_fake = (not exec_on) and bool(getattr(self.cfg, 'use_fake_capital_when_dry', True))
        fake_cap = float(getattr(self.cfg, 'fake_capital_usdt', 0.0) or 0.0)
        if use_fake:
            # Reflejar capital ficticio como si fuera el total/disponible
            ov = {"accountType": "DRY", "total": fake_cap, "available": fake_cap}
            self._wallet_cache = ov
            return ov
        if getattr(self, 'trader', None):
            try:
                wb = await asyncio.to_thread(self.trader.get_wallet_overview)
                self._wallet_cache = wb
                return wb
            except Exception:
                pass
        # Fallback al cache si existe
        try:
            if isinstance(getattr(self, '_wallet_cache', None), dict):
                return dict(self._wallet_cache)
        except Exception:
            pass
        return {"accountType": "N/A", "total": 0.0, "available": 0.0}

    async def tg_get_unified_balances(self) -> List[Dict[str, Any]]:
        """Lista balances por moneda de la cuenta UNIFIED (para Telegram)."""
        if getattr(self, 'trader', None):
            try:
                items = await asyncio.to_thread(self.trader.get_unified_balances)
                return items or []
            except Exception:
                pass
        return []

    async def tg_spot_sell_base(self, symbol: str, qty: float) -> Dict[str, Any]:
        """Vende a mercado en Spot usando cantidad base (p. ej., vender 0.5 BTC en BTCUSDT)."""
        sym = str(symbol or "").upper()
        try:
            q = float(qty)
        except Exception:
            q = 0.0
        if q <= 0:
            return {"executed": False, "action": "SPOT_SELL", "symbol": sym, "error": "qty_invalid"}
        if not self.cfg.execute_orders or not getattr(self, 'trader', None):
            return {"executed": False, "action": "SPOT_SELL", "symbol": sym, "qty": q, "reason": "EXEC_DISABLED"}
        try:
            resp = await asyncio.to_thread(self.trader.place_spot_market_sell, sym, q)
            return {"executed": True, "action": "SPOT_SELL", "symbol": sym, "qty": q, "resp": resp, "category": "spot"}
        except Exception as e:
            return {"executed": False, "action": "SPOT_SELL", "symbol": sym, "qty": q, "error": str(e)}

    async def _set_leverage_bulk(self, symbols: List[str], leverage: int, max_concurrency: int = 6,
                                 batch_size: int = 5, batch_sleep: float = 0.2) -> Dict[str, dict]:
        """Aplica apalancamiento en paralelo (best-effort) con límite de concurrencia y en lotes.
        Devuelve un dict por símbolo con el resultado devuelto por pybit o el error capturado.
        """
        sem = asyncio.Semaphore(max_concurrency)
        results: Dict[str, dict] = {}

        async def worker(sym: str):
            """Aplica el cambio de apalancamiento para un símbolo dentro del lote."""
            try:
                async with sem:
                    res = await asyncio.to_thread(self.trader.set_leverage, sym, int(leverage))
                    if isinstance(res, dict):
                        results[sym] = res
                    else:
                        results[sym] = {"ok": True, "resp": res}
            except Exception as e:
                results[sym] = {"error": str(e)}
                with contextlib.suppress(Exception):
                    logging.info("set_leverage fallo para %s: %s", sym, e)

        # procesar en lotes pequeños para ser más conservadores con rate limits
        for i in range(0, len(symbols), max(1, int(batch_size))):
            batch = symbols[i:i + max(1, int(batch_size))]
            tasks = [asyncio.create_task(worker(sym)) for sym in batch]
            await asyncio.gather(*tasks, return_exceptions=True)
            # pequeña pausa entre lotes
            await asyncio.sleep(max(0.0, float(batch_sleep)))
        return results

    async def tg_set_market_and_leverage(self, market: str, leverage: int | None) -> Tuple[str, int]:
        """Actualiza mercado y apalancamiento global a petición desde Telegram."""
        m = str(market or self.cfg.market).lower()
        if m not in {"spot", "linear"}:
            m = "spot"
        self.cfg.market = m
        # Asegurar trader
        if not getattr(self, 'trader', None):
            if self.cfg.execute_orders and self.cfg.bybit_api_key and self.cfg.bybit_api_secret:
                try:
                    self.trader = BybitTrader(
                        api_key=self.cfg.bybit_api_key,
                        api_secret=self.cfg.bybit_api_secret,
                        testnet=self.cfg.bybit_testnet,
                        category=m,
                    )
                except Exception:
                    logging.exception("No se pudo inicializar BybitTrader al cambiar de mercado")
        # Cambiar categoría si hay trader
        if getattr(self, 'trader', None):
            with contextlib.suppress(Exception):
                self.trader.set_category(m)
        # Establecer leverage preferido
        if leverage is not None:
            try:
                self.cfg.futures_leverage = int(leverage)
            except Exception:
                pass
            # Aplicar a todos los símbolos si estamos en Futuros y hay trader y ejecución
            if str(self.cfg.market).lower() == "linear" and self.cfg.execute_orders:
                # Asegurar trader
                if not getattr(self, 'trader', None):
                    if self.cfg.bybit_api_key and self.cfg.bybit_api_secret:
                        try:
                            self.trader = BybitTrader(
                                api_key=self.cfg.bybit_api_key,
                                api_secret=self.cfg.bybit_api_secret,
                                testnet=self.cfg.bybit_testnet,
                                category="linear",
                            )
                        except Exception:
                            logging.exception("No se pudo inicializar BybitTrader para establecer leverage")
                # Aplicar Best-effort por todos los símbolos en paralelo (lotes)
                if getattr(self, 'trader', None):
                    symbols = list((self.cfg.symbols_by_tf or {}).keys())
                    lev = int(getattr(self.cfg, 'futures_leverage', 10))

                    # Notificación a Telegram: mensaje de progreso
                    progress_thread = "CFG:LEV"
                    target_chat_ids: List[int] = []
                    try:
                        if hasattr(self, 'notifier') and getattr(self.notifier, 'chat_ids', None):
                            target_chat_ids = list(self.notifier.chat_ids)
                            if target_chat_ids:
                                for cid in target_chat_ids:
                                    # Enviar inmediatamente y registrar como último del hilo para poder editar
                                    if hasattr(self.notifier, '_send_and_pin_to_thread'):
                                        with contextlib.suppress(Exception):
                                            await self.notifier._send_and_pin_to_thread(
                                                cid, progress_thread,
                                                f"⚙️ Aplicando leverage a {len(symbols)} símbolos…")
                                    elif hasattr(self.notifier, 'send_to_chat_thread'):
                                        with contextlib.suppress(Exception):
                                            await self.notifier.send_to_chat_thread(
                                                cid, progress_thread,
                                                f"⚙️ Aplicando leverage a {len(symbols)} símbolos…")
                                    elif hasattr(self.notifier, 'send_to_chat'):
                                        with contextlib.suppress(Exception):
                                            await self.notifier.send_to_chat(cid,
                                                                             f"⚙️ Aplicando leverage a {len(symbols)} símbolos…")
                    except Exception:
                        pass

                    results = await self._set_leverage_bulk(symbols, lev, max_concurrency=6, batch_size=5,
                                                            batch_sleep=0.2)

                    # Resumen ok/fail y registro de errores para reintento manual
                    ok = sum(1 for r in results.values() if isinstance(r, dict) and not r.get('error'))
                    fail = len(results) - ok
                    failed_syms = [s for s, r in results.items() if isinstance(r, dict) and r.get('error')]
                    if failed_syms:
                        logging.warning("set_leverage paralelo: errores en símbolos: %s", ", ".join(failed_syms))
                    try:
                        logging.info("set_leverage paralelo: ok=%s fail=%s", ok, fail)
                    except Exception:
                        pass

                    # Editar mensaje en Telegram con el resumen o enviar uno nuevo si no se puede editar
                    if target_chat_ids:
                        summary = (
                                f"✅ Apalancamiento {lev}x aplicado: ok={ok} • fail={fail}" +
                                ("\n❗ Fallaron: " + ", ".join(failed_syms) if failed_syms else "")
                        )
                        for cid in target_chat_ids:
                            edited = False
                            try:
                                if hasattr(self.notifier, 'bot') and hasattr(self.notifier, '_last_msg_by_chat_thread'):
                                    mid = None
                                    with contextlib.suppress(Exception):
                                        mid = self.notifier._last_msg_by_chat_thread.get(cid, {}).get(progress_thread)
                                    if isinstance(mid, int):
                                        with contextlib.suppress(Exception):
                                            await self.notifier.bot.edit_message_text(summary, cid, mid,
                                                                                      parse_mode="HTML")
                                            edited = True
                            except Exception:
                                edited = False
                            if not edited:
                                # fallback: enviar mensaje nuevo
                                with contextlib.suppress(Exception):
                                    if hasattr(self.notifier, 'send_to_chat_thread'):
                                        await self.notifier.send_to_chat_thread(cid, progress_thread, summary)
                                    elif hasattr(self.notifier, 'send_to_chat'):
                                        await self.notifier.send_to_chat(cid, summary)

        # Refrescar balance cache
        with contextlib.suppress(Exception):
            wb = await asyncio.to_thread(self.trader.get_wallet_overview)
            self._wallet_cache = wb
        # Actualizar suscripción del WS privado de ejecuciones al nuevo mercado
        try:
            pew = getattr(self, '_private_exec_worker', None)
            if pew is not None and hasattr(pew, 'set_category'):
                with contextlib.suppress(Exception):
                    await pew.set_category(self.cfg.market)
        except Exception:
            pass
        return self.cfg.market, int(getattr(self.cfg, 'futures_leverage', 10))

    async def tg_set_margin_mode(self, mode: str) -> str:
        """Actualiza el modo de margen preferido y lo aplica en Bybit.
        - Para cuentas Classic/UTA1.0 (alcance por símbolo): usa switch_margin_mode(symbol).
        - Para UTA2.0 (alcance por cuenta): usa set_account_margin_mode(REGULAR_MARGIN|PORTFOLIO_MARGIN).
        """
        m = str(mode or getattr(self.cfg, 'futures_margin_mode', 'isolated')).lower().strip()
        if m not in {"isolated", "cross"}:
            m = "isolated"
        self.cfg.futures_margin_mode = m
        # Solo aplica si hay ejecución y mercado lineal
        if not self.cfg.execute_orders or str(self.cfg.market).lower() != "linear":
            return m
        # Asegurar trader
        if not getattr(self, 'trader', None):
            if self.cfg.bybit_api_key and self.cfg.bybit_api_secret:
                try:
                    self.trader = BybitTrader(
                        api_key=self.cfg.bybit_api_key,
                        api_secret=self.cfg.bybit_api_secret,
                        testnet=self.cfg.bybit_testnet,
                        category=str(self.cfg.market).lower(),
                    )
                except Exception:
                    logging.exception("No se pudo inicializar BybitTrader para cambiar modo de margen")
                    return m
        # Decidir alcance usando el perfil de la cuenta
        try:
            scope = await asyncio.to_thread(self.trader.margin_switch_scope)
        except Exception:
            scope = "symbol"
        if scope == "account":
            # Siempre forzar cuenta en REGULAR y NUNCA cambiar a PORTFOLIO
            try:
                await asyncio.to_thread(self.trader.set_account_margin_mode, "REGULAR_MARGIN")
            except Exception:
                logging.info("set_account_margin_mode a REGULAR fallo (best-effort)")
            # No retornamos aquí: continuamos best-effort con cambio por símbolo si aplica
        # Alcance por símbolo: aplicar a los símbolos configurados (best-effort)
        symbols = list((self.cfg.symbols_by_tf or {}).keys())
        for sym in symbols:
            try:
                res = await asyncio.to_thread(self.trader.switch_margin_mode, sym, m,
                                              int(getattr(self.cfg, 'futures_leverage', 10)))
                # Si la cuenta es UNIFIED y Bybit prohíbe el cambio, no seguir iterando
                if isinstance(res, dict) and (res.get("note") == "unified_forbidden" or res.get(
                        "reason") == "margin_switch_forbidden_unified"):
                    break
            except Exception:
                logging.info("switch_margin_mode fallo para %s (best-effort)", sym)
                continue
        return m

    async def tg_set_order_pct(self, pct: float) -> float:
        """Ajusta el porcentaje de capital a utilizar por operación vía Telegram."""
        try:
            v = float(pct)
        except Exception:
            v = getattr(self.cfg, 'order_pct', 0.01)
        # clamp 0.001 - 1.0
        v = max(0.001, min(1.0, v))
        self.cfg.order_pct = v
        return v

    async def tg_set_execute_orders(self, enabled: bool) -> bool:
        """Activa/Desactiva ejecución real de órdenes. Bloquea activar sin credenciales válidas."""
        try:
            want = bool(enabled)
            api_key = (self.cfg.bybit_api_key or "").strip()
            api_secret = (self.cfg.bybit_api_secret or "").strip()
            market = str(self.cfg.market).lower()
            market_ok = market in {"spot", "linear"}
            if want:
                # Validar credenciales antes de activar
                if not api_key or not api_secret or not market_ok:
                    self.cfg.execute_orders = False
                    logging.warning(
                        "No se puede activar ejecución real: faltan credenciales de Bybit o market inválido.")
                    return False
                # Activar y preparar trader
                self.cfg.execute_orders = True
                if not getattr(self, 'trader', None):
                    try:
                        self.trader = BybitTrader(
                            api_key=api_key,
                            api_secret=api_secret,
                            testnet=self.cfg.bybit_testnet,
                            category=market,
                        )
                        # Refrescar balance cache (best-effort)
                        with contextlib.suppress(Exception):
                            wb = await asyncio.to_thread(self.trader.get_wallet_overview)
                            self._wallet_cache = wb
                    except Exception:
                        logging.exception("No se pudo inicializar BybitTrader al habilitar ejecución")
                        self.cfg.execute_orders = False
                        return False
                else:
                    # ajustar categoría si cambió
                    with contextlib.suppress(Exception):
                        self.trader.set_category(market)
                return True
            else:
                # Desactivar
                self.cfg.execute_orders = False
                # Opcional: reflejar capital ficticio en cache cuando estamos en modo dry-run
                try:
                    if bool(getattr(self.cfg, 'use_fake_capital_when_dry', True)):
                        self._wallet_cache = {'total': float(getattr(self.cfg, 'fake_capital_usdt', 0.0) or 0.0)}
                except Exception:
                    pass
                return False
        except Exception:
            logging.exception("tg_set_execute_orders error")
            return bool(getattr(self.cfg, 'execute_orders', False))

    async def tg_get_current_settings(self) -> Dict[str, Any]:
        """Arma un snapshot de configuración para responder a Telegram.

        Incluye información de capital ficticio y la fuente de capital efectiva usada
        para el sizing por porcentaje.
        """
        # Valores base desde config
        market = str(self.cfg.market).lower()
        order_pct = float(getattr(self.cfg, 'order_pct', 0.01))
        lev = int(getattr(self.cfg, 'futures_leverage', 10))
        mmode = str(getattr(self.cfg, 'futures_margin_mode', 'isolated')).lower()
        exec_on = bool(getattr(self.cfg, 'execute_orders', False))
        # Capital ficticio (paper)
        fake_cap = float(getattr(self.cfg, 'fake_capital_usdt', 0.0) or 0.0)
        use_fake_when_dry = bool(getattr(self.cfg, 'use_fake_capital_when_dry', True))
        # Wallet cache (best-effort, no llamada de red aquí)
        try:
            wallet_total = float((getattr(self, '_wallet_cache', None) or {}).get('total', 0.0))
        except Exception:
            wallet_total = 0.0
        # Decidir fuente efectiva
        use_fake_now = (not exec_on) and use_fake_when_dry
        effective_total_usd = float(fake_cap if use_fake_now else wallet_total)
        effective_source = 'fake' if use_fake_now else 'real'
        # Trailing/TP settings
        trailing_type = str(getattr(self.cfg, 'trailing_type', 'percent')).lower()
        trail_pct = float(getattr(self.cfg, 'trail_pct', 0.015))
        chand_k = float(getattr(self.cfg, 'chandelier_k', 3.0))
        chand_period = int(getattr(self.cfg, 'chandelier_period', 14))
        tp1_pct = float(getattr(self.cfg, 'tp1_pct', 0.02))
        tp2_pct = float(getattr(self.cfg, 'tp2_pct', 0.05))
        tp1_frac = float(getattr(self.cfg, 'tp1_frac', 0.5))
        tp2_frac = float(getattr(self.cfg, 'tp2_frac', 0.25))
        # Si es futuros y tenemos trader, intentar leer el modo real desde la cuenta
        scope = None
        if market == "linear" and getattr(self, 'trader', None):
            try:
                # Mantener el alcance detectado pero no sobreescribir mmode con REGULAR/PORTFOLIO
                scope = await asyncio.to_thread(self.trader.margin_switch_scope)
            except Exception:
                scope = None
        return {
            "market": market,
            "order_pct": order_pct,
            "futures_leverage": lev,
            "futures_margin_mode": mmode,
            "futures_margin_scope": scope,
            "execute_orders": exec_on,
            # Capital ficticio (paper)
            "fake_capital_usdt": fake_cap,
            "use_fake_capital_when_dry": use_fake_when_dry,
            "effective_total_usd": effective_total_usd,
            "effective_capital_source": effective_source,
            # trailing
            "trailing_type": trailing_type,
            "trail_pct": trail_pct,
            "chandelier_k": chand_k,
            "chandelier_period": chand_period,
            # EMA55/BE/clamp tunables
            "ema55_trail_init_pct": float(getattr(self.cfg, 'ema55_trail_init_pct', 0.015)),
            "ema55_trail_pre_tp1_pct": float(getattr(self.cfg, 'ema55_trail_pre_tp1_pct', 0.005)),
            "entry_clamp_pre_tp1_pct": float(getattr(self.cfg, 'entry_clamp_pre_tp1_pct', 0.0005)),
            "be_offset_pct": float(getattr(self.cfg, 'be_offset_pct', 0.002)),
            # partial TPs
            "tp1_pct": tp1_pct,
            "tp2_pct": tp2_pct,
            "tp1_frac": tp1_frac,
            "tp2_frac": tp2_frac,
        }

    async def list_live_linear_position_symbols(self) -> list[tuple[str, str]]:
        """Retorna lista de (symbol, side) con posiciones abiertas reales en Bybit (linear).
        Incluye símbolos seguidos y, si no hay ninguno, hace fallback a consulta global.
        """
        if not getattr(self, 'trader', None) or str(self.cfg.market).lower() != 'linear':
            return []
        out: list[tuple[str, str]] = []
        seen: set[str] = set()
        # 1) Iterar símbolos actualmente en seguimiento
        for sym in sorted(self.symbol_refs.keys()):
            try:
                info = await asyncio.to_thread(self.trader.get_position, sym)
            except Exception:
                info = None
            items = (info or {}).get('result', {}).get('list') or (info or {}).get('list') or []
            for it in items:
                try:
                    sz = float(it.get('size') or it.get('positionQty') or it.get('qty') or 0)
                except Exception:
                    sz = 0.0
                if sz and sz > 0:
                    side_raw = (it.get('side') or it.get('positionSide') or '').strip().lower()
                    side = 'long' if side_raw.startswith('buy') or side_raw.startswith('long') else 'short'
                    out.append((sym, side))
                    seen.add(sym.upper())
                    break
        # 2) Fallback global si no hay nada detectado en símbolos seguidos
        if not out:
            def _get_all_positions():
                """Consulta posiciones abiertas en Bybit aplicando múltiples estrategias de fallback."""
                http = getattr(self.trader, '_http', None)
                if http is None:
                    return []
                # 1) Sin filtros
                try:
                    resp = http.get_positions(category='linear')
                    result = (resp or {}).get('result') or {}
                    items = result.get('list') or []
                    if items:
                        return items
                except Exception:
                    items = []
                # 2) settleCoin=USDT/USDC
                for coin in ('USDT', 'USDC'):
                    try:
                        resp = http.get_positions(category='linear', settleCoin=coin)
                        result = (resp or {}).get('result') or {}
                        items = result.get('list') or []
                        if items:
                            return items
                    except Exception:
                        continue
                # 3) Por símbolo conocido (best‑effort)
                agg = []
                try:
                    syms = set()
                    try:
                        syms.update((self.last_prices or {}).keys())
                    except Exception:
                        pass
                    try:
                        syms.update((self.symbol_refs or {}).keys())
                    except Exception:
                        pass
                    for s in sorted({str(x).upper() for x in syms if x}):
                        try:
                            resp = http.get_positions(category='linear', symbol=s)
                            result = (resp or {}).get('result') or {}
                            items = result.get('list') or []
                            for it in items:
                                try:
                                    sz = float(it.get('size') or it.get('positionQty') or it.get('qty') or 0)
                                except Exception:
                                    sz = 0.0
                                if sz and sz > 0:
                                    agg.append(it)
                        except Exception:
                            continue
                except Exception:
                    agg = []
                return agg

            items = await asyncio.to_thread(_get_all_positions)
            for it in items:
                try:
                    sz = float(it.get('size') or it.get('positionQty') or it.get('qty') or 0)
                except Exception:
                    sz = 0.0
                if sz and sz > 0:
                    sym = str(it.get('symbol') or '?').upper()
                    if sym in seen:
                        continue
                    side_raw = (it.get('side') or it.get('positionSide') or '').strip().lower()
                    side = 'long' if side_raw.startswith('buy') or side_raw.startswith('long') else 'short'
                    out.append((sym, side))
        return out

    async def get_live_trades_text(self) -> str:
        """Lista TODAS las posiciones abiertas reales en Bybit (Futuros Lineales),
        igual que en tu snippet de consola con pybit:
          session.get_positions(category="linear")
        No depende de símbolos seguidos ni del market configurado.
        """
        # 1) Preparar cliente HTTP autenticado (usar el existente o crear uno temporal)
        http = None
        tr = getattr(self, 'trader', None)
        if tr is not None:
            http = getattr(tr, '_http', None)
        if http is None:
            api_key = (getattr(self.cfg, 'bybit_api_key', '') or '').strip()
            api_secret = (getattr(self.cfg, 'bybit_api_secret', '') or '').strip()
            if not api_key or not api_secret:
                return "Ejecución deshabilitada: no hay conexión privada a Bybit."
            try:
                http = HTTP(api_key=api_key, api_secret=api_secret,
                            testnet=bool(getattr(self.cfg, 'bybit_testnet', False)))
            except Exception as e:
                return f"No se pudo inicializar cliente Bybit: {e}"

        # 2) Consultar posiciones LINEAR globales (todas)
        def _fetch_all_positions():
            """Intenta varias formas de listar posiciones abiertas (LINEAR):
            1) Sin filtros.
            2) settleCoin=USDT, luego USDC.
            3) Consulta por símbolo (símbolos vistos en last_prices y seguidos) y agrega las que tengan size>0.
            """
            # 1) Sin filtros
            try:
                resp = http.get_positions(category='linear')
                res = (resp or {}).get('result') or {}
                items = res.get('list') or []
                if items:
                    return items
            except Exception:
                items = []
            # 2) Con settleCoin
            for coin in ('USDT', 'USDC'):
                try:
                    resp = http.get_positions(category='linear', settleCoin=coin)
                    res = (resp or {}).get('result') or {}
                    items = res.get('list') or []
                    if items:
                        return items
                except Exception:
                    continue
            # 3) Por símbolo conocido (best-effort)
            agg = []
            try:
                syms = set()
                try:
                    syms.update((self.last_prices or {}).keys())
                except Exception:
                    pass
                try:
                    syms.update((self.symbol_refs or {}).keys())
                except Exception:
                    pass
                for s in sorted({str(x).upper() for x in syms if x}):
                    try:
                        resp = http.get_positions(category='linear', symbol=s)
                        res = (resp or {}).get('result') or {}
                        items = res.get('list') or []
                        for it in items:
                            try:
                                sz = float(it.get('size') or it.get('positionQty') or it.get('qty') or 0)
                            except Exception:
                                sz = 0.0
                            if sz and sz > 0:
                                agg.append(it)
                    except Exception:
                        continue
            except Exception:
                agg = []
            return agg

        items = await asyncio.to_thread(_fetch_all_positions)
        # 3) Filtrar solo posiciones con size > 0
        pos = []
        for it in items or []:
            try:
                sz = float(it.get('size') or it.get('positionQty') or it.get('qty') or 0)
            except Exception:
                sz = 0.0
            if sz and sz > 0:
                pos.append(it)
        if not pos:
            return "📊 Posiciones abiertas\n—"

        # 4) Formatear resultado con layout alineado
        def _pad_rows(rows: list[tuple[str, str]]) -> list[str]:
            """Alinea pares clave/valor para mostrarlos como tabla en texto."""
            lw = max((len(k) for k, _ in rows), default=0)
            vw = max((len(v) for _, v in rows), default=0)
            return [f"{k.ljust(lw)} : {v.rjust(vw)}" for k, v in rows]

        lines = ["📊 Posiciones abiertas", ""]
        included: set[tuple[str, str]] = set()
        for it in pos:
            sym = str(it.get('symbol') or '?').upper()
            try:
                sz = float(it.get('size') or it.get('positionQty') or it.get('qty') or 0)
            except Exception:
                sz = 0.0
            side_raw = (it.get('side') or it.get('positionSide') or '').strip().lower()
            side_disp = 'Long' if side_raw.startswith('buy') or side_raw.startswith('long') else 'Short'
            key = (sym, side_disp.lower())
            if key in included:
                continue
            included.add(key)
            entry = 0.0
            with contextlib.suppress(Exception):
                entry = float(it.get('avgPrice') or it.get('entryPrice') or it.get('avgEntryPrice') or 0)
            mark_val = 0.0
            with contextlib.suppress(Exception):
                mark_val = float(it.get('markPrice') or it.get('lastPrice') or 0.0)
            if not mark_val:
                with contextlib.suppress(Exception):
                    mark_val = float(self.last_prices.get(sym) or 0.0)
            # Calcular ROE aproximado y uPnL
            roe = None
            upnl = None
            # 1) Preferir uPnL provisto por Bybit
            with contextlib.suppress(Exception):
                upnl = float(it.get('unrealisedPnl') or it.get('unrealizedPnl'))
            # 2) Si no viene, calcularlo con entry/mark/size (lineal)
            if (upnl is None) and entry and mark_val and sz:
                try:
                    upnl = (mark_val - entry) * sz if side_disp.lower() == 'long' else (entry - mark_val) * sz
                except Exception:
                    upnl = None
            # ROE% ≈ (mark-entry)/entry * leverage
            if entry and mark_val:
                with contextlib.suppress(Exception):
                    base = (mark_val - entry) / entry * 100.0 if side_disp.lower() == 'long' else (
                                                                                                          entry - mark_val) / entry * 100.0
                    lev = None
                    with contextlib.suppress(Exception):
                        lev = float(it.get('leverage') or 0) or None
                    if lev and lev > 1:
                        base *= lev
                    roe = base
            lev_val = None
            with contextlib.suppress(Exception):
                lev_val = float(it.get('leverage') or 0)
            lev_s = f"x{int(lev_val)}" if lev_val and lev_val > 0 else "x1"
            rows = [
                ("Tamaño", f"{sz:g}" if sz == int(sz) else f"{sz}"),
                ("Leverage", lev_s),
                ("Entrada", f"{entry:.4f}" if entry else "—"),
                ("Mark", f"{mark_val:.4f}" if mark_val else "—"),
                ("uPnL", f"{upnl:+.4f}" if isinstance(upnl, (int, float)) and upnl is not None else "—"),
                ("ROE", f"{roe:+.2f}%" if isinstance(roe, (int, float)) and roe is not None else "—"),
            ]
            header = f"{sym} ({side_disp})"
            sep = "────────────────────────────"
            body = "\n".join(_pad_rows(rows))
            lines.append(f"<pre>{header}\n{sep}\n{body}</pre>")
        return "\n".join(lines)

    async def tg_bybit_close_symbol(self, symbol: str) -> str:
        """Cierra completamente el símbolo en Bybit (linear) usando MARKET reduceOnly hasta quedar en 0."""
        sym = str(symbol or '').upper()
        if not getattr(self, 'trader', None) or str(self.cfg.market).lower() != 'linear':
            return "Cierre no disponible: ejecución deshabilitada o mercado no es linear."
        try:
            summary = await asyncio.to_thread(self.trader.flatten_position, sym)
        except Exception as e:
            return f"Error cerrando {sym}: {e}"
        actions = (summary or {}).get('actions') or []
        remaining = (summary or {}).get('remaining')
        lines = [f"✅ Cierre a MARKET en {sym}"]
        for ac in actions:
            try:
                side = ac.get('side')
                qty = ac.get('qty')
                ok = 'resp' in ac and ac.get('resp') is not None and (ac.get('error') is None)
                lines.append(f"  - {side} qty={qty} — {'OK' if ok else ('ERR: ' + str(ac.get('error')))}")
            except Exception:
                continue
        if remaining is not None:
            lines.append(f"Restante: {remaining}")
        # Liberar locks por seguridad
        try:
            self._release_symbol_entry_lock(sym, 'BUY')
            self._release_symbol_entry_lock(sym, 'SELL')
        except Exception:
            pass
        return "\n".join(lines)

    async def tg_bybit_close_all(self) -> str:
        """Cierra todas las posiciones abiertas (Bybit — Linear) a MARKET (reduce-only).
        Retorna un resumen por símbolo y cualquier error."""
        if not getattr(self, 'trader', None) or str(self.cfg.market).lower() != 'linear':
            return "Cierre no disponible: ejecución deshabilitada o mercado no es linear."

        # Obtener símbolos con posición abierta
        try:
            pairs = await self.list_live_linear_position_symbols()  # list[(sym, side)]
        except Exception as e:
            return f"No se pudieron obtener posiciones: {e}"

        syms = sorted({sym for sym, _ in (pairs or [])})
        if not syms:
            return "No hay posiciones abiertas para cerrar."

        lines = ["✅ Cierre a MARKET de todas las posiciones (Bybit — Linear):\n"]
        for sym in syms:
            try:
                summary = await asyncio.to_thread(self.trader.flatten_position, sym)
            except Exception as e:
                lines.append(f"• {sym}: Error {e}")
                continue

            actions = (summary or {}).get('actions') or []
            remaining = (summary or {}).get('remaining')
            lines.append(f"• {sym}:")
            for ac in actions:
                side = ac.get('side')
                qty = ac.get('qty')
                ok = 'resp' in ac and ac.get('resp') is not None and (ac.get('error') is None)
                lines.append(f"  - {side} qty={qty} — {'OK' if ok else ('ERR: ' + str(ac.get('error')))}")
            if remaining is not None:
                lines.append(f"  Restante: {remaining}")

            # Liberar locks locales por seguridad
            with contextlib.suppress(Exception):
                self._release_symbol_entry_lock(sym, 'BUY')
                self._release_symbol_entry_lock(sym, 'SELL')

        return "\n".join(lines)

    async def get_spot_trades_text(self) -> str:
        """Muestra órdenes abiertas y holdings relevantes por símbolo para SPOT."""
        if not getattr(self, 'trader', None):
            return "Ejecución deshabilitada: no hay conexión privada a Bybit."
        if str(self.cfg.market).lower() != 'spot':
            return "📂 Trades (Spot): configure el mercado en SPOT para ver órdenes/holdings."
        lines = ["📂 Trades (Bybit — Spot):\n"]
        any_info = False
        # Por cada símbolo en seguimiento
        for sym in sorted(self.symbol_refs.keys()):
            # Órdenes abiertas
            try:
                await asyncio.to_thread(self.trader.set_category, 'spot')
                orders = await asyncio.to_thread(self.trader.list_open_orders, sym)
            except Exception:
                orders = []
            if orders:
                any_info = True
                lines.append(f"• {sym} — Órdenes abiertas:")
                for od in orders[:5]:
                    try:
                        side = (od.get('side') or '').title()
                        otype = od.get('orderType') or '—'
                        qty = od.get('qty') or od.get('orderQty') or '—'
                        price = od.get('price') or '—'
                        lines.append(f"  - {side} {otype} qty={qty} @ {price}")
                    except Exception:
                        continue
            # Holdings base
            try:
                avail = await asyncio.to_thread(self.trader.get_spot_available_base, sym)
            except Exception:
                avail = None
            if avail is not None:
                any_info = True
                lines.append(f"  Disponibles: {sym[:-4]} ≈ {avail}")
        if not any_info:
            return "📂 Trades (Spot): sin órdenes abiertas ni balances relevantes detectados."
        return "\n".join(lines)

    async def tg_get_last_fills(self, category: str, limit: int = 100) -> str:
        """Devuelve los últimos `limit` fills (ejecuciones) de Bybit para la categoría dada.
        category ∈ {"linear", "spot"}

        Formato solicitado:
        📋 Historial de ventas
        
        🔹 SYMBOL
        • Acción: Sell|Buy
        • Cantidad: <qty>            # sólo si es un único fill
        • Precio: <price>
        • Fee: <fee>                 # sólo si es un único fill
        • Fecha: yyyy-mm-dd HH:MM:SS
        
        ────────────────────
        
        Si la orden tuvo múltiples fills, se muestra "• Operaciones:" con cada qty→fee.
        """
        try:
            cat = str(category or "").lower()
            if cat not in {"linear", "spot"}:
                return "Uso: /trades futures|spot"

            # Usar el HTTP client autenticado existente del trader si está disponible
            http = None
            tr = getattr(self, 'trader', None)
            if tr is not None:
                http = getattr(tr, '_http', None)
            if http is None:
                api_key = (getattr(self.cfg, 'bybit_api_key', '') or '').strip()
                api_secret = (getattr(self.cfg, 'bybit_api_secret', '') or '').strip()
                if not api_key or not api_secret:
                    return "Ejecución deshabilitada: no hay conexión privada a Bybit."
                try:
                    http = HTTP(api_key=api_key, api_secret=api_secret,
                                testnet=bool(getattr(self.cfg, 'bybit_testnet', False)))
                except Exception as e:
                    return f"No se pudo inicializar cliente Bybit: {e}"

            # Helper: parse timestamp to seconds and string
            def _parse_when(t) -> tuple[int | None, str]:
                if t is None:
                    return None, '—'
                try:
                    ts = int(t)
                    if ts > 10_000_000_000:  # ms
                        ts //= 1000
                    return ts, time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime(ts))
                except Exception:
                    return None, str(t)

            # Caso especial: en FUTUROS (linear) listar posiciones cerradas (trades completados) con PnL
            if cat == 'linear':
                def _fetch_closed_pnl():
                    try:
                        resp = http.get_closed_pnl(category='linear', limit=int(limit), order='desc')
                        res = (resp or {}).get('result') or {}
                        return res.get('list') or []
                    except Exception:
                        return []

                rows = await asyncio.to_thread(_fetch_closed_pnl)
                if rows:
                    lines: list[str] = ["📋 Historial de ventas (cerradas)", ""]
                    sep = "\n────────────────────\n"
                    for idx, it in enumerate(rows[: int(limit)]):
                        try:
                            sym = str(it.get('symbol') or '?').upper()
                            side = (it.get('side') or it.get('positionSide') or '').title() or '—'
                            # Campos de get_closed_pnl
                            oid = it.get('orderId')
                            otype = it.get('orderType') or '—'
                            exect = it.get('execType') or '—'
                            closed_size = it.get('closedSize') or it.get('size') or '—'
                            qty = it.get('qty') or '—'
                            order_price = it.get('orderPrice') or '—'
                            entry = it.get('avgEntryPrice') or '—'
                            exitp = it.get('avgExitPrice') or '—'
                            cum_entry_val = it.get('cumEntryValue') or '—'
                            cum_exit_val = it.get('cumExitValue') or '—'
                            fill_count = it.get('fillCount') or '—'
                            leverage = it.get('leverage') or '—'
                            open_fee = it.get('openFee') or '—'
                            close_fee = it.get('closeFee') or '—'
                            pnl = it.get('closedPnl') or it.get('realisedPnl') or it.get('realizedPnl')
                            t_upd = it.get('updatedTime') or it.get('execTime')
                            t_cre = it.get('createdTime')
                            _, when_upd = _parse_when(t_upd)
                            _, when_cre = _parse_when(t_cre)

                            # signo PnL
                            try:
                                pnlf = float(pnl)
                                pnl_s = ("+" if pnlf >= 0 else "") + (f"{pnlf:.6g}")
                            except Exception:
                                pnl_s = None

                            lines.append(f"🔹 {sym}")
                            lines.append(f"• Acción: {side}")
                            if oid:
                                lines.append(f"• Orden: {oid}")
                            if otype not in (None, '', '—'):
                                lines.append(f"• Tipo: {otype}")
                            if exect not in (None, '', '—'):
                                lines.append(f"• Exec: {exect}")
                            if qty not in (None, '', '—'):
                                lines.append(f"• Qty: {qty}")
                            if closed_size not in (None, '', '—'):
                                lines.append(f"• Tamaño cerrado: {closed_size}")
                            if order_price not in (None, '', '—'):
                                lines.append(f"• Precio: {order_price}")
                            if entry not in (None, '', '—'):
                                lines.append(f"• Entrada prom: {entry}")
                            if exitp not in (None, '', '—'):
                                lines.append(f"• Salida prom: {exitp}")
                            if cum_entry_val not in (None, '', '—'):
                                lines.append(f"• Valor entrada: {cum_entry_val}")
                            if cum_exit_val not in (None, '', '—'):
                                lines.append(f"• Valor salida: {cum_exit_val}")
                            if fill_count not in (None, '', '—'):
                                lines.append(f"• Fills: {fill_count}")
                            if leverage not in (None, '', '—'):
                                lines.append(f"• Leverage: {leverage}")
                            if open_fee not in (None, '', '—'):
                                lines.append(f"• Fee abrir: {open_fee}")
                            if close_fee not in (None, '', '—'):
                                lines.append(f"• Fee cerrar: {close_fee}")
                            if pnl_s is not None:
                                emoji = '✅' if pnl_s.startswith('+') else '❌'
                                lines.append(f"• PnL: {pnl_s} {emoji}")
                            if when_cre != '—':
                                lines.append(f"• Creado: {when_cre}")
                            if when_upd != '—':
                                lines.append(f"• Actualizado: {when_upd}")
                            if idx != min(len(rows), int(limit)) - 1:
                                lines.append(sep)
                        except Exception:
                            continue
                    return "\n".join(lines).rstrip()
                # Si no hay PnL cerrado, caer al flujo de ejecuciones recientes como fallback

            # Unified Trading API — executions (pybit)
            def _fetch_execs():
                resp = http.get_executions(category=cat, limit=int(limit), order='desc')
                res = (resp or {}).get('result') or {}
                return res.get('list') or []

            items = await asyncio.to_thread(_fetch_execs)
            if not items:
                return "📋 Historial de ventas\n—"

            # Tomar los más recientes hasta `limit`
            recent = list(items[:int(limit)])

            # Agrupar por orderId si existe; si no, por (symbol, side, price, minuteBucket)
            groups: dict[tuple, list[dict]] = {}
            for it in recent:
                try:
                    sym = str(it.get('symbol') or '?').upper()
                    side = (it.get('side') or it.get('execSide') or '').title() or '—'
                    price = it.get('execPrice') or it.get('price') or it.get('lastPrice') or '—'
                    t_raw = it.get('execTime') or it.get('ts') or it.get('transactTime')
                    ts, _ = _parse_when(t_raw)
                    oid = it.get('orderId') or it.get('orderLinkId')
                    minute = (ts // 60) if isinstance(ts, int) else 0
                    key = (oid or None, sym, side, str(price), minute)
                    groups.setdefault(key, []).append(it)
                except Exception:
                    # Si algo falla, dejarlo como un grupo aislado por su execId
                    key = (it.get('execId') or id(it),)
                    groups.setdefault(key, []).append(it)

            # Ordenar grupos por ts más reciente dentro del grupo (desc)
            def _group_time(g: list[dict]) -> int:
                best = 0
                for it in g:
                    t_raw = it.get('execTime') or it.get('ts') or it.get('transactTime')
                    ts, _ = _parse_when(t_raw)
                    if isinstance(ts, int):
                        best = max(best, ts)
                return best

            sorted_groups = sorted(groups.values(), key=_group_time, reverse=True)

            lines: list[str] = ["📋 Historial de ventas", ""]
            sep = "\n────────────────────\n"

            for idx, grp in enumerate(sorted_groups):
                # Usar el primer elemento como referencia
                it0 = grp[0]
                sym = str(it0.get('symbol') or '?').upper()
                side = (it0.get('side') or it0.get('execSide') or '').title() or '—'
                price = it0.get('execPrice') or it0.get('price') or it0.get('lastPrice') or '—'
                t_raw = it0.get('execTime') or it0.get('ts') or it0.get('transactTime')
                ts, when = _parse_when(t_raw)

                lines.append(f"🔹 {sym}")
                lines.append(f"• Acción: {side}")
                if len(grp) == 1:
                    qty = it0.get('execQty') or it0.get('lastQty') or it0.get('orderQty') or '—'
                    fee = it0.get('execFee') or it0.get('fee')
                    lines.append(f"• Cantidad: {qty}")
                    lines.append(f"• Precio: {price}")
                    if fee not in (None, ''):
                        lines.append(f"• Fee: {fee}")
                    lines.append(f"• Fecha: {when}")
                else:
                    lines.append(f"• Precio: {price}")
                    lines.append(f"• Fecha: {when}")
                    lines.append(f"• Operaciones:")

                    # Listar fills en orden cronológico (más antiguo → más reciente)
                    def _ts_of(it):
                        t = it.get('execTime') or it.get('ts') or it.get('transactTime')
                        s, _ = _parse_when(t)
                        return s or 0

                    for sub in sorted(grp, key=_ts_of):
                        q = sub.get('execQty') or sub.get('lastQty') or sub.get('orderQty') or '—'
                        f = sub.get('execFee') or sub.get('fee') or '—'
                        lines.append(f"\t•\tqty={q} → fee={f}")
                # Separador entre grupos, excepto después del último
                if idx != len(sorted_groups) - 1:
                    lines.append(sep)

            return "\n".join(lines).rstrip()
        except Exception as e:
            logging.exception("tg_get_last_fills error")
            return f"Error obteniendo trades: {e}"

    def _compute_order_qty(self, symbol: str, price_hint: float | None) -> float:
        """Calcula la cantidad a ordenar en función de la config (ORDER_QTY/ORDER_USD/ORDER_PCT).

        Cambios:
        - Si execute_orders=False y use_fake_capital_when_dry=True, se usará fake_capital_usdt
          como capital total para el cálculo por porcentaje.
        - En futuros (market=="linear"), si se usa ORDER_PCT, se multiplica por el leverage.
        """
        try:
            # Prioridad 1: cantidad fija
            if self.cfg.order_qty and self.cfg.order_qty > 0:
                return float(self.cfg.order_qty)

            price = float(price_hint or 0) or float(self.last_prices.get(symbol.upper()) or 0)
            if price <= 0:
                return 0.0

            # Prioridad 2: USD fijo
            usd = float(self.cfg.order_usd or 0)
            if usd > 0:
                return max(0.0, usd / price)

            # Prioridad 3: Porcentaje del capital total
            pct = float(getattr(self.cfg, 'order_pct', 0.0) or 0.0)
            if pct > 0:
                # Elegir fuente de capital: ficticio si no ejecutamos órdenes y está habilitado
                use_fake = (not bool(getattr(self.cfg, 'execute_orders', False))) and \
                           bool(getattr(self.cfg, 'use_fake_capital_when_dry', True))
                if use_fake:
                    total_usd = float(getattr(self.cfg, 'fake_capital_usdt', 0.0) or 0.0)
                else:
                    try:
                        total_usd = float((getattr(self, '_wallet_cache', None) or {}).get('total', 0.0))
                    except Exception:
                        total_usd = 0.0

                if total_usd > 0:
                    notional = max(0.0, pct * total_usd)
                    # SOLO en futuros (linear) aplicar leverage sobre el % usado
                    try:
                        market = str(getattr(self.cfg, 'market', 'spot')).lower()
                    except Exception:
                        market = 'spot'
                    if market == 'linear':
                        try:
                            lev = int(getattr(self.cfg, 'futures_leverage', 10))
                        except Exception:
                            lev = 10
                        if lev and lev > 1:
                            notional = notional * float(lev)
                    if notional > 0:
                        return max(0.0, notional / price)
        except Exception:
            pass
        return 0.0

    async def _place_bybit_order(self, symbol: str, side: str, qty: float, price: float):
        """Coloca una orden considerando cierres y lock por símbolo.

        Devuelve un dict con detalles de la acción realizada o None si no se ejecutó.
        """
        if not getattr(self, 'trader', None):
            return None
        try:
            market = str(self.cfg.market).lower()
            stype = str(side).upper()
            details = {
                "symbol": symbol.upper(),
                "side": stype,
                "qty": float(qty),
                "price": float(price),
                "category": market,
                "action": None,
                "executed": False,
            }

            # Init/leer lock por símbolo
            self._x_lock = getattr(self, '_x_lock', {})
            sym_u = symbol.upper()

            # Si hay lock, solo CLOSE puede proceder
            if stype != "CLOSE" and self._x_lock.get(sym_u):
                details["reason"] = "locked_wait_close"
                return details

            # CLOSE: cancelar pendientes y cerrar MARKET reduce-only (hasta quedar en 0), luego liberar lock
            if stype == "CLOSE" and market == "linear":
                with contextlib.suppress(Exception):
                    await asyncio.to_thread(self.trader.cancel_all_orders, symbol)
                details["action"] = "CLOSE"
                summary = None
                with contextlib.suppress(Exception):
                    summary = await asyncio.to_thread(self.trader.flatten_position, symbol)
                if isinstance(summary, dict):
                    details["close_summary"] = summary
                    try:
                        remaining = float(summary.get("remaining", 0.0))
                    except Exception:
                        remaining = None
                    actions_ct = len(summary.get("actions", [])) if isinstance(summary.get("actions", []), list) else 0
                    if remaining is not None and remaining <= 0:
                        details["executed"] = True
                    elif actions_ct > 0:
                        details["executed"] = True
                    else:
                        details["executed"] = False
                        details["reason"] = summary.get("reason") or "no_position"
                else:
                    details["executed"] = False
                    details["reason"] = "close_failed"
                # liberar lock tras close (éxito o sin posición)
                try:
                    self._x_lock.pop(sym_u, None)
                except Exception:
                    pass
                return details

            # Si se pidió CLOSE pero el market no es linear, no hacer nada
            if stype == "CLOSE" and market != "linear":
                details["action"] = "CLOSE"
                details["executed"] = False
                details["reason"] = "close_not_supported_for_market"
                return details

            # Apertura normal: NO leer posición, NO setear leverage/margen, NO consultar pendientes
            try:
                # Apertura a mercado: ignorar precio límite y enviar MARKET
                resp = await asyncio.to_thread(self.trader.place_market_order, symbol, stype, qty)
                details["action"] = "OPEN"
                details["executed"] = True
                details["resp"] = resp
                # Tipo de orden usada para apertura
                details["orderType"] = "Market"
                if market == "linear":
                    details["leverage"] = int(getattr(self.cfg, 'futures_leverage', 10))
                    details["margin"] = str(getattr(self.cfg, 'futures_margin_mode', 'isolated'))
                # Activar lock
                self._x_lock[sym_u] = {"state": "pending_or_open", "since": int(time.time())}
            except Exception as e:
                logging.exception("Fallo al ejecutar orden MARKET %s %s qty=%s", symbol, side, qty)
                details["action"] = details.get("action") or "OPEN"
                details["executed"] = False
                # Alerta específica para SPOT: saldo insuficiente (ErrCode 170131)
                try:
                    err = str(e)
                    if market == "spot" and (
                            "Insufficient balance" in err or "170131" in err or "insufficient balance" in err.lower()):
                        msg = (
                            f"⛔️ No se pudo colocar orden SPOT {stype} para {symbol}.\n"
                            f"Motivo: saldo insuficiente en la cuenta (Bybit: Insufficient balance, ErrCode 170131).\n"
                            f"Detalle: qty={qty} @ {price}"
                        )
                        if hasattr(self, 'notifier') and hasattr(self.notifier, 'send_text'):
                            await self.notifier.send_text(msg)
                        else:
                            logging.warning(msg)
                except Exception:
                    pass
            return details
        except Exception:
            logging.exception("_place_bybit_order error")
            return None

    async def _validate_and_place(self, sym: str, sig: dict):
        """Valida mínimos y ejecuta la orden (apertura o cierre). Devuelve detalles dict o None."""

        # --- SPOT CLOSE support ---
        # Si estamos en SPOT y nos piden CLOSE, ejecutamos una venta a MARKET de la base disponible.
        try:
            if str(self.cfg.market).lower() == "spot" and str((sig or {}).get("type", "")).upper() == "CLOSE":
                if not getattr(self, 'trader', None):
                    return {
                        'symbol': str((sig or {}).get('symbol') or sym).upper(),
                        'category': 'spot',
                        'action': 'CLOSE',
                        'executed': False,
                        'side': 'SELL',
                        'orderType': 'Market',
                        'qty': 0.0,
                        'reason': 'no_trader_initialized',
                    }

                symbol = str((sig or {}).get('symbol') or sym).upper()

                # Best-effort: cancelar órdenes SPOT abiertas para liberar base bloqueada
                with contextlib.suppress(Exception):
                    await asyncio.to_thread(self.trader.cancel_all_orders, symbol)

                # Preferir qty de la señal si viene; si no, usar balance disponible en wallet
                qty = 0.0
                try:
                    q_in = (sig or {}).get('qty')
                    qty = float(q_in) if q_in is not None else 0.0
                except Exception:
                    qty = 0.0
                if qty <= 0:
                    with contextlib.suppress(Exception):
                        qty = await asyncio.to_thread(self.trader.get_spot_available_base, symbol)

                if qty is None or float(qty) <= 0:
                    return {
                        'symbol': symbol,
                        'category': 'spot',
                        'action': 'CLOSE',
                        'executed': False,
                        'side': 'SELL',
                        'orderType': 'Market',
                        'qty': 0.0,
                        'reason': 'no_spot_balance',
                    }

                # Ejecutar venta SPOT a mercado (gestiona step/precision/minQty internamente)
                resp = await asyncio.to_thread(self.trader.place_spot_market_sell, symbol, float(qty))
                return {
                    'symbol': symbol,
                    'category': 'spot',
                    'action': 'CLOSE',
                    'executed': True,
                    'side': 'SELL',
                    'orderType': 'Market',
                    'qty': float(qty),
                    # opcional: reflejar el precio de salida que venía en la señal (para mensajes)
                    'price': float((sig or {}).get('price') or 0.0),
                    'resp': resp,
                }
        except Exception:
            # Ante cualquier error inesperado, dejamos que siga la lógica existente
            pass

        try:
            stype = str(sig.get('type', '')).upper()
            price = float(sig.get('price') or 0)
            if stype != "CLOSE" and price <= 0:
                logging.warning("No se ejecuta orden: precio inválido para %s (sig=%s)", sym, sig)
                return {"executed": False, "reason": "invalid_price", "symbol": sym.upper()}

            # Init lock perezoso
            self._x_lock = getattr(self, '_x_lock', {})
            sym_u = sym.upper()

            # Si es CLOSE: pasar directo sin validar mínimos (se cerrará 100% por MARKET reduce-only)
            if stype == "CLOSE":
                return await self._place_bybit_order(sym, "CLOSE", 0.0, price)

            # Si hay lock y no es CLOSE: intentar limpiarlo si ya no hay posición, sino bloquear
            if self._x_lock.get(sym_u):
                released = False
                try:
                    # Lock stale: si no hay posición real, eliminarlo
                    if str(self.cfg.market).lower() == "linear" and getattr(self, 'trader', None):
                        pos_now = await asyncio.to_thread(self.trader.get_position, sym)
                        items = (pos_now or {}).get('result', {}).get('list') or (pos_now or {}).get('list') or []
                        has_pos = False
                        for it in items:
                            try:
                                sz = float(it.get('size') or it.get('positionQty') or it.get('qty') or 0.0)
                            except Exception:
                                sz = 0.0
                            if sz and sz > 0:
                                has_pos = True
                                break
                        if not has_pos:
                            self._x_lock.pop(sym_u, None)
                            released = True
                except Exception:
                    pass
                # Fallback: limpiar locks demasiado antiguos (p.ej. spot o errores)
                try:
                    if (not released) and (time.time() - float(self._x_lock.get(sym_u, {}).get("since") or 0)) > 15:
                        self._x_lock.pop(sym_u, None)
                        released = True
                except Exception:
                    pass
                if self._x_lock.get(sym_u):
                    return {"executed": False, "reason": "locked_wait_close", "symbol": sym_u}

            # Calcular qty y validar mínimos solo si no hay lock
            qty = self._compute_order_qty(sym, price_hint=price)
            if qty <= 0:
                logging.warning(
                    "No se ejecuta orden: qty calculada inválida (<=0). Ajuste ORDER_QTY/ORDER_USD/ORDER_PCT.")
                return {"executed": False, "reason": "invalid_qty", "symbol": sym_u}
            category = str(self.cfg.market).lower()
            # Cache key por (cat,sym)
            key = (category, sym_u)
            info = self._instr_cache.get(key)
            if info is None:
                with contextlib.suppress(Exception):
                    info = await fetch_instrument_info(category, sym)
                    if info:
                        self._instr_cache[key] = info
            # Validación de mínimos
            min_qty = None
            min_notional = None
            try:
                lsf = (info or {}).get('lotSizeFilter') or {}
                # Bybit devuelve strings
                if 'minOrderQty' in lsf:
                    min_qty = float(lsf.get('minOrderQty'))
                if 'minOrderAmt' in lsf:  # spot
                    min_notional = float(lsf.get('minOrderAmt'))
                elif 'minOrderValue' in lsf:  # futures
                    min_notional = float(lsf.get('minOrderValue'))
            except Exception:
                pass
            notional = float(qty) * float(price)
            insufficient = False
            reasons = []
            if min_qty is not None and qty < min_qty:
                insufficient = True
                reasons.append(f"cantidad {qty:.8f} < mínimo {min_qty}")
            if min_notional is not None and notional < min_notional:
                insufficient = True
                reasons.append(f"notional {notional:.4f} USDT < mínimo {min_notional} USDT")
            if insufficient:
                msg = (
                        f"⛔️ No se ejecuta orden para {sym}: tamaño insuficiente.\n"
                        f"Revisa la Configuración y aumenta el % mínimo por operación.\n"
                        + ("Detalles: " + "; ".join(reasons) if reasons else "")
                )
                if hasattr(self.notifier, 'send_text'):
                    await self.notifier.send_text(msg)
                else:
                    logging.warning(msg)
                return {"executed": False, "reason": "size_insufficient", "symbol": sym_u, "details": reasons}
            # Ejecutar
            return await self._place_bybit_order(sym, stype, qty, price)
        except Exception:
            logging.exception("_validate_and_place error")
            return None

    def _maybe_execute_signal(self, sym: str, sig: dict):
        """Evalúa el modo y agenda la ejecución de la señal si corresponde."""
        try:
            if not (self.cfg.execute_orders and getattr(self, 'trader', None)):
                return
            stype = str(sig.get('type', '')).upper()
            # Respetar el modo global: en modos one-way, convertir opuesto a CLOSE
            mode = str(self.cfg.trade_direction or 'BUY').upper()
            if mode in ('BUY', 'SELL') and stype != mode:
                sig_close = {
                    "symbol": sym,
                    "interval": sig.get("interval"),
                    "type": "CLOSE",
                    "price": sig.get("price"),
                    "closed_at": sig.get("closed_at"),
                }
                asyncio.create_task(self._validate_and_place(sym, sig_close))
                return
            # Validar y ejecutar en tarea
            asyncio.create_task(self._validate_and_place(sym, sig))
        except Exception:
            logging.exception("_maybe_execute_signal error")

    def _parse_kline_item(self, item, sym: str, tf: str):
        """Convierte un elemento crudo de kline en tupla OHLC listada."""
        if isinstance(item, (list, tuple)) and len(item) == 7:
            try:
                _, _, o, h, l, c, t = item
                o = float(o)
                h = float(h)
                l = float(l)
                c = float(c)
                t = int(t)
                return o, h, l, c, t
            except Exception as e:
                log.warning("[KLINE] No se pudo castear OHLC para %s %s: %r (err=%s)", sym, tf, item, e)
                return None
        log.warning("[KLINE] Item inválido (se requieren 7 elementos) en cola %s %s: %r", sym, tf, item)
        return None

    def _resolve_subscribers(self, sym: str, tf: str):
        """Obtiene los chats suscritos al símbolo y timeframe indicados."""
        subs_map = getattr(self.notifier, 'subscriptions', {})
        if not isinstance(subs_map, dict):
            return []
        sym_tf = (sym, tf)
        try:
            return [cid for cid, subs in subs_map.items() if sym_tf in (subs or set())]
        except Exception:
            return []

    def _build_order_msg(self, od: dict) -> dict:
        """Genera un payload compacto para describir una operación ejecutada."""
        if not isinstance(od, dict):
            return {}
        msg = {
            "executed": bool(od.get("executed")),
            "action": od.get("action"),
            "side": od.get("side"),
            "qty": od.get("qty"),
            "price": od.get("price"),
            "category": od.get("category"),
        }
        if od.get("leverage") is not None:
            msg["leverage"] = od.get("leverage")
        if od.get("margin") is not None:
            msg["margin"] = od.get("margin")
        if od.get("reason") is not None and not msg["executed"]:
            msg["reason"] = od.get("reason")
        # Propagar fee_close si fue capturada en la orden
        if od.get("fee_close") is not None:
            try:
                msg["fee_close"] = float(od.get("fee_close"))
            except Exception:
                msg["fee_close"] = od.get("fee_close")
        # Propagar tipo de orden si está disponible
        if od.get("orderType") is not None:
            msg["orderType"] = od.get("orderType")
        elif od.get("order_type") is not None:
            msg["orderType"] = od.get("order_type")
        # Propagar tipo de ejecución maker/taker desde cache/resp si existe
        try:
            resp = od.get("resp") or {}
            res = (resp or {}).get("result") or {}
            oid = res.get("orderId") or res.get("orderID") or res.get("order_id")
            if oid and isinstance(getattr(self, "_fills_by_order", None), dict):
                rec = self._fills_by_order.get(str(oid)) or {}
                if isinstance(rec, dict):
                    mk = int(rec.get("maker") or 0)
                    tk = int(rec.get("taker") or 0)
                    liq = 'maker' if (mk > 0 and tk == 0) else (
                        'taker' if (tk > 0 and mk == 0) else ('mixed' if (mk + tk) > 0 else None))
                    if liq:
                        msg["liquidity"] = liq
        except Exception:
            pass
        return msg

    async def _build_order_msg_with_wait(self, od: dict, delay: float = 0.3) -> dict:
        """Construye el mensaje de orden e intenta esperar brevemente por fills WS para fijar MAKER/TAKER.
        - Primer intento: _build_order_msg.
        - Si no hay 'liquidity', espera 'delay' segundos y reintenta una vez.
        """
        msg = self._build_order_msg(od)
        try:
            if not msg.get("liquidity") and float(delay) > 0:
                await asyncio.sleep(float(delay))
                msg = self._build_order_msg(od)
        except Exception:
            pass
        return msg

    @staticmethod
    def _extract_fee_from_order_resp(resp: dict) -> float:
        """Extrae la comisión de cierre (USDT) de una respuesta de Bybit v5 (best-effort).
        Busca en result.cumExecFee, execFee o dentro de result.list[0].cumExecFee.
        """
        try:
            res = (resp or {}).get('result') or {}
            # Campos directos comunes
            for k in ('cumExecFee', 'execFee', 'fee', 'cummulativeQuoteQty'):
                v = res.get(k)
                if v is not None:
                    try:
                        return float(v)
                    except Exception:
                        continue
            # A veces viene en una lista
            lst = res.get('list') or []
            if lst:
                it = lst[0] or {}
                for k in ('cumExecFee', 'execFee', 'fee'):
                    v = it.get(k)
                    if v is not None:
                        try:
                            return float(v)
                        except Exception:
                            continue
        except Exception:
            pass
        return 0.0

    async def _maybe_fetch_fee_by_order(self, category: str, symbol: str, order_id: str) -> float:
        """Intenta consultar fills de la orden para obtener la comisión exacta.
        Best-effort: usa cliente HTTP v5 si está disponible; si falla, retorna 0.0.
        """
        try:
            http = getattr(self.trader, '_http', None)
            if http is None:
                return 0.0
            cat = str(category or 'linear').lower()

            # Nombre del métod en pybit v5 puede ser get_execution_list o get_executions
            def _call():
                """Intenta invocar el endpoint correspondiente según versión de pybit."""
                try:
                    if hasattr(http, 'get_execution_list'):
                        return http.get_execution_list(category=cat, symbol=str(symbol).upper(), orderId=order_id)
                    if hasattr(http, 'get_executions'):
                        return http.get_executions(category=cat, symbol=str(symbol).upper(), orderId=order_id)
                except Exception:
                    return None
                return None

            resp = await asyncio.to_thread(_call)
            res = (resp or {}).get('result') or {}
            lst = res.get('list') or []
            total_fee = 0.0
            for it in lst:
                for k in ('execFee', 'fee', 'cumExecFee'):
                    v = it.get(k)
                    if v is not None:
                        try:
                            total_fee += float(v)
                            break
                        except Exception:
                            continue
            return float(total_fee)
        except Exception:
            return 0.0

    async def _attach_close_fee_to_event(self, symbol: str, ev: dict):
        """Adjunta fee_close a ev['order'] y acumula meta['fees_close'] si es posible.

        Preferencia: usar cache de WS privado (self._fills_by_order). Si no, usar respuesta directa
        del order o, como último recurso, consulta HTTP a /v5/execution/list.
        """
        try:
            order = ev.get('order') or {}
            resp = order.get('resp') or {}
            # Intentar por orderId desde resp
            oid = None
            try:
                res = (resp or {}).get('result') or {}
                oid = res.get('orderId') or res.get('orderID') or res.get('order_id')
            except Exception:
                oid = None
            fee = 0.0
            # 1) WS cache
            if oid and isinstance(getattr(self, '_fills_by_order', None), dict):
                rec = self._fills_by_order.get(str(oid))
                if isinstance(rec, dict):
                    try:
                        fee = float(rec.get('sum_fee') or 0.0)
                    except Exception:
                        fee = 0.0
                    # Anotar liquidez si está disponible
                    mk = int(rec.get('maker') or 0)
                    tk = int(rec.get('taker') or 0)
                    liq = 'maker' if (mk > 0 and tk == 0) else (
                        'taker' if (tk > 0 and mk == 0) else ('mixed' if (mk + tk) > 0 else None))
                    if liq:
                        order['liquidity'] = liq
            # 2) Extraer de respuesta directa
            if (not fee) or fee <= 0:
                fee = self._extract_fee_from_order_resp(resp)
            # 3) Consulta HTTP como fallback
            if ((not fee) or fee <= 0) and oid:
                fee = await self._maybe_fetch_fee_by_order(order.get('category') or (ev.get('market') or 'linear'),
                                                           symbol, str(oid))
            if fee and fee > 0:
                order['fee_close'] = float(fee)
                ev['order'] = order
                # Acumular en meta
                meta = ev.get('meta') or {}
                try:
                    prev = float(meta.get('fees_close') or 0.0)
                except Exception:
                    prev = 0.0
                meta['fees_close'] = float(prev + float(fee))
                ev['meta'] = meta
        except Exception:
            pass

    async def _on_private_exec(self, msg: Dict[str, Any]):
        """Procesa mensajes de 'execution' del WS privado de Bybit.

        Agrega por orderId: suma de execFee, contadores de maker/taker y último flag isMaker.
        Estructura cache: _fills_by_order[orderId] = {
            'sum_fee': float, 'maker': int, 'taker': int, 'last_is_maker': bool|None,
            'symbol': str|None, 'category': str|None, 'sum_qty': float, 'sum_quote': float
        }
        """
        try:
            if not isinstance(msg, dict):
                return
            try:
                topic = str(msg.get('topic') or '')
            except Exception:
                topic = ''
            if not topic.startswith('execution'):
                return
            data = msg.get('data') or []
            items = data if isinstance(data, list) else [data]
            for it in items:
                if not isinstance(it, dict):
                    continue
                oid = it.get('orderId') or it.get('orderID') or it.get('order_id')
                if not oid:
                    continue
                try:
                    fee = float(it.get('execFee') or it.get('cumExecFee') or 0.0)
                except Exception:
                    fee = 0.0
                # Liquidez
                is_maker = it.get('isMaker')
                if isinstance(is_maker, str):
                    is_maker = True if is_maker in ('1', 'true', 'True') else False if is_maker in ('0', 'false',
                                                                                                    'False') else None
                if is_maker is None:
                    lli = str(it.get('lastLiquidityInd') or '').lower()
                    if 'add' in lli or 'maker' in lli:
                        is_maker = True
                    elif 'remove' in lli or 'taker' in lli:
                        is_maker = False
                try:
                    q = float(it.get('execQty') or 0.0)
                except Exception:
                    q = 0.0
                try:
                    px = float(it.get('execPrice') or 0.0)
                except Exception:
                    px = 0.0
                rec = self._fills_by_order.get(str(oid)) or {
                    'sum_fee': 0.0,
                    'maker': 0,
                    'taker': 0,
                    'last_is_maker': None,
                    'symbol': it.get('symbol'),
                    'category': (it.get('category') or (it.get('topic') or '')).lower() if isinstance(
                        it.get('category'), str) else None,
                    'sum_qty': 0.0,
                    'sum_quote': 0.0,
                }
                rec['sum_fee'] = float(rec.get('sum_fee', 0.0)) + float(fee or 0.0)
                rec['sum_qty'] = float(rec.get('sum_qty', 0.0)) + float(q or 0.0)
                rec['sum_quote'] = float(rec.get('sum_quote', 0.0)) + (float(q or 0.0) * float(px or 0.0))
                if is_maker is True:
                    rec['maker'] = int(rec.get('maker', 0)) + 1
                    rec['last_is_maker'] = True
                elif is_maker is False:
                    rec['taker'] = int(rec.get('taker', 0)) + 1
                    rec['last_is_maker'] = False
                self._fills_by_order[str(oid)] = rec
                # Intentar asociar estas ejecuciones a la posición abierta correspondiente por orderId
                try:
                    sym = (it.get('symbol') or '').upper()
                    mk = int(rec.get('maker') or 0)
                    tk = int(rec.get('taker') or 0)
                    liq = 'maker' if (mk > 0 and tk == 0) else (
                        'taker' if (tk > 0 and mk == 0) else ('mixed' if (mk + tk) > 0 else None))
                    for pmu in list(self.pm_by_user.values()):
                        for p in pmu.list_open(sym):
                            m = dict(p.meta or {})
                            if str(m.get('entry_order_id') or '') == str(oid):
                                # Guardar comisión real de apertura acumulada y tipo de liquidez
                                try:
                                    m['fees_open'] = float(rec.get('sum_fee') or 0.0)
                                except Exception:
                                    m['fees_open'] = m.get('fees_open') or 0.0
                                if liq:
                                    m['entry_liquidity'] = liq
                                p.meta = m
                except Exception:
                    pass
        except Exception:
            # evitar matar el hilo del WS
            pass

    def _need_position_check(self, sig: dict | None, mode: str, market: str, strat) -> bool:
        """Determina si es necesario validar posiciones abiertas tras la señal."""
        if market != "linear" or mode != "BOTH":
            return False
        if sig is not None:
            return True
        try:
            return getattr(strat, "close_long", False) or getattr(strat, "close_short", False)
        except Exception:
            return False

    async def _execute_signal(self, sym: str, tf: str, sig: dict, price: float, t: int,
                              mode: str, market: str, pos_info: dict | None):
        """Gestiona la ejecución/remate de la señal según modo y mercado actual."""
        stype = str(sig.get('type', '')).upper()
        # Modo one-way: usar la señal opuesta como CLOSE inmediato
        if mode in ('BUY', 'SELL') and stype != mode:
            to_send = {
                "symbol": sym, "interval": sig.get("interval"), "type": "CLOSE",
                "price": float(price), "closed_at": int(t),
            }
            await self._validate_and_place(sym, to_send)
            # Generar evento lógico de cierre, aplicar contabilidad paper y notificar
            try:
                iv = sig.get("interval")
            except Exception:
                iv = None
            for cid, pmu in list(self.pm_by_user.items()):
                try:
                    close_ev = pmu.close(sym.upper(), iv, exit_price=float(price), closed_at=int(t))
                except Exception:
                    close_ev = None
                if close_ev:
                    # Aplicar capital ficticio si procede
                    with contextlib.suppress(Exception):
                        self._paper_apply_for_event(close_ev)
                    # Notificar cierre en su hilo
                    msg = self.notifier.fmt_close(close_ev) if hasattr(self.notifier, 'fmt_close') else str(close_ev)
                    try:
                        op_id = (close_ev.get('meta') or {}).get('entry_at')
                    except Exception:
                        op_id = None
                    thread_key = f"TRADE:{sym.upper()}:{iv}:{op_id}" if op_id is not None else f"TRADE:{sym.upper()}:{iv}"
                    with contextlib.suppress(Exception):
                        if hasattr(self.notifier, 'send_to_chat_thread'):
                            await self.notifier.send_to_chat_thread(cid, thread_key, msg)
                        elif hasattr(self.notifier, 'send_to_chat'):
                            await self.notifier.send_to_chat(cid, msg)
                        else:
                            await self.notifier.send_text(msg)
            return sig

        # BOTH + linear: cerrar opuesta y abrir inmediata
        if market == 'linear' and mode == 'BOTH' and stype in ('BUY', 'SELL'):
            cur_side = None
            try:
                cur_side = (pos_info or {}).get('side')
            except Exception:
                cur_side = None
            if pos_info and cur_side and cur_side != stype:
                await self._validate_and_place(
                    sym, {"symbol": sym, "interval": sig.get("interval"),
                          "type": "CLOSE", "price": float(price), "closed_at": int(t)}
                )
                # Generar evento de cierre lógico para TODAS las posiciones de usuarios y notificar
                try:
                    iv = sig.get("interval")
                except Exception:
                    iv = None
                for cid, pmu in list(self.pm_by_user.items()):
                    try:
                        close_ev = pmu.close(sym.upper(), iv, exit_price=float(price), closed_at=int(t))
                    except Exception:
                        close_ev = None
                    if close_ev:
                        # Aplicar capital ficticio si procede
                        with contextlib.suppress(Exception):
                            self._paper_apply_for_event(close_ev)
                        # Notificar el cierre en su hilo
                        msg = self.notifier.fmt_close(close_ev) if hasattr(self.notifier, 'fmt_close') else str(close_ev)
                        try:
                            op_id = (close_ev.get('meta') or {}).get('entry_at')
                        except Exception:
                            op_id = None
                        thread_key = f"TRADE:{sym.upper()}:{iv}:{op_id}" if op_id is not None else f"TRADE:{sym.upper()}:{iv}"
                        with contextlib.suppress(Exception):
                            if hasattr(self.notifier, 'send_to_chat_thread'):
                                await self.notifier.send_to_chat_thread(cid, thread_key, msg)
                            elif hasattr(self.notifier, 'send_to_chat'):
                                await self.notifier.send_to_chat(cid, msg)
                            else:
                                await self.notifier.send_text(msg)
                # Abrir la nueva dirección después de cerrar
                order_details = await self._validate_and_place(sym, sig)
                if isinstance(order_details, dict) and order_details.get("reason") != "locked_wait_close":
                    sig["order"] = await self._build_order_msg_with_wait(order_details)
                # Set lock after successful open to prevent re-entries from other TFs
                try:
                    if stype in ('BUY', 'SELL'):
                        self._set_symbol_entry_lock(sym, stype)
                except Exception:
                    pass
                return sig

        # Otros mercados o misma dirección
        order_details = await self._validate_and_place(sym, sig)
        exec_on = bool(getattr(self.cfg, 'execute_orders', False))
        if isinstance(order_details, dict):
            if order_details.get("reason") != "locked_wait_close":
                sig["order"] = await self._build_order_msg_with_wait(order_details)
            else:
                sig["order"] = self._build_order_msg(order_details)
        # Set lock solo si la apertura fue efectiva (o en modo paper)
        try:
            if stype in ('BUY', 'SELL'):
                should_lock = (not exec_on) or (isinstance(order_details, dict) and bool(order_details.get("executed")))
                if should_lock:
                    self._set_symbol_entry_lock(sym, stype)
        except Exception:
            pass
        return sig

    async def _handle_no_signal_close(self, sym: str, tf: str, price: float, t: int,
                                      mode: str, market: str, strat, pos_info: dict | None):
        """Cierra posiciones cuando sólo existen flags de cierre sin señal explícita.

        Además de enviar la orden de cierre, genera el evento lógico de cierre,
        aplica contabilidad "paper" si corresponde y notifica el cierre.
        """
        if mode != 'BOTH' or market != 'linear':
            return
        cur_side = None
        try:
            cur_side = (pos_info or {}).get('side')
        except Exception:
            cur_side = None

        async def _do_close_and_notify():
            # Ejecutar orden de cierre (real u offline)
            await self._validate_and_place(sym, {"symbol": sym, "interval": tf, "type": "CLOSE",
                                                 "price": float(price), "closed_at": int(t)})
            # Generar evento de cierre lógico desde PositionManager y notificar
            for cid, pmu in list(self.pm_by_user.items()):
                close_ev = pmu.close(sym.upper(), tf, exit_price=float(price), closed_at=int(t))
                if close_ev:
                    # Marcar motivo según contexto
                    try:
                        if cur_side == 'BUY':
                            close_ev['reason'] = 'CLOSE_CONDITION' if getattr(strat, 'close_long', False) else 'OPPOSITE_CONDITION'
                        elif cur_side == 'SELL':
                            close_ev['reason'] = 'CLOSE_CONDITION' if getattr(strat, 'close_short', False) else 'OPPOSITE_CONDITION'
                    except Exception:
                        pass
                    # Aplicar capital ficticio si procede
                    with contextlib.suppress(Exception):
                        self._paper_apply_for_event(close_ev)
                    # Notificar cierre (fallback a texto si no hay soporte gráfico)
                    msg = self.notifier.fmt_close(close_ev) if hasattr(self.notifier, 'fmt_close') else str(close_ev)
                    try:
                        op_id = (close_ev.get('meta') or {}).get('entry_at')
                    except Exception:
                        op_id = None
                    thread_key = f"TRADE:{sym.upper()}:{tf}:{op_id}" if op_id is not None else f"TRADE:{sym.upper()}:{tf}"
                    try:
                        if hasattr(self.notifier, 'create_and_send_close_album'):
                            await self.notifier.create_and_send_close_album(cid, close_ev, thread_key, caption=msg)
                            with contextlib.suppress(Exception):
                                if hasattr(self.notifier, 'record_trade'):
                                    self.notifier.record_trade(cid, close_ev)
                        elif hasattr(self.notifier, 'create_and_send_trade_card') and hasattr(self.notifier, 'create_and_send_candle_chart'):
                            await self.notifier.create_and_send_candle_chart(cid, close_ev, thread_key, caption=msg)
                            await self.notifier.create_and_send_trade_card(cid, close_ev, thread_key, caption=None)
                            with contextlib.suppress(Exception):
                                if hasattr(self.notifier, 'record_trade'):
                                    self.notifier.record_trade(cid, close_ev)
                        else:
                            if hasattr(self.notifier, 'send_to_chat_thread'):
                                await self.notifier.send_to_chat_thread(cid, thread_key, msg)
                            elif hasattr(self.notifier, 'send_to_chat'):
                                await self.notifier.send_to_chat(cid, msg)
                            else:
                                await self.notifier.send_text(msg)
                            with contextlib.suppress(Exception):
                                if hasattr(self.notifier, 'record_trade'):
                                    self.notifier.record_trade(cid, close_ev)
                    except Exception:
                        pass

        if cur_side == 'BUY' and bool(getattr(strat, 'close_long', False)):
            await _do_close_and_notify()
        elif cur_side == 'SELL' and bool(getattr(strat, 'close_short', False)):
            await _do_close_and_notify()

    async def _notify_signal_to_users(self, sym: str, tf: str, sig: dict, target_ids: list, strat):
        """Envía la señal generada a los chats suscritos respetando sus modos."""
        # Enriquecer con lb_color si existe
        try:
            cond_last = getattr(strat, 'last_condition', None)
            if isinstance(cond_last, dict) and cond_last.get('lb_color') is not None:
                sig.setdefault('lb_color', cond_last.get('lb_color'))
        except Exception:
            pass
        tasks = []
        for cid in list(target_ids):
            try:
                user_mode = str(getattr(self.notifier, 'user_modes', {}).get(cid, 'BUY')).upper()
            except Exception:
                user_mode = 'BUY'
            stype = str(sig.get('type')).upper()
            if user_mode in ('BUY', 'SELL') and stype != user_mode:
                continue
            pmu = self.pm_by_user.setdefault(cid, PositionManager())
            if not pmu.has_open(sym, tf):
                # Generar ID de operación estable (usado para threading y meta.entry_at)
                op_id = int(time.time())
                # Enviar usando hilo por operación (SYM+TF+op_id) si está disponible
                thread_key = f"TRADE:{sym}:{tf}:{op_id}"
                sig_for_msg = dict(sig)
                od = sig.get("order") if isinstance(sig, dict) else None
                exec_enabled = bool(getattr(self.cfg, 'execute_orders', False))
                # Auto-apertura de posición si está habilitado
                meta_open = None
                if self.cfg.auto_open_positions:
                    price = float(sig.get('price'))
                    side = 'long' if stype == 'BUY' else 'short'
                    meta_open = {"interval": tf, "entry": price, "entry_at": op_id}
                    market = str(self.cfg.market).lower()
                    meta_open["category"] = market
                    # Capturar EMA55 (ema_slow) en la entrada para TSL inicial basado en EMA55
                    try:
                        ema55_val = None
                        # Preferir valores crudos si están disponibles
                        if sig.get('ema_slow_raw') is not None:
                            ema55_val = float(sig.get('ema_slow_raw'))
                        elif sig.get('ema_slow') is not None:
                            ema55_val = float(sig.get('ema_slow'))
                        else:
                            cond_last = getattr(strat, 'last_condition', None)
                            if isinstance(cond_last, dict):
                                if cond_last.get('ema_slow_raw') is not None:
                                    ema55_val = float(cond_last.get('ema_slow_raw'))
                                elif cond_last.get('ema_slow') is not None:
                                    ema55_val = float(cond_last.get('ema_slow'))
                    except Exception:
                        ema55_val = None
                    if ema55_val is not None and ema55_val > 0:
                        meta_open["ema55_entry"] = float(ema55_val)
                        # TSL inicial: pct configurable respecto a EMA55 según lado + clamp de seguridad vs entrada
                        try:
                            init_pct = float(getattr(self.cfg, 'ema55_trail_init_pct', 0.015))
                            clamp_pre_tp1 = float(getattr(self.cfg, 'entry_clamp_pre_tp1_pct', 0.0005))
                            side_tmp = 'long' if stype == 'BUY' else 'short'
                            if side_tmp == 'long':
                                ts = float(ema55_val) * (1.0 - init_pct)
                                # clamp: nunca por encima de la entrada (deja margen configurable)
                                ts = min(ts, float(price) * (1.0 - clamp_pre_tp1))
                            else:
                                ts = float(ema55_val) * (1.0 + init_pct)
                                # clamp: nunca por debajo de la entrada (margen configurable)
                                ts = max(ts, float(price) * (1.0 + clamp_pre_tp1))
                            meta_open["trail_stop"] = float(ts)
                            meta_open["trail_updated_at"] = int(time.time())
                            meta_open["trail_init_source"] = f"ema55_{init_pct:.4f}"
                        except Exception:
                            pass
                    # Guardar info de instrumento (tick_size, price_scale) para presentación
                    try:
                        info = await fetch_instrument_info(market, sym)
                        if isinstance(info, dict):
                            pf = (info.get('priceFilter') or {}) if isinstance(info.get('priceFilter'), dict) else {}
                            tick_s = pf.get('tickSize') or pf.get('tick_size')
                            if tick_s is not None:
                                try:
                                    tsf = float(tick_s)
                                    meta_open['tick_size'] = tsf
                                    # calcular decimales de tick
                                    from bot.utils.helpers import count_decimals_from_str
                                    meta_open['price_scale'] = count_decimals_from_str(tick_s)
                                except Exception:
                                    pass
                    except Exception:
                        pass
                    # Trailing/TP params from config
                    try:
                        meta_open["tp1_pct"] = float(getattr(self.cfg, 'tp1_pct', 0.02))
                        meta_open["tp2_pct"] = float(getattr(self.cfg, 'tp2_pct', 0.05))
                        meta_open["tp1_frac"] = float(getattr(self.cfg, 'tp1_frac', 0.5))
                        meta_open["tp2_frac"] = float(getattr(self.cfg, 'tp2_frac', 0.25))
                        meta_open["trailing_type"] = str(getattr(self.cfg, 'trailing_type', 'percent')).lower()
                        meta_open["trail_pct"] = float(getattr(self.cfg, 'trail_pct', 0.015))
                        meta_open["chandelier_k"] = float(getattr(self.cfg, 'chandelier_k', 3.0))
                        # Inyectar parámetros TSL/BE configurables para persistirlos en la operación
                        meta_open["ema55_pre_tp1_pct"] = float(getattr(self.cfg, 'ema55_trail_pre_tp1_pct', 0.005))
                        meta_open["entry_clamp_pre_tp1_pct"] = float(
                            getattr(self.cfg, 'entry_clamp_pre_tp1_pct', 0.0005))
                        meta_open["be_offset_pct"] = float(getattr(self.cfg, 'be_offset_pct', 0.002))
                        # Registrar ATR del momento de entrada si viene en la señal
                        atr_sig = None
                        try:
                            atr_sig = float(sig.get('atr')) if sig.get('atr') is not None else None
                        except Exception:
                            atr_sig = None
                        if atr_sig is not None:
                            meta_open["atr"] = float(atr_sig)
                    except Exception:
                        pass
                    try:
                        if market == "linear":
                            meta_open["fee_rate"] = float(getattr(self.cfg, "fee_rate_linear", 0.0) or 0.0)
                        else:
                            meta_open["fee_rate"] = float(getattr(self.cfg, "fee_rate_spot", 0.0) or 0.0)
                    except Exception:
                        meta_open["fee_rate"] = 0.0
                    # Si hay detalles de orden, sincronizar con meta
                    if isinstance(od, dict):
                        if od.get("qty") is not None:
                            meta_open["qty"] = od.get("qty")
                        if od.get("leverage") is not None:
                            meta_open["leverage"] = od.get("leverage")
                        if od.get("margin") is not None:
                            meta_open["margin"] = od.get("margin")
                        # Guardar orderId de entrada para enlazar fills del WS
                        try:
                            resp = od.get("resp") or {}
                            res = (resp or {}).get("result") or {}
                            oid = res.get("orderId") or res.get("orderID") or res.get("order_id")
                            if oid:
                                meta_open["entry_order_id"] = str(oid)
                        except Exception:
                            pass
                    # Asegurar leverage por defecto para linear si no viene de la orden
                    try:
                        if market == "linear" and meta_open.get("leverage") is None:
                            meta_open["leverage"] = int(getattr(self.cfg, 'futures_leverage', 1) or 1)
                    except Exception:
                        pass
                    # En modo dry-run, si no tenemos qty de la orden, calcularla con el sizing configurado
                    try:
                        if (meta_open.get("qty") is None or float(meta_open.get("qty") or 0.0) <= 0.0) and self._paper_active():
                            q_calc = float(self._compute_order_qty(sym, price_hint=price) or 0.0)
                            if q_calc > 0:
                                meta_open["qty"] = float(q_calc)
                    except Exception:
                        pass
                    # Persistir cantidad inicial y margen inicial para ROE correcto en CLOSE
                    try:
                        qty_init = float(meta_open.get("qty")) if meta_open.get("qty") is not None else None
                    except Exception:
                        qty_init = None
                    if qty_init is not None and qty_init > 0:
                        try:
                            meta_open["qty_init"] = float(qty_init)
                            meta_open["qty_remain"] = float(qty_init)
                        except Exception:
                            pass
                        # Calcular y guardar margen inicial si es un mercado de futuros (linear) y hay leverage
                        try:
                            lev = float(meta_open.get("leverage") or 0.0)
                        except Exception:
                            lev = 0.0
                        if str(market).lower() == "linear" and lev and lev > 0:
                            try:
                                entry_px = float(price)
                                margin0 = (entry_px * float(qty_init)) / float(lev)
                                meta_open["margin_initial_usdt"] = float(margin0)
                            except Exception:
                                pass
                    # Añadir a PM solo si la orden fue ejecutada (evitar listar trades fallidos)
                    can_add_pm = not exec_enabled
                    if isinstance(od, dict):
                        can_add_pm = bool(od.get("executed")) and float(od.get("qty") or 0.0) > 0
                    elif exec_enabled:
                        can_add_pm = False
                    if can_add_pm:
                        with contextlib.suppress(Exception):
                            self.pm_by_user[cid].add(symbol=sym, side=side, tp=None, sl=None, meta=meta_open)
                        # Adjuntar setup para incluirlo en el mismo mensaje de BUY/SELL
                        sig_for_msg["open_setup"] = {
                            'symbol': sym,
                            'side': side,
                            'price': price,
                            'meta': meta_open,
                        }
                # Validar si debemos notificar apertura: si la ejecución real está activa, exigir éxito
                send_open_msg = True
                fail_reason = None
                if exec_enabled:
                    try:
                        act = str((od or {}).get("action") or "OPEN").upper()
                        if (not isinstance(od, dict)) or (act == "OPEN" and not bool(od.get("executed"))):
                            send_open_msg = False
                            try:
                                details_list = od.get('details') if isinstance(od, dict) else None
                            except Exception:
                                details_list = None
                            if isinstance(od, dict):
                                fail_reason = od.get('reason') or (
                                    "; ".join(details_list) if details_list else None)
                            if not fail_reason:
                                fail_reason = "orden no ejecutada (lock pendiente o error)"
                    except Exception:
                        pass
                if not send_open_msg:
                    try:
                        fail_msg = f"❌ No se abrió {sym} (TF={tf}): {fail_reason}"
                        if hasattr(self.notifier, 'send_to_chat_thread'):
                            tasks.append(self.notifier.send_to_chat_thread(cid, thread_key, fail_msg))
                        elif hasattr(self.notifier, 'send_to_chat'):
                            tasks.append(self.notifier.send_to_chat(cid, fail_msg))
                        else:
                            tasks.append(self.notifier.send_text(fail_msg))
                    except Exception:
                        pass
                    continue
                # Construir mensaje (incluye setup si fue adjuntado)
                msg_sig = self.notifier.fmt_signal(sig_for_msg) if hasattr(self.notifier, 'fmt_signal') else str(
                    sig_for_msg)
                # Solo enviar la gráfica con el mensaje como caption (evitar texto duplicado)
                if getattr(self.cfg, 'send_candle_chart_on_open', True) and hasattr(self.notifier,
                                                                                    'create_and_send_candle_chart'):
                    try:
                        ev_open = {
                            **sig_for_msg,
                            'symbol': sym,
                            'side': 'long' if stype == 'BUY' else 'short',
                            'meta': dict(meta_open or {}),
                        }
                        # Derivar entry si no viene
                        if ev_open.get('entry') is None:
                            with contextlib.suppress(Exception):
                                ev_open['entry'] = float(sig.get('price'))
                        caption = msg_sig
                        if hasattr(self.notifier, 'send_to_chat_thread'):
                            await self.notifier.create_and_send_candle_chart(cid, ev_open, thread_key, caption=caption)
                        else:
                            await self.notifier.create_and_send_candle_chart(cid, ev_open, None, caption=caption)
                    except Exception:
                        pass
                else:
                    # Fallback: si no hay soporte de gráficos, enviar texto
                    if hasattr(self.notifier, 'send_to_chat_thread'):
                        tasks.append(self.notifier.send_to_chat_thread(cid, thread_key, msg_sig))
                    elif hasattr(self.notifier, 'send_to_chat'):
                        tasks.append(self.notifier.send_to_chat(cid, msg_sig))
                    else:
                        tasks.append(self.notifier.send_text(msg_sig))
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _notify_close_to_users(self, sym: str, tf: str, c: float, t: int, strat):
        """Difunde a los usuarios el cierre de posiciones abierto por la estrategia."""
        if not getattr(self, 'pm_by_user', None):
            return
        trader = getattr(self, 'trader', None)
        tasks = []
        image_jobs = []  # (cid, thread_key, close_ev)
        for cid, pmu in list(self.pm_by_user.items()):
            if pmu.has_open(sym, tf):
                p = pmu.get_open(sym, tf)
                if p is None:
                    continue
                should_close = (p.side == 'long' and getattr(strat, 'close_long', False)) or \
                               (p.side == 'short' and getattr(strat, 'close_short', False))
                if should_close:
                    meta_pos = p.meta or {}
                    try:
                        market = str((meta_pos or {}).get('category') or 'spot').lower()
                    except Exception:
                        market = 'spot'
                    tp1_reached = bool((meta_pos or {}).get('tp1_done'))
                    if market != 'linear' and not tp1_reached:
                        # En SPOT, no cerrar antes de que se ejecute al menos el TP1.
                        continue
                    close_ev = pmu.close(sym, tf, exit_price=float(c), closed_at=int(t))
                    if close_ev:
                        try:
                            close_ev["close_long"] = bool(getattr(strat, "close_long", False))
                            close_ev["close_short"] = bool(getattr(strat, "close_short", False))
                            close_ev["cond_long"] = bool(getattr(strat, "last_cond_long", False))
                            close_ev["cond_short"] = bool(getattr(strat, "last_cond_short", False))
                            cond = getattr(strat, 'last_condition', None)
                            if isinstance(cond, dict):
                                for k in ("adx", "adx_trend", "lazybear", "ema_fast", "ema_slow", "lb_color", "price"):
                                    if cond.get(k) is not None:
                                        close_ev[k] = cond.get(k)
                                meta = close_ev.get("meta") or {}
                                if isinstance(meta, dict) and meta.get("interval") is None:
                                    meta["interval"] = cond.get("interval") or tf
                                    close_ev["meta"] = meta
                        except Exception:
                            logging.exception("No se pudo adjuntar auditoría al evento de cierre")
                        if self.cfg.execute_orders and trader:
                            try:
                                od = await self._validate_and_place(
                                    sym, {"symbol": sym, "interval": tf, "type": "CLOSE",
                                          "price": float(c), "closed_at": int(t)}
                                )
                                if isinstance(od, dict):
                                    close_ev["order"] = self._build_order_msg(od)
                            except Exception:
                                logging.exception("Error ejecutando cierre real para %s %s", sym, tf)

                        # Determinar motivo de cierre si no viene marcado (opuesto vs condición de cierre)
                        try:
                            if not close_ev.get('reason'):
                                side_ev = str(close_ev.get('side') or '').lower()
                                if side_ev == 'long':
                                    if bool(close_ev.get('cond_short')):
                                        close_ev['reason'] = 'OPPOSITE_CONDITION'
                                    elif bool(close_ev.get('close_long')):
                                        close_ev['reason'] = 'CLOSE_CONDITION'
                                elif side_ev == 'short':
                                    if bool(close_ev.get('cond_long')):
                                        close_ev['reason'] = 'OPPOSITE_CONDITION'
                                    elif bool(close_ev.get('close_short')):
                                        close_ev['reason'] = 'CLOSE_CONDITION'
                        except Exception:
                            pass

                        # Aplicar capital ficticio si procede
                        with contextlib.suppress(Exception):
                            self._paper_apply_for_event(close_ev)

                        msg_close = self.notifier.fmt_close(close_ev) if hasattr(self.notifier, 'fmt_close') else str(
                            close_ev)
                        # Thread por operación (usar entry_at si está disponible)
                        try:
                            op_id = (close_ev.get('meta') or {}).get('entry_at')
                        except Exception:
                            op_id = None
                        if op_id is not None:
                            thread_key = f"TRADE:{sym}:{tf}:{op_id}"
                        else:
                            thread_key = f"TRADE:{sym}:{tf}"
                        has_album = hasattr(self.notifier, 'create_and_send_close_album')
                        if has_album:
                            try:
                                await self.notifier.create_and_send_close_album(cid, close_ev, thread_key,
                                                                                caption=msg_close)
                                with contextlib.suppress(Exception):
                                    if hasattr(self.notifier, 'record_trade'):
                                        self.notifier.record_trade(cid, close_ev)
                            except Exception:
                                pass
                        else:
                            has_card = hasattr(self.notifier, 'create_and_send_trade_card')
                            if has_card:
                                # Solo enviar imagen con caption; no enviar texto aparte
                                image_jobs.append((cid, thread_key, close_ev, msg_close))
                                with contextlib.suppress(Exception):
                                    if hasattr(self.notifier, 'record_trade'):
                                        self.notifier.record_trade(cid, close_ev)
                            else:
                                # Fallback: enviar texto
                                if hasattr(self.notifier, 'send_to_chat_thread'):
                                    tasks.append(self.notifier.send_to_chat_thread(cid, thread_key, msg_close))
                                    with contextlib.suppress(Exception):
                                        if hasattr(self.notifier, 'record_trade'):
                                            self.notifier.record_trade(cid, close_ev)
                                elif hasattr(self.notifier, 'send_to_chat'):
                                    tasks.append(self.notifier.send_to_chat(cid, msg_close))
                                    with contextlib.suppress(Exception):
                                        if hasattr(self.notifier, 'record_trade'):
                                            self.notifier.record_trade(cid, close_ev)
                                else:
                                    tasks.append(self.notifier.send_text(msg_close))
                            # Enviar gráfico de velas al cerrar si está habilitado
                            if getattr(self.cfg, 'send_candle_chart_on_close', True) and hasattr(self.notifier,
                                                                                                 'create_and_send_candle_chart'):
                                try:
                                    ev_close = dict(close_ev)
                                    m = ev_close.get('meta') or {}
                                    if 'interval' not in m:
                                        m['interval'] = tf
                                    ev_close['meta'] = m
                                    await self.notifier.create_and_send_candle_chart(cid, ev_close, thread_key,
                                                                                     caption=msg_close)
                                except Exception:
                                    pass
                        # Activar guarda de re-entrada: exigir pullback a EMA55 + continuación antes de nueva entrada
                        try:
                            dir_key = 'BUY' if str(close_ev.get('side')).lower() == 'long' else 'SELL'
                            self._set_reentry_guard(sym, tf, dir_key)
                        except Exception:
                            pass
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        # Enviar imágenes de trade card después, respondiendo al gráfico de cierre (sin caption)
        if image_jobs and hasattr(self.notifier, 'create_and_send_trade_card'):
            for job in image_jobs:
                try:
                    if len(job) == 4:
                        cid2, thread_key2, close_ev2, _caption_ignored = job
                    else:
                        cid2, thread_key2, close_ev2 = job
                    # Importante: sin caption para no duplicar el texto del cierre
                    await self.notifier.create_and_send_trade_card(cid2, close_ev2, thread_key2, caption=None)
                except Exception:
                    pass
        # Liberar locks de símbolo tras cierre (best-effort)
        try:
            self._release_symbol_entry_lock(sym, 'BUY')
            self._release_symbol_entry_lock(sym, 'SELL')
        except Exception:
            pass

    async def _broadcast_condition_if_needed(self, sym: str, tf: str, strat, has_targets: bool):
        """Difunde la última condición de mercado cuando hay chats interesados."""
        cond = getattr(strat, 'last_condition', None)
        if not cond:
            return
        msg_cond = self.notifier.fmt_market_condition(cond) if hasattr(self.notifier, 'fmt_market_condition') else str(
            cond)

        # Enviar sólo mediante send_for si está disponible; no hay fallback legacy.
        if hasattr(self.notifier, 'send_for'):
            await self.notifier.send_for(sym, tf, msg_cond)
            return
        # Si el notificador no soporta send_for, no envíes nada.

    async def _consume_kline(self, sym: str, tf: str, q: asyncio.Queue):
        """Consume cierres de vela, actualiza estrategia, ejecuta órdenes y notifica.

        Recibe OHLC real desde KlineWorker con formato ESTRICTO de 7 elementos:
        (symbol, interval_code, open, high, low, close, close_time).
        """
        strat = self.strategies[(sym, tf)]
        cfg = self.cfg
        trader = getattr(self, 'trader', None)

        while True:
            item = await q.get()
            try:
                parsed = self._parse_kline_item(item, sym, tf)
                if not parsed:
                    continue
                o, h, l, c, t = parsed

                ohlc = {"open": o, "high": h, "low": l, "close": c, "closed_at": t}
                sig = strat.on_candle_close(ohlc)

                # Suscriptores para (sym, tf)
                target_ids = self._resolve_subscribers(sym, tf)
                has_targets = bool(target_ids)

                # Modo/mercado actuales
                try:
                    mode = str(cfg.trade_direction or 'BUY').upper()
                except Exception:
                    mode = 'BUY'
                try:
                    market = str(cfg.market).lower()
                except Exception:
                    market = 'spot'

                # Obtener posición una sola vez si puede ser necesaria
                pos_info = None
                if trader and self._need_position_check(sig, mode, market, strat):
                    with contextlib.suppress(Exception):
                        pos_info = await asyncio.to_thread(trader.get_position, sym)

                # Actualizar guardas de reentrada: marcar toque a EMA55 y, si aplica, limpiar por continuación
                try:
                    self._update_reentry_guard_touch(sym, tf, strat, h, l, t)
                except Exception:
                    pass
                try:
                    self._maybe_clear_reentry_guard(sym, tf, strat, c,
                                                    bool(getattr(strat, 'last_cond_long', False)),
                                                    bool(getattr(strat, 'last_cond_short', False)))
                except Exception:
                    pass

                # Gateo multi-timeframe y reentrada antes de ejecutar
                if sig:
                    stype = str(sig.get('type', '')).upper()
                    # Reentrada: bloquear si corresponde y anotar motivo
                    if self._is_reentry_blocked(sym, tf, stype):
                        try:
                            cond_cur = getattr(strat, 'last_condition', {}) or {}
                            reasons = list(cond_cur.get('waiting_reasons') or [])
                            reasons.append("Reentrada: esperando pullback a EMA55 y continuación")
                            cond_cur['waiting_reasons'] = reasons
                            strat.last_condition = cond_cur
                            # Log: reentry gate blocked
                            try:
                                log.info("Reentry gate blocked: sym=%s tf=%s stype=%s", sym, tf, stype)
                            except Exception:
                                pass
                        except Exception:
                            pass
                        sig = None
                    # Prioridad MTF: entrar solo en la TF más pequeña elegible
                    if sig:
                        try:
                            active = self._mtf_active_set(sym, stype)
                            allowed_tf = self._mtf_pick_entry_tf(sym, active)
                        except Exception:
                            allowed_tf = None
                        # Log: snapshot of active_set and allowed_tf
                        try:
                            log.debug(
                                "MTF gate: sym=%s tf=%s stype=%s active_set=%s allowed_tf=%s",
                                sym, tf, stype,
                                sorted(list(active)) if isinstance(active, set) else active,
                                allowed_tf,
                            )
                        except Exception:
                            pass
                        if allowed_tf != tf:
                            try:
                                cond_cur = getattr(strat, 'last_condition', {}) or {}
                                reasons = list(cond_cur.get('waiting_reasons') or [])
                                if not allowed_tf:
                                    need = self._deps(sym, str(tf))
                                    active = set()
                                    with contextlib.suppress(Exception):
                                        active = self._mtf_active_set(sym, stype)
                                    missing = [d for d in need if d not in active]
                                    dir_key = 'cond_long' if stype == 'BUY' else 'cond_short'
                                    if need:
                                        if missing:
                                            reasons.append(
                                                f"Dependencias MTF no activas: faltan {', '.join(missing)} con {dir_key}=True")
                                        else:
                                            reasons.append(
                                                f"Dependencias MTF no activas para {tf}: se requieren {', '.join(need)} con {dir_key}=True")
                                else:
                                    reasons.append(f"Prioridad MTF: operar en {allowed_tf}, no en {tf}")
                                cond_cur['waiting_reasons'] = reasons
                                strat.last_condition = cond_cur
                                # Log: MTF blocked due to priority/dependencies with reasons
                                try:
                                    log.info(
                                        "MTF gate blocked (priority/dependencies): sym=%s tf=%s stype=%s allowed_tf=%s active_set=%s reasons=%s",
                                        sym, tf, stype, allowed_tf,
                                        sorted(list(active)) if isinstance(active, set) else active,
                                        " | ".join(reasons),
                                    )
                                except Exception:
                                    pass
                            except Exception:
                                pass
                            sig = None
                    # Multi-timeframe: verificar dependencias con razones
                    if sig:
                        ok_mtf, reasons = self._mtf_gate_check(sym, tf, stype)
                        if not ok_mtf:
                            try:
                                cond_cur = getattr(strat, 'last_condition', {}) or {}
                                cond_cur['waiting_reasons'] = list(reasons)
                                strat.last_condition = cond_cur
                                # Log: MTF gate blocked due to regime alignment, include per-dependency snapshot
                                try:
                                    need = self._deps(sym, str(tf))
                                    dep_lines = []
                                    for htf in need:
                                        hstrat = self.strategies.get((sym, htf))
                                        if not hstrat:
                                            dep_lines.append(f"{htf}: (no strategy)")
                                            continue
                                        try:
                                            last_flag = bool(getattr(hstrat,
                                                                     'last_cond_long' if stype == 'BUY' else 'last_cond_short',
                                                                     False))
                                        except Exception:
                                            last_flag = False
                                        cond_htf = getattr(hstrat, 'last_condition', {}) or {}
                                        line = (
                                            f"{htf}: last_cond={last_flag} lb={cond_htf.get('lb_color')} "
                                            f"adx={cond_htf.get('adx_trend')} section={cond_htf.get('section')} "
                                            f"closed_at={cond_htf.get('closed_at')}"
                                        )
                                        dep_lines.append(line)
                                    log.info(
                                        "MTF gate blocked (regime): sym=%s tf=%s stype=%s reasons=%s | dependencies=[%s]",
                                        sym, tf, stype, " | ".join(reasons), ", ".join(dep_lines)
                                    )
                                except Exception:
                                    pass
                            except Exception:
                                pass
                            sig = None
                        else:
                            # Log: MTF gates passed (priority/dependencies and regime)
                            try:
                                log.debug("MTF gates passed: sym=%s tf=%s stype=%s allowed_tf=%s", sym, tf, stype,
                                          allowed_tf)
                            except Exception:
                                pass

                # Gateo por símbolo: 1 posición por símbolo/lado (Bybit + lock)
                if sig:
                    try:
                        stype = str(sig.get('type', '')).upper()
                        # Bybit: si ya hay posición abierta del mismo lado, bloquear
                        sym_has_pos = self._has_open_position_linear(sym, stype, pos_info)
                        sym_locked = self._is_symbol_entry_locked(sym, stype)
                        if sym_has_pos or sym_locked:
                            cond_cur = getattr(strat, 'last_condition', {}) or {}
                            reasons = list(cond_cur.get('waiting_reasons') or [])
                            reasons.append("Posición abierta/lock por símbolo: no se permiten nuevas entradas")
                            cond_cur['waiting_reasons'] = reasons
                            strat.last_condition = cond_cur
                            try:
                                log.info(
                                    "Symbol gate blocked: sym=%s stype=%s has_pos=%s locked=%s",
                                    sym, stype, sym_has_pos, sym_locked
                                )
                            except Exception:
                                pass
                            sig = None
                    except Exception:
                        pass

                # 1) Ejecutar orden si hay señal
                if sig and cfg.execute_orders and trader:
                    sig = await self._execute_signal(sym, tf, sig, c, t, mode, market, pos_info)

                # 2) Cierre sin señal (BOTH+linear) por flags
                if (not sig) and cfg.execute_orders and trader:
                    await self._handle_no_signal_close(sym, tf, c, t, mode, market, strat, pos_info)

                # 3) Notificar señales a usuarios
                if sig and has_targets:
                    await self._notify_signal_to_users(sym, tf, sig, target_ids, strat)

                # 4) Cierres por usuario: revisar PM y notificar/ejecutar CLOSE
                if getattr(self, 'pm_by_user', None):
                    await self._notify_close_to_users(sym, tf, c, t, strat)

                # 5) Difundir condición de mercado
                await self._broadcast_condition_if_needed(sym, tf, strat, has_targets)
            finally:
                q.task_done()

    def _set_reentry_guard(self, sym: str, tf: str, dir_key: str):
        """Activa la protección de reentrada para símbolo, timeframe y dirección.

        Guarda además un flag 'touched' que indica si ya hubo un pullback real (toque) a la EMA55
        después del cierre. Solo se liberará la reentrada cuando haya:
          1) Toque a EMA55 (según lado), y
          2) Señal de continuación en la misma dirección.
        """
        try:
            self._reentry_block = getattr(self, '_reentry_block', {})
            self._reentry_block[(sym.upper(), str(tf), str(dir_key).upper())] = {
                'since': int(time.time()),
                'touched': False,
                'touched_at': None,
            }
        except Exception:
            pass

    def _is_reentry_blocked(self, sym: str, tf: str, dir_key: str) -> bool:
        """Indica si la guardia de reentrada sigue bloqueando el símbolo."""
        try:
            blk = getattr(self, '_reentry_block', {})
            return (sym.upper(), str(tf), str(dir_key).upper()) in blk
        except Exception:
            return False

    # ===== Symbol-level entry locks to enforce 1 position per symbol/side =====
    def _set_symbol_entry_lock(self, sym: str, dir_key: str):
        """Marca un bloqueo por símbolo/dirección para evitar entradas duplicadas."""
        try:
            d = getattr(self, '_symbol_entry_lock', {})
            d[(sym.upper(), str(dir_key).upper())] = {'since': int(time.time())}
            self._symbol_entry_lock = d
        except Exception:
            pass

    def _release_symbol_entry_lock(self, sym: str, dir_key: str):
        """Elimina el bloqueo de entrada asociado al símbolo y dirección."""
        try:
            d = getattr(self, '_symbol_entry_lock', {})
            d.pop((sym.upper(), str(dir_key).upper()), None)
            self._symbol_entry_lock = d
        except Exception:
            pass

    def _is_symbol_entry_locked(self, sym: str, dir_key: str) -> bool:
        """Verifica si el símbolo permanece bloqueado para nuevas entradas."""
        try:
            d = getattr(self, '_symbol_entry_lock', {})
            return (sym.upper(), str(dir_key).upper()) in d
        except Exception:
            return False

    def _has_open_position_linear(self, sym: str, dir_key: str, pos_info: dict | None) -> bool:
        """Retorna True si hay posición abierta en Bybit Linear del mismo lado (BUY/SELL)."""
        trader = getattr(self, 'trader', None)
        if not trader or str(self.cfg.market).lower() != 'linear':
            return False
        side_need = 'Buy' if str(dir_key).upper() == 'BUY' else 'Sell'
        try:
            info = pos_info or trader.get_position(sym)
            items = (info or {}).get('result', {}).get('list') or (info or {}).get('list') or []
            for it in items:
                try:
                    sz = float(it.get('size') or it.get('positionQty') or it.get('qty') or 0)
                except Exception:
                    sz = 0.0
                if sz <= 0:
                    continue
                side_raw = (it.get('side') or it.get('positionSide') or '').strip()
                side_now = 'Buy' if str(side_raw).lower().startswith('buy') or str(side_raw).lower().startswith(
                    'long') else 'Sell'
                if side_now == side_need:
                    return True
            return False
        except Exception:
            return False

    def _update_reentry_guard_touch(self, sym: str, tf: str, strat, high: float, low: float, closed_at: int):
        """Marca 'touched' en la guarda de reentrada cuando la vela toca la EMA55.

        - Para BUY bloqueado: toca si low <= EMA55.
        - Para SELL bloqueado: toca si high >= EMA55.
        """
        try:
            blk = getattr(self, '_reentry_block', {})
            if not blk:
                return
            cond = getattr(strat, 'last_condition', {}) or {}
            ema55 = float(cond.get('ema_slow') or 0.0)
            if ema55 <= 0:
                return
            key_buy = (sym.upper(), str(tf), 'BUY')
            key_sell = (sym.upper(), str(tf), 'SELL')
            # BUY side
            node = blk.get(key_buy)
            if isinstance(node, dict) and not bool(node.get('touched')):
                if float(low) <= ema55:
                    node['touched'] = True
                    node['touched_at'] = int(closed_at)
                    blk[key_buy] = node
            # SELL side
            node = blk.get(key_sell)
            if isinstance(node, dict) and not bool(node.get('touched')):
                if float(high) >= ema55:
                    node['touched'] = True
                    node['touched_at'] = int(closed_at)
                    blk[key_sell] = node
            self._reentry_block = blk
        except Exception:
            pass

    def _maybe_clear_reentry_guard(self, sym: str, tf: str, strat, price: float, cond_long: bool, cond_short: bool):
        """Retira bloqueos de reentrada cuando hubo toque a EMA55 y hay continuación."""
        try:
            blk = getattr(self, '_reentry_block', {})
            if not blk:
                return
            # Se requiere EMA55 válida para consistencia (aunque el toque ya se computa aparte)
            cond = getattr(strat, 'last_condition', {}) or {}
            ema55 = float(cond.get('ema_slow') or 0.0)
            if ema55 <= 0:
                return
            key_buy = (sym.upper(), str(tf), 'BUY')
            key_sell = (sym.upper(), str(tf), 'SELL')
            # Liberar sólo si hubo toque previo y hay continuación en esa dirección
            node_buy = blk.get(key_buy)
            if isinstance(node_buy, dict) and bool(node_buy.get('touched')) and cond_long:
                blk.pop(key_buy, None)
            node_sell = blk.get(key_sell)
            if isinstance(node_sell, dict) and bool(node_sell.get('touched')) and cond_short:
                blk.pop(key_sell, None)
            self._reentry_block = blk
        except Exception:
            pass

    def _deps(self, sym: str, tf: str) -> list[str]:
        """Obtiene dependencias MTF para (símbolo, tf) usando el perfil por símbolo si existe.
        Si no hay perfil, usa el perfil por defecto configurado en la app (no legacy).
        """
        try:
            prof_map = self.get_dependencies_for_symbol(sym) or {}
            deps = (prof_map or {}).get(str(tf), [])
            if isinstance(deps, list):
                return deps
        except Exception:
            pass
        return []

    def set_symbol_dependency_profile(self, sym: str, name: str) -> bool:
        """Asigna el perfil de dependencias MTF que debe usar el símbolo."""
        try:
            s = (sym or "").upper()
            n = str(name or "").strip()
            if not s or n not in self.dep_profiles:
                return False
            self.profile_by_symbol[s] = n
            try:
                log.info("Set dependency profile: %s -> %s", s, n)
            except Exception:
                pass
            # Reaplicar modo estricto para el símbolo según nuevo perfil
            with contextlib.suppress(Exception):
                self._apply_strict_entry_flag_for_symbol(s)
            return True
        except Exception:
            return False

    def get_symbol_dependency_profile(self, sym: str) -> str | None:
        """Devuelve el nombre del perfil de dependencias asociado al símbolo."""
        try:
            return self.profile_by_symbol.get((sym or "").upper())
        except Exception:
            return None

    def get_dependencies_for_symbol(self, sym: str) -> Dict[str, List[str]]:
        """Obtiene el mapa de dependencias MTF efectivo para el símbolo."""
        try:
            s = (sym or "").upper()
            name = self.profile_by_symbol.get(s)
            if name and name in self.dep_profiles:
                return dict(self.dep_profiles[name])
        except Exception:
            pass
        # Fallback: perfil por defecto (no legacy)
        try:
            return dict(self.dep_profiles.get(self.default_dep_profile_name, {}))
        except Exception:
            return {}

    # ========= Helpers para TF de entrada estricto =========
    def _priority_order(self) -> list[str]:
        return ['1m', '5m', '15m', '1h', '4h', '12h', '1d', '1w']

    def _pick_smallest_entry_root_for_symbol(self, sym: str) -> str | None:
        """Elige el TF de ENTRADA más pequeño permitido para el símbolo.
        - Si el usuario fijó explícitamente una raíz, usarla.
        - Si no, tomar la más pequeña de las raíces del perfil (claves del deps_map).
        """
        try:
            s = (sym or '').upper()
            # 1) Respeta elección explícita del usuario
            root = self.get_entry_root(s)
            if root:
                return root
            # 2) Toma la más pequeña entre las raíces del perfil
            deps_map = self.get_dependencies_for_symbol(s) or {}
            profile_roots = list(deps_map.keys())
            if not profile_roots:
                return None
            order = self._priority_order()
            for tf in order:
                if tf in profile_roots:
                    return tf
            return profile_roots[0]
        except Exception:
            return None

    def _apply_strict_entry_flag_for_symbol(self, sym: str) -> None:
        """Activa strict_entry_lb solo en la raíz de entrada más pequeña del símbolo."""
        try:
            s = (sym or '').upper()
            strict_tf = self._pick_smallest_entry_root_for_symbol(s)
            for (sym2, tf), strat in self.strategies.items():
                if sym2 != s:
                    continue
                want_strict = (strict_tf is not None and tf == strict_tf)
                try:
                    strat.set_strict_entry_lb(want_strict)
                except Exception:
                    try:
                        strat.strict_entry_lb = bool(want_strict)
                    except Exception:
                        pass
            try:
                log.info("Modo estricto LazyBear: %s → %s", s, strict_tf or '-')
            except Exception:
                pass
        except Exception:
            pass

    # ========= Raíz de entrada por símbolo =========
    def set_entry_root(self, sym: str, tf: str) -> bool:
        """Define la TF de entrada (raíz) para un símbolo. Devuelve True si se guardó."""
        try:
            s = (sym or "").upper()
            t = str(tf)
            if not s or not t:
                return False
            self.entry_root_by_symbol[s] = t
            try:
                log.info("Entrada configurada: %s → %s", s, t)
            except Exception:
                pass
            # Reaplicar modo estricto para el símbolo según nueva raíz
            with contextlib.suppress(Exception):
                self._apply_strict_entry_flag_for_symbol(s)
            return True
        except Exception:
            return False

    def get_entry_root(self, sym: str) -> str | None:
        """Recupera el timeframe raíz configurado para las entradas del símbolo."""
        try:
            return self.entry_root_by_symbol.get((sym or "").upper())
        except Exception:
            return None

    def _mtf_gate_ok(self, sym: str, tf: str, sig_dir: str) -> bool:
        """Valida que todas las dependencias MTF apoyen la dirección de la señal."""
        # Reglas de dependencias
        need = self._deps(sym, str(tf))
        if not need:
            return True
        # Todas las dependencias deben tener estrategia activa y estar alineadas con la dirección de la señal
        for htf in need:
            strat = self.strategies.get((sym, htf))
            if not strat:
                return False
            # Señal de dependencia (condición explícita)
            dep_flag = bool(
                getattr(strat, 'last_cond_long' if str(sig_dir).upper() == 'BUY' else 'last_cond_short', False))
            if not dep_flag:
                return False
            cond = getattr(strat, 'last_condition', None)
            # Si no hay condición aún (warmup), bloquear
            if not cond:
                return False
            # Alineación por régimen deshabilitada
            # (antes: exigía coincidencia de dirección y confianza mínima)
            pass
        return True

    def _mtf_gate_check(self, sym: str, tf: str, sig_dir: str):
        """Como _mtf_gate_ok pero devolviendo razones de bloqueo para el usuario.
        Returns: (ok: bool, reasons: List[str])
        """
        reasons = []
        need = self._deps(sym, str(tf))
        if not need:
            return True, reasons
        for htf in need:
            strat = self.strategies.get((sym, htf))
            if not strat:
                reasons.append(f"Activar TF superior {htf}")
                continue
            # Señal explícita en dependencia
            try:
                dep_flag = bool(
                    getattr(strat, 'last_cond_long' if str(sig_dir).upper() == 'BUY' else 'last_cond_short', False))
            except Exception:
                dep_flag = False
            if not dep_flag:
                reasons.append(f"{htf}: condición {'long' if str(sig_dir).upper() == 'BUY' else 'short'} no activa")
            cond = getattr(strat, 'last_condition', None)
            if not cond:
                reasons.append(f"Esperando datos en {htf} (warmup)")
                continue
            # Alineación por régimen deshabilitada: no agregar razones relacionadas con régimen
            pass
        ok = len(reasons) == 0
        return ok, reasons

    def _mtf_active_set(self, sym: str, dir_key: str) -> set[str]:
        """Recopila las temporalidades cuyos indicadores respaldan la dirección solicitada."""
        active: set[str] = set()
        try:
            for (s, tf2), strat in self.strategies.items():
                if s != sym:
                    continue
                if str(dir_key).upper() == 'BUY':
                    if bool(getattr(strat, 'last_cond_long', False)):
                        active.add(tf2)
                elif str(dir_key).upper() == 'SELL':
                    if bool(getattr(strat, 'last_cond_short', False)):
                        active.add(tf2)
        except Exception:
            pass
        return active

    def _mtf_pick_entry_tf(self, sym: str, active_set: set[str]) -> str | None:
        """Elige la TF de ENTRADA más pequeña permitida por la configuración actual.

        - Si el usuario eligió explícitamente una raíz de entrada para el símbolo, sólo esa TF es candidata.
        - En caso contrario, sólo se consideran como candidatas las claves del perfil (raíces del perfil).
        - Además, exige que sus dependencias estén activas en active_set.
        """
        try:
            priority = ['1m', '5m', '15m', '1h', '4h', '12h', '1d', '1w']
            # 1) Raíz elegida por usuario
            root = self.get_entry_root(sym)
            # 2) Raíces del perfil
            deps_map = self.get_dependencies_for_symbol(sym) or {}
            profile_roots = set(deps_map.keys())
            # 3) Candidatos permitidos
            if root:
                allowed_entries = {root}
            else:
                allowed_entries = profile_roots
            for tf in priority:
                if allowed_entries and tf not in allowed_entries:
                    continue
                if tf not in active_set:
                    continue
                need = self._deps(sym, tf)
                if all(dep in active_set for dep in need):
                    return tf
            return None
        except Exception:
            return None

    async def start_stream(self, sym: str, tf: str):
        """Arranca WS para (sym, tf) y asegura ticker/trade por símbolo bajo demanda."""
        sym = (sym or "").upper()
        # Restricción: en Producción, solo TF >=1h
        if is_production_env(getattr(self.cfg, 'app_env', None)) and not is_tf_ge_1h(tf):
            try:
                log.warning("Solicitud de TF bloqueada en producción: %s", tf)
            except Exception:
                pass
            return
        key = (sym, tf)
        # Contador por símbolo para ticker/trade
        self.symbol_refs[sym] = self.symbol_refs.get(sym, 0) + 1
        if self.symbol_refs[sym] == 1:
            # Crear y lanzar ticker/trade
            tw = TickerWorker(
                market=self.cfg.market,
                symbol=sym,
                position_callback=self._on_tick_price,
                ping_every=self.cfg.ws_ping_interval,
                ping_timeout=self.cfg.ws_ping_timeout,
            )
            self.ticker_workers[sym] = tw
            self.ticker_tasks[sym] = asyncio.create_task(tw.run())
            if self.cfg.use_trades_for_tpsl:
                trw = TradeWorker(
                    market=self.cfg.market,
                    symbol=sym,
                    trade_callback=self._on_trade_price,
                    ping_every=self.cfg.ws_ping_interval,
                    ping_timeout=self.cfg.ws_ping_timeout,
                )
                self.trade_workers[sym] = trw
                self.trade_tasks[sym] = asyncio.create_task(trw.run())
        # Contador por stream (sym, tf)
        self.stream_refs[key] = self.stream_refs.get(key, 0) + 1
        if self.stream_refs[key] > 1:
            return
        # Crear estrategia y cola si no existen
        if key not in self.kline_queues:
            self.kline_queues[key] = asyncio.Queue(maxsize=self.cfg.queue_maxsize)
        if key not in self.strategies:
            self.strategies[key] = StrategyRT(sym, tf, refractory_seconds=self.cfg.refractory_seconds)
            # Aplicar/actualizar modo estricto para el símbolo (puede depender del perfil o raíz)
            self._apply_strict_entry_flag_for_symbol(sym)
        # Warmup opcional antes de iniciar WS y lanzar consumidor
        interval_code = INTERVAL_MAP.get(tf)
        if not interval_code:
            raise ValueError(f"Timeframe no soportado: {tf}")
        if self.cfg.warmup_enabled:
            with contextlib.suppress(Exception):
                await self._warmup_one(self.cfg.market, sym, interval_code, tf)
        # Crear worker y lanzar tareas
        kw = KlineWorker(
            market=self.cfg.market,
            symbol=sym,
            bybit_interval=interval_code,
            queue=self.kline_queues[key],
            ping_every=self.cfg.ws_ping_interval,
            ping_timeout=self.cfg.ws_ping_timeout,
        )
        self.kline_workers[key] = kw
        self.kline_worker_tasks[key] = asyncio.create_task(kw.run())
        self.kline_consumer_tasks[key] = asyncio.create_task(self._consume_kline(sym, tf, self.kline_queues[key]))

    def get_indicators_snapshot(self) -> Dict[str, Dict[str, Any]]:
        """Devuelve snapshot de indicadores actuales por símbolo y TF.

        Estructura:
            {
              "BTCUSDT": {
                 "1m": {"price": ..., "ema_fast": ..., "ema_slow": ..., "atr": ..., "adx": ..., "lazybear": ...},
                 "15m": {...}
              },
              ...
            }
        """
        out: Dict[str, Dict[str, Any]] = {}
        try:
            for (sym, tf), strat in self.strategies.items():
                try:
                    try:
                        live = float(
                            self.last_prices.get(sym)) if self.last_prices and sym in self.last_prices else None
                    except Exception:
                        live = None
                    price_val = live if live is not None else (
                        float(strat.prev_close) if getattr(strat, "prev_close", None) is not None else None)
                    vals: Dict[str, Any] = {
                        "price": round(float(price_val), 2) if price_val is not None else None,
                        "ema_fast": round(float(strat.ema_fast.value), 2) if getattr(strat.ema_fast, "value",
                                                                                     None) is not None else None,
                        "ema_slow": round(float(strat.ema_slow.value), 2) if getattr(strat.ema_slow, "value",
                                                                                     None) is not None else None,
                        "atr": round(float(strat.atr.value), 2) if getattr(strat.atr, "value",
                                                                           None) is not None else None,
                        "adx": round(float(strat.adx.adx), 2) if getattr(strat.adx, "adx", None) is not None else None,
                        "lazybear": round(float(getattr(strat, "_lb_prev", None)), 4) if getattr(strat, "_lb_prev",
                                                                                                 None) is not None else None,
                    }
                except Exception:
                    # Si algo falla para este par/TF, continuar con otros
                    vals = {"price": None, "ema_fast": None, "ema_slow": None, "atr": None, "adx": None,
                            "lazybear": None}
                bucket = out.setdefault(sym, {})
                bucket[tf] = vals
        except Exception as e:
            try:
                log.exception("Error construyendo snapshot de indicadores: %s", e)
            except Exception:
                pass
        return out

    def get_kline_status_for_symbol(self, sym: str) -> Dict[str, Any]:
        """Devuelve mapa {tf: status_dict} para KLINE de un símbolo dado."""
        out: Dict[str, Any] = {}
        try:
            su = str(sym).upper()
            for (s, tf), w in self.kline_workers.items():
                if s != su:
                    continue
                try:
                    out[tf] = w.get_status()
                except Exception:
                    out[tf] = {"connected": False}
        except Exception:
            pass
        return out

    def get_last_condition(self, sym: str, tf: str) -> Dict[str, Any] | None:
        """Devuelve la última condición de mercado calculada por la estrategia para (sym, tf).
        Requiere que el stream para ese símbolo/TF esté activo.
        """
        try:
            key = (str(sym).upper(), str(tf))
            strat = self.strategies.get(key)
            if strat is None:
                return None
            cond = getattr(strat, 'last_condition', None)
            if isinstance(cond, dict):
                # Asegurar interval presente
                if cond.get('interval') is None:
                    cond = dict(cond)
                    cond['interval'] = str(tf)
                return cond
        except Exception:
            pass
        return None

    def get_all_last_conditions(self) -> Dict[str, Dict[str, Any | None]]:
        """Devuelve last_condition por cada (símbolo, TF) actualmente activos.

        Estructura de retorno:
            {
               "BTCUSDT": {"15m": {..cond..} | None, "1h": {..} | None},
               "ETHUSDT": {"5m": {..} | None, ...},
               ...
            }
        Nota: Si una estrategia aún está en warmup o no ha calculado condición,
        el valor será None para ese (símbolo, TF).
        """
        out: Dict[str, Dict[str, Any | None]] = {}
        try:
            for (sym, tf), strat in self.strategies.items():
                cond = getattr(strat, 'last_condition', None)
                if isinstance(cond, dict):
                    if cond.get('interval') is None:
                        cond = dict(cond)
                        cond['interval'] = str(tf)
                bucket = out.setdefault(sym, {})
                bucket[tf] = cond if isinstance(cond, dict) else None
        except Exception:
            pass
        return out

    def get_ws_statuses(self) -> Dict[str, Any]:
        """Resumen del estado de los WebSockets (kline/ticker/trade/liquidations/private)."""
        out: Dict[str, Any] = {"kline": {}, "ticker": {}, "trade": {}, "liquidations": {}, "private": {}}
        try:
            for (sym, tf), w in self.kline_workers.items():
                try:
                    out["kline"].setdefault(sym, {})[tf] = w.get_status()
                except Exception:
                    out["kline"].setdefault(sym, {})[tf] = {"connected": False}
            for sym, w in self.ticker_workers.items():
                try:
                    out["ticker"][sym] = w.get_status()
                except Exception:
                    out["ticker"][sym] = {"connected": False}
            for sym, w in self.trade_workers.items():
                try:
                    out["trade"][sym] = w.get_status()
                except Exception:
                    out["trade"][sym] = {"connected": False}
            # liquidations via LiquidationManager, if present
            liq = getattr(self, 'liquidations', None)
            if liq is not None and hasattr(liq, 'get_statuses'):
                try:
                    liq_stats = liq.get_statuses()
                    if isinstance(liq_stats, dict):
                        out["liquidations"] = liq_stats
                except Exception:
                    pass
            # private executions (fills)
            pew = getattr(self, '_private_exec_worker', None)
            if pew is not None and hasattr(pew, 'get_status'):
                try:
                    out["private"] = pew.get_status()
                except Exception:
                    out["private"] = {"connected": False}
        except Exception as e:
            try:
                log.exception("Error construyendo estado WS: %s", e)
            except Exception:
                pass
        return out

    def get_ws_statuses_text(self) -> str:
        """Devuelve un texto compacto con el estado de los WS para auditoría."""

        def _fmt_status(d: Dict[str, Any]) -> str:
            """Presenta indicadores clave de conexión/latencia en formato legible."""
            if not isinstance(d, dict):
                return "{}"
            parts = []
            try:
                conn = "✅" if d.get("connected") else "❌"
                healthy = d.get("healthy")
                hl = "🟢" if healthy else ("🟡" if healthy is None else "🔴")
                rc = d.get("reconnects")
                lm = d.get("last_message_ago")
                lp = d.get("last_pong_ago")
                parts.append(f"conn={conn}")
                if healthy is not None:
                    parts.append(f"health={hl}")
                if rc is not None:
                    parts.append(f"recon={rc}")
                if lm is not None:
                    parts.append(f"msg_ago={lm}s")
                if lp is not None:
                    parts.append(f"pong_ago={lp}s")
            except Exception:
                pass
            return " ".join(parts) if parts else "{}"

        out = self.get_ws_statuses()
        lines: List[str] = []
        try:
            # Encabezado breve
            lines.append("WS Status — resumen de conexiones")
            # KLINE
            k = out.get("kline") or {}
            if k:
                lines.append("\n[KLINE]")
                for sym in sorted(k.keys()):
                    tf_map = k.get(sym) or {}
                    tf_items = []
                    for tf in sorted(tf_map.keys()):
                        tf_items.append(f"{tf}({_fmt_status(tf_map.get(tf) or {})})")
                    lines.append(f"- {sym}:\n" + "\n".join(tf_items))
            # TICKER
            t = out.get("ticker") or {}
            if t:
                lines.append("\n[TICKER]")
                for sym in sorted(t.keys()):
                    lines.append(f"- {sym}: {fmt_ws_status(t.get(sym) or {})}")
            # TRADE
            tr = out.get("trade") or {}
            if tr:
                lines.append("\n[TRADE]")
                for sym in sorted(tr.keys()):
                    lines.append(f"- {sym}: {fmt_ws_status(tr.get(sym) or {})}")
            # LIQUIDATIONS
            liq = out.get("liquidations") or {}
            if liq:
                lines.append("\n[LIQUIDATIONS]")
                for sym in sorted(liq.keys()):
                    lines.append(f"- {sym}: {fmt_ws_status(liq.get(sym) or {})}")
            # PRIVATE (fills)
            priv = out.get("private") or {}
            if priv:
                lines.append("\n[PRIVATE]")
                try:
                    tname = str(priv.get('topic') or 'execution')
                except Exception:
                    tname = 'execution'
                lines.append(f"- {tname}: {fmt_ws_status(priv)}")
            if not k and not t and not tr and not liq and not priv:
                lines.append("No hay conexiones activas.")
        except Exception as e:
            try:
                log.exception("Error formateando estado WS: %s", e)
            except Exception:
                pass
            return "No se pudo construir el estado de WS."
        return "\n".join(lines)

    async def stop_stream(self, sym: str, tf: str):
        """Detiene WS para (sym, tf) si no quedan suscriptores y gestiona ticker/trade por símbolo."""
        sym = (sym or "").upper()
        key = (sym, tf)
        # Decrementar contador de stream
        if key in self.stream_refs:
            self.stream_refs[key] -= 1
            if self.stream_refs[key] <= 0:
                self.stream_refs.pop(key, None)
                # Parar kline worker y consumidor
                w = self.kline_workers.pop(key, None)
                if w:
                    with contextlib.suppress(Exception):
                        await w.stop()
                t_w = self.kline_worker_tasks.pop(key, None)
                if t_w:
                    t_w.cancel()
                    with contextlib.suppress(Exception):
                        await t_w
                t_c = self.kline_consumer_tasks.pop(key, None)
                if t_c:
                    t_c.cancel()
                    with contextlib.suppress(Exception):
                        await t_c
                # Quitar cola y estrategia opcionalmente
                self.kline_queues.pop(key, None)
                # self.strategies.pop(key, None)  # mantener estado si re-suscriben
        # Decrementar contador por símbolo
        if sym in self.symbol_refs:
            self.symbol_refs[sym] -= 1
            if self.symbol_refs[sym] <= 0:
                self.symbol_refs.pop(sym, None)
                # Parar ticker/trade
                tw = self.ticker_workers.pop(sym, None)
                if tw:
                    with contextlib.suppress(Exception):
                        await tw.stop()
                tt = self.ticker_tasks.pop(sym, None)
                if tt:
                    tt.cancel()
                    with contextlib.suppress(Exception):
                        await tt
                trw = self.trade_workers.pop(sym, None)
                if trw:
                    with contextlib.suppress(Exception):
                        await trw.stop()
                trt = self.trade_tasks.pop(sym, None)
                if trt:
                    trt.cancel()
                    with contextlib.suppress(Exception):
                        await trt

    async def retain_symbol(self, sym: str):
        """Asegura ticker/trade WS para un símbolo usando conteo de referencias compartido."""
        sym = (sym or "").upper()
        if not sym:
            return
        self.symbol_refs[sym] = self.symbol_refs.get(sym, 0) + 1
        if self.symbol_refs[sym] > 1:
            return
        # Crear y lanzar ticker/trade si es la primera referencia
        if sym not in self.ticker_workers:
            tw = TickerWorker(
                market=self.cfg.market,
                symbol=sym,
                position_callback=self._on_tick_price,
                ping_every=self.cfg.ws_ping_interval,
                ping_timeout=self.cfg.ws_ping_timeout,
            )
            self.ticker_workers[sym] = tw
            self.ticker_tasks[sym] = asyncio.create_task(tw.run())
        if self.cfg.use_trades_for_tpsl and sym not in self.trade_workers:
            trw = TradeWorker(
                market=self.cfg.market,
                symbol=sym,
                trade_callback=self._on_trade_price,
                ping_every=self.cfg.ws_ping_interval,
                ping_timeout=self.cfg.ws_ping_timeout,
            )
            self.trade_workers[sym] = trw
            self.trade_tasks[sym] = asyncio.create_task(trw.run())

    async def release_symbol(self, sym: str):
        """Libera ticker/trade WS para un símbolo cuando el contador llega a 0."""
        sym = (sym or "").upper()
        if sym not in self.symbol_refs:
            return
        self.symbol_refs[sym] -= 1
        if self.symbol_refs[sym] > 0:
            return
        self.symbol_refs.pop(sym, None)
        # Parar ticker y task
        tw = self.ticker_workers.pop(sym, None)
        if tw:
            with contextlib.suppress(Exception):
                await tw.stop()
        tt = self.ticker_tasks.pop(sym, None)
        if tt:
            tt.cancel()
            with contextlib.suppress(Exception):
                await tt
        trw = self.trade_workers.pop(sym, None)
        if trw:
            with contextlib.suppress(Exception):
                await trw.stop()
        trt = self.trade_tasks.pop(sym, None)
        if trt:
            trt.cancel()
            with contextlib.suppress(Exception):
                await trt

    async def set_trade_direction(self, mode: str) -> str:
        """Actualiza el modo de operación BUY/SELL/BOTH en caliente y devuelve el modo establecido.
        
        Restricción: BOTH solo permitido cuando el mercado actual es FUTUROS (linear).
        """
        try:
            m = str(mode or "").strip().upper()
        except Exception:
            m = "BUY"
        if m not in ("BUY", "SELL", "BOTH"):
            # No válido: devolver el actual sin cambiar
            return str(self.cfg.trade_direction).upper()
        # Restringir BOTH a mercado linear
        try:
            cur_market = str(self.cfg.market).lower()
        except Exception:
            cur_market = "spot"
        if m == "BOTH" and cur_market != "linear":
            # Mantener el modo actual; BOTH no aplicable en SPOT
            return str(self.cfg.trade_direction).upper()
        self.cfg.trade_direction = m
        try:
            log.info("Modo de operación actualizado (TRADE_DIRECTION): %s", m)
        except Exception:
            pass
        return m

    async def tg_set_trailing_type(self, t_type: str) -> str:
        """Actualiza el tipo de trailing configurado desde Telegram."""
        try:
            t = str(t_type or '').strip().lower()
        except Exception:
            t = 'percent'
        if t not in {'percent', 'chandelier'}:
            t = str(getattr(self.cfg, 'trailing_type', 'percent')).lower()
            return t
        self.cfg.trailing_type = t
        try:
            log.info("Trailing type actualizado: %s", t)
        except Exception:
            pass
        return t

    # === Setters para parámetros de trailing/TPs editables por Telegram ===
    async def tg_set_trail_pct(self, pct: float) -> float:
        """Ajusta el porcentaje usado en el trailing stop solicitado vía Telegram."""
        try:
            v = float(pct)
        except Exception:
            v = float(getattr(self.cfg, 'trail_pct', 0.015))
        # Clamp razonable: 0.1% - 20%
        v = max(0.001, min(0.2, v))
        self.cfg.trail_pct = v
        try:
            log.info("Trail %% actualizado: %.4f", v)
        except Exception:
            pass
        return v

    async def tg_set_chandelier_k(self, k: float) -> float:
        """Modifica el multiplicador K del indicador Chandelier por comando de Telegram."""
        try:
            v = float(k)
        except Exception:
            v = float(getattr(self.cfg, 'chandelier_k', 3.0))
        v = max(0.5, min(10.0, v))
        self.cfg.chandelier_k = v
        try:
            log.info("Chandelier k actualizado: %.3f", v)
        except Exception:
            pass
        return v

    async def tg_set_chandelier_period(self, p: int) -> int:
        """Cambios de periodo del Chandelier gestionados desde Telegram."""
        try:
            v = int(p)
        except Exception:
            v = int(getattr(self.cfg, 'chandelier_period', 14))
        v = max(5, min(50, v))
        self.cfg.chandelier_period = v
        try:
            log.info("Chandelier period actualizado: %d", v)
        except Exception:
            pass
        return v

    async def tg_set_tp1_pct(self, pct: float) -> float:
        """Define el porcentaje objetivo del TP1 vía Telegram."""
        try:
            v = float(pct)
        except Exception:
            v = float(getattr(self.cfg, 'tp1_pct', 0.02))
        # Clamp 0.3% - 50%
        v = max(0.003, min(0.5, v))
        self.cfg.tp1_pct = v
        try:
            log.info("TP1 %% actualizado: %.4f", v)
        except Exception:
            pass
        return v

    async def tg_set_tp2_pct(self, pct: float) -> float:
        """Define el porcentaje objetivo del TP2 con comando Telegram."""
        try:
            v = float(pct)
        except Exception:
            v = float(getattr(self.cfg, 'tp2_pct', 0.05))
        v = max(0.003, min(0.5, v))
        self.cfg.tp2_pct = v
        try:
            log.info("TP2 %% actualizado: %.4f", v)
        except Exception:
            pass
        return v

    async def tg_set_tp1_frac(self, frac: float) -> float:
        """Establece la fracción a cerrar en TP1 según solicitud de Telegram."""
        try:
            v = float(frac)
        except Exception:
            v = float(getattr(self.cfg, 'tp1_frac', 0.5))
        v = max(0.05, min(0.95, v))
        self.cfg.tp1_frac = v
        try:
            log.info("TP1 fracción actualizada: %.3f", v)
        except Exception:
            pass
        return v

    async def tg_set_tp2_frac(self, frac: float) -> float:
        """Establece la fracción correspondiente al TP2 desde Telegram."""
        try:
            v = float(frac)
        except Exception:
            v = float(getattr(self.cfg, 'tp2_frac', 0.25))
        v = max(0.05, min(0.95, v))
        self.cfg.tp2_frac = v
        try:
            log.info("TP2 fracción actualizada: %.3f", v)
        except Exception:
            pass
        return v

    async def start(self):
        """Arranca notificaciones y, según modo, lanza workers bajo demanda o todos."""
        try:
            log.info("Modo de operación (TRADE_DIRECTION): %s", str(self.cfg.trade_direction).upper())
        except Exception:
            pass
        # Configurar Telegram para on-demand si aplica
        if getattr(self, "_use_on_demand", False) and isinstance(self.notifier, TelegramNotifier):
            # Configurar listas visibles en el bot
            self.notifier.allowed_symbols = list(self.cfg.symbols_by_tf.keys())
            # Unificar TFs disponibles en config y filtrar por entorno
            tf_set = set()
            for tfs in self.cfg.symbols_by_tf.values():
                tf_set.update(tfs)
            # Incluir TFs presentes en perfiles de dependencias (claves y valores)
            try:
                for _prof in self.dep_profiles.values():
                    for _tfk, _deps in (_prof or {}).items():
                        tf_set.add(str(_tfk))
                        for _d in (_deps or []):
                            tf_set.add(str(_d))
            except Exception:
                pass
            # Asegurar que 5m esté disponible en la UI (si no está en config por defecto)
            tf_set.add("5m")
            prod = is_production_env(getattr(self.cfg, 'app_env', None))
            if prod:
                tf_set = {tf for tf in tf_set if is_tf_ge_1h(tf)}
            # Mostrar pares (label, value) iguales
            self.notifier.tf_choices = [(tf, tf) for tf in sorted(tf_set, key=lambda x: (x.endswith('M'), x))]
            # Callbacks de demanda
            self.notifier.on_subscribe = self.start_stream
            self.notifier.on_unsubscribe = self.stop_stream
            # Exponer estado de KLINE por símbolo para marcar checks en UI
            try:
                self.notifier.get_kline_status_for_symbol = self.get_kline_status_for_symbol
            except Exception:
                pass
            # Sincronizar “🎛 Modo” con ejecución real (TRADE_DIRECTION global)
            try:
                self.notifier.on_set_trade_direction = self.set_trade_direction
                self.notifier.get_trade_direction = lambda: str(self.cfg.trade_direction).upper()
                # Exponer ajustes actuales y setters de trailing/TPs
                self.notifier.get_current_settings = self.tg_get_current_settings
                self.notifier.set_trailing_type = self.tg_set_trailing_type
                self.notifier.set_trail_pct = self.tg_set_trail_pct
                self.notifier.set_chandelier_k = self.tg_set_chandelier_k
                self.notifier.set_chandelier_period = self.tg_set_chandelier_period
                self.notifier.set_tp1_pct = self.tg_set_tp1_pct
                self.notifier.set_tp2_pct = self.tg_set_tp2_pct
                self.notifier.set_tp1_frac = self.tg_set_tp1_frac
                self.notifier.set_tp2_frac = self.tg_set_tp2_frac
                # EMA55/BE/clamp tunables via Telegram
                self.notifier.set_tsl_init_pct = self.tg_set_tsl_init_pct
                self.notifier.set_tsl_pre_tp1_pct = self.tg_set_tsl_pre_tp1_pct
                self.notifier.set_entry_clamp_pct = self.tg_set_entry_clamp_pct
                self.notifier.set_be_offset_pct = self.tg_set_be_offset_pct
            except Exception:
                pass
            # Inyección de callbacks para motor de alertas
            if getattr(self, 'alerts', None):
                async def _alerts_add_pct(chat_id: int, sym: str, pct: float):
                    """Crea una alerta porcentual desde la interfaz de Telegram."""
                    return await self.alerts.add_percent(chat_id, sym, pct, direction='both', repeat=True)

                async def _alerts_add_abs(chat_id: int, sym: str, price: float):
                    """Registra una alerta a precio fijo solicitada por el usuario."""
                    return await self.alerts.add_absolute(chat_id, sym, price, direction='both')

                async def _alerts_list(chat_id: int):
                    """Lista todas las alertas del chat para mostrarlas en Telegram."""
                    return self.alerts.list_rules(chat_id)

                async def _alerts_delete(chat_id: int, rule_id: str):
                    """Elimina una alerta identificada por su ID desde Telegram."""
                    return await self.alerts.remove(chat_id, rule_id)

                setattr(self.notifier, "_alerts_add_pct", _alerts_add_pct)
                setattr(self.notifier, "_alerts_add_abs", _alerts_add_abs)
                setattr(self.notifier, "_alerts_list", _alerts_list)
                setattr(self.notifier, "_alerts_delete", _alerts_delete)
            # Inyección de callbacks para liquidaciones por símbolo
            try:
                allowed_syms = list(self.cfg.symbols_by_tf.keys())
                self.liquidations = LiquidationManager(
                    allowed_symbols=allowed_syms,
                    send_to_chat=self.notifier.send_to_chat,
                    fmt_liq=TelegramNotifier.fmt_liquidation,
                )

                async def _liq_list(chat_id: int):
                    """Lista los símbolos de liquidaciones a los que está suscrito el chat."""
                    return self.liquidations.list_for_chat(chat_id)

                async def _liq_subscribe(chat_id: int, sym: str):
                    """Suscribe al chat a liquidaciones del símbolo proporcionado."""
                    return await self.liquidations.subscribe(chat_id, sym)

                async def _liq_unsubscribe(chat_id: int, sym: str):
                    """Cancela la suscripción del chat a liquidaciones del símbolo."""
                    return await self.liquidations.unsubscribe(chat_id, sym)

                setattr(self.notifier, "_liq_list", _liq_list)
                setattr(self.notifier, "_liq_subscribe", _liq_subscribe)
                setattr(self.notifier, "_liq_unsubscribe", _liq_unsubscribe)
            except Exception:
                logging.exception("No se pudo inicializar LiquidationManager")

            # Exponer precio actual por símbolo para UI de alertas por precio
            async def _get_last_price(sym: str):
                """Devuelve el último precio conocido; si no hay WS activo, intenta REST sin cachearlo.

                - Si hay un precio de WS en memoria (self.last_prices), se usa ese valor (es dinámico).
                - Si no, se consulta a REST en cada llamada para obtener un valor fresco y se devuelve
                  directamente sin almacenarlo en self.last_prices, evitando quedarse con un valor viejo
                  entre pulsaciones del botón en la UI.
                """
                try:
                    sym_u = str(sym).upper()
                except Exception:
                    sym_u = str(sym)
                # 1) Cache de WS (si existe)
                try:
                    val = self.last_prices.get(sym_u)
                    if val is not None:
                        return float(val)
                except Exception:
                    pass
                # 2) Fallback REST (no cachear aquí para forzar refresco en cada consulta)
                try:
                    lp = await fetch_last_price(self.cfg.market, sym_u)
                    if lp is not None:
                        return float(lp)
                except Exception:
                    return None
                return None

            setattr(self.notifier, "_get_last_price", _get_last_price)
            # Inyectar comando oculto de auditoría para estado de WS
            try:
                setattr(self.notifier, "get_ws_statuses_text", self.get_ws_statuses_text)
            except Exception:
                pass
            await self.notifier.start()
            # Iniciar WS privado de ejecuciones (fills) si hay credenciales y ejecución real
            try:
                if self.cfg.execute_orders and getattr(self, 'trader', None):
                    api_key = (self.cfg.bybit_api_key or '').strip()
                    api_secret = (self.cfg.bybit_api_secret or '').strip()
                    if api_key and api_secret:
                        self._private_exec_worker = PrivateExecWorker(
                            api_key=api_key,
                            api_secret=api_secret,
                            testnet=bool(self.cfg.bybit_testnet),
                            on_message=self._on_private_exec,
                            category="linear",
                        )
                        self._private_exec_task = asyncio.create_task(self._private_exec_worker.run())
            except Exception:
                logging.exception("No se pudo iniciar PrivateExecWorker")
            # Mantener vivo el proceso (polling corre en una tarea interna)
            self._forever = asyncio.Event()
            await self._forever.wait()
            return
        # Modo consola
        await self.notifier.start()
        tasks = []
        tasks += [asyncio.create_task(w.run()) for w in self.kline_workers.values()]
        tasks += [asyncio.create_task(w.run()) for w in self.ticker_workers.values()]
        tasks += [asyncio.create_task(w.run()) for w in self.trade_workers.values()]
        for (sym, tf), q in self.kline_queues.items():
            tasks.append(asyncio.create_task(self._consume_kline(sym, tf, q)))
        # Private exec WS también en modo consola
        try:
            if self.cfg.execute_orders and getattr(self, 'trader', None):
                api_key = (self.cfg.bybit_api_key or '').strip()
                api_secret = (self.cfg.bybit_api_secret or '').strip()
                if api_key and api_secret:
                    self._private_exec_worker = PrivateExecWorker(
                        api_key=api_key,
                        api_secret=api_secret,
                        testnet=bool(self.cfg.bybit_testnet),
                        on_message=self._on_private_exec,
                        category="linear",
                    )
                    self._private_exec_task = asyncio.create_task(self._private_exec_worker.run())
                    tasks.append(self._private_exec_task)
        except Exception:
            logging.exception("No se pudo iniciar PrivateExecWorker (consola)")
        await asyncio.gather(*tasks)

    async def shutdown(self, broadcast_text: str | None = None):
        """Apaga ordenadamente la aplicación y notifica a los suscriptores.

        Args:
            broadcast_text: Mensaje a enviar por Telegram antes de detener el bot.
        """
        # Detener consumidores/klines
        for key, w in list(self.kline_workers.items()):
            with contextlib.suppress(Exception):
                await w.stop()
        for t in list(self.kline_worker_tasks.values()):
            t.cancel()
            with contextlib.suppress(Exception):
                await t
        for t in list(self.kline_consumer_tasks.values()):
            t.cancel()
            with contextlib.suppress(Exception):
                await t
        self.kline_workers.clear()
        self.kline_worker_tasks.clear()
        self.kline_consumer_tasks.clear()
        self.kline_queues.clear()
        # Detener ticker/trade
        for w in list(self.ticker_workers.values()):
            with contextlib.suppress(Exception):
                await w.stop()
        for t in list(self.ticker_tasks.values()):
            t.cancel()
            with contextlib.suppress(Exception):
                await t
        self.ticker_workers.clear()
        self.ticker_tasks.clear()
        for w in list(self.trade_workers.values()):
            with contextlib.suppress(Exception):
                await w.stop()
        for t in list(self.trade_tasks.values()):
            t.cancel()
            with contextlib.suppress(Exception):
                await t
        self.trade_workers.clear()
        self.trade_tasks.clear()
        # Detener WS privado de ejecuciones
        pew = getattr(self, '_private_exec_worker', None)
        if pew is not None and hasattr(pew, 'stop'):
            with contextlib.suppress(Exception):
                await pew.stop()
        pet = getattr(self, '_private_exec_task', None)
        if pet is not None:
            pet.cancel()
            with contextlib.suppress(Exception):
                await pet
        self._private_exec_worker = None
        self._private_exec_task = None
        # Avisar por Telegram (si existe)
        notifier = getattr(self, 'notifier', None)
        if notifier is not None:
            if hasattr(notifier, 'stop') and callable(getattr(notifier, 'stop')):
                with contextlib.suppress(Exception):
                    await notifier.stop(broadcast_text=broadcast_text)
            else:
                # Fallback: enviar texto si se puede
                if broadcast_text and hasattr(notifier, 'send_text'):
                    with contextlib.suppress(Exception):
                        await notifier.send_text(broadcast_text)
        # Detener liquidaciones si existe
        liq = getattr(self, 'liquidations', None)
        if liq is not None and hasattr(liq, 'shutdown'):
            with contextlib.suppress(Exception):
                await liq.shutdown()
        # Desbloquear start() si estaba esperando
        ev = getattr(self, '_forever', None)
        if isinstance(ev, asyncio.Event):
            ev.set()

    async def _warmup_one(self, category: str, sym: str, interval_code: str, tf: str):
        """Calienta indicadores de un símbolo/TF cargando histórico reciente."""
        strat = self.strategies[(sym, tf)]
        try:
            candles = await fetch_ohlcv(category, sym, interval_code, limit=self.cfg.warmup_limit)
            if not candles:
                try:
                    log.info(f"Warmup completado: {sym} {tf} (0 velas)")
                except Exception:
                    pass
                return
            # Alimentar con todas menos la última (update_only no construye last_condition)
            for ohlc in candles[:-1]:
                strat.update_only(ohlc)
            # Forzar construcción de last_condition con la última vela del backfill
            last = candles[-1]
            try:
                # Asegurar llaves mínimas requeridas por on_candle_close
                if all(k in last for k in ("open", "high", "low", "close", "closed_at")):
                    strat.on_candle_close(last)
                else:
                    # Si faltan llaves, caer al comportamiento anterior
                    strat.update_only(last)
                log.info(f"Warmup completado: {sym} {tf} ({len(candles)} velas) · last_condition inicial creada")
            except Exception:
                # En caso de error al construir la condición, al menos dejar el estado calentado
                with contextlib.suppress(Exception):
                    log.info(f"Warmup completado (sin condición inicial): {sym} {tf} ({len(candles)} velas)")

        except Exception as e:
            log.warning(f"Warmup falló para {sym} {tf}: {e}")

    async def _warmup_all(self):
        """Ejecuta el proceso de warmup para todas las combinaciones configuradas."""
        if not self.cfg.warmup_enabled:
            return
        category = self.cfg.market  # 'spot' | 'linear' | 'inverse'
        tasks = []
        for sym, tfs in self.cfg.symbols_by_tf.items():
            for tf in tfs:
                interval_code = INTERVAL_MAP[tf]
                tasks.append(self._warmup_one(category, sym, interval_code, tf))
        await asyncio.gather(*tasks, return_exceptions=True)

    async def tg_set_tsl_init_pct(self, pct: float) -> float:
        """Ajusta el porcentaje inicial del TSL respecto a EMA55 al abrir.
        Rango sugerido: 0.0 - 0.20 (0% a 20%)."""
        try:
            v = float(pct)
        except Exception:
            v = float(getattr(self.cfg, 'ema55_trail_init_pct', 0.015))
        v = max(0.0, min(0.20, v))
        self.cfg.ema55_trail_init_pct = v
        try:
            log.info("EMA55 TSL inicial %% actualizado: %.4f", v)
        except Exception:
            pass
        return v

    async def tg_set_tsl_pre_tp1_pct(self, pct: float) -> float:
        """Ajusta el porcentaje del TSL fijo pre-TP1 basado en EMA55 de entrada.
        Rango sugerido: 0.0 - 0.10 (0% a 10%)."""
        try:
            v = float(pct)
        except Exception:
            v = float(getattr(self.cfg, 'ema55_trail_pre_tp1_pct', 0.005))
        v = max(0.0, min(0.10, v))
        self.cfg.ema55_trail_pre_tp1_pct = v
        try:
            log.info("EMA55 TSL pre-TP1 %% actualizado: %.4f", v)
        except Exception:
            pass
        return v

    async def tg_set_entry_clamp_pct(self, pct: float) -> float:
        """Ajusta el clamp de seguridad pre-TP1 respecto a la entrada.
        Rango sugerido: 0.0 - 0.02 (0% a 2%)."""
        try:
            v = float(pct)
        except Exception:
            v = float(getattr(self.cfg, 'entry_clamp_pre_tp1_pct', 0.0005))
        v = max(0.0, min(0.02, v))
        self.cfg.entry_clamp_pre_tp1_pct = v
        try:
            log.info("Clamp pre-TP1 (vs entrada) actualizado: %.6f", v)
        except Exception:
            pass
        return v

    async def tg_set_be_offset_pct(self, pct: float) -> float:
        """Ajusta el offset de BE tras TP1.
        Rango sugerido: 0.0 - 0.02 (0% a 2%)."""
        try:
            v = float(pct)
        except Exception:
            v = float(getattr(self.cfg, 'be_offset_pct', 0.002))
        v = max(0.0, min(0.02, v))
        self.cfg.be_offset_pct = v
        try:
            log.info("BE offset %% actualizado: %.4f", v)
        except Exception:
            pass
        return v
