"""Aplicación principal del bot de trading.

Se encarga de:
- Configurar logging y leer la configuración.
- Inicializar el PositionManager y los notifiers (Telegram/Consola).
- Construir y ejecutar workers de WebSocket (kline, ticker, trade) por símbolo/intervalo.
- Consumir cierres de velas, actualizar indicadores y emitir señales/notificaciones.
"""

import asyncio
import contextlib
import functools
import logging
import math
import os
import time
from collections.abc import Awaitable, Callable, Coroutine
from decimal import Decimal
from typing import Any

from pybit.exceptions import InvalidRequestError

from bot.alerts.liquidations import LiquidationManager
from bot.alerts.manager import AlertManager
from bot.config import INTERVAL_MAP, Config, is_production_env, is_tf_ge_1h
from bot.notify.console import ConsoleNotifier
from bot.notify.outbox import Outbox
from bot.notify.telegram import TelegramNotifier
from bot.paper.futures import FuturesEngine
from bot.paper.monitor import MarketWatch
from bot.paper.session import PaperSession
from bot.positions import exits
from bot.positions.manager import Position, PositionManager
from bot.rest.bybit_rest import (
    candle_end_ms,
    candle_start_ms,
    fetch_instrument_info,
    fetch_last_price,
    fetch_market_symbols,
    fetch_ohlcv,
    public_session,
    valid_ohlc,
)
from bot.rest.bybit_trader import BybitTrader, OrderNotSent, OrderUncertain
from bot.rest.executions import liquidity, quote_fees, record_fill
from bot.rest.native_stop import NativeStop
from bot.rest.recovery import OrderRecovery
from bot.spot import MIN_SPOT_ENTRY_USDT, entry_usdt, is_spot_usdt
from bot.strategy.realtime import StrategyRT
from bot.utils.helpers import DEPENDENCY_PROFILE_DISPLAY, DEPENDENCY_PROFILES, count_decimals_from_str, fmt_ws_status
from bot.utils.logging import setup_logging
from bot.web.server import Dashboard
from bot.ws.kline_worker import KlineWorker
from bot.ws.private_exec_worker import PrivateExecWorker
from bot.ws.public import PublicMux
from bot.ws.ticker_worker import TickerWorker
from bot.ws.trade_worker import TradeWorker

log = logging.getLogger("app")

# Margen para que llegue por WebSocket un cierre de vela antes de pedirlo por REST.
CLOSE_GRACE = 5.0
# Espera máxima de la vela mayor cuando cierra a la vez que la de entrada.
PARENT_WAIT = 3.0
# Resultados en los que no se sabe cuánto se ejecutó. No se repite la orden hasta averiguarlo.
UNCERTAIN = frozenset({"execution_unconfirmed", "partial_close", "close_unconfirmed"})
# Datos de la vela que acompañan a un cierre en el aviso y en el registro.
CLOSE_DETAILS = ("adx", "adx_trend", "lazybear", "ema_fast", "ema_slow", "lb_color", "price")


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
        self._forever = asyncio.Event()
        self._closed = False
        self._muxes: dict[str, PublicMux] = {}
        self._session = None
        self._active_symbols = list(cfg.symbols_by_tf)
        self._warmup_slots = asyncio.Semaphore(6)
        self._history_lock = asyncio.Lock()
        self._next_history_request = 0.0
        self._order_locks: dict[str, asyncio.Lock] = {}
        self._price_locks: dict[str, asyncio.Lock] = {}
        self._execution_lock = asyncio.Lock()
        self._x_lock = {}
        self._reentry_block: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.paper: PaperSession | None = None
        self.outbox = Outbox()
        self.watch = MarketWatch(self)
        self._critical: set[asyncio.Task] = set()
        self.recovery = OrderRecovery(self)
        self.native_stop = NativeStop(self)
        # Último cierre aplicado y consultas seguidas que no lograron avanzarlo.
        self._repairs: dict[tuple[str, str], tuple[int | None, int]] = {}
        self.futures = FuturesEngine(self)
        self.pm = PositionManager(history_limit=100 if cfg.web_enabled else 0)
        # Gestores de posiciones por usuario (chat_id)
        self.pm_by_user: dict[int, PositionManager] = {}
        self.kline_queues: dict[tuple[str, str], asyncio.Queue] = {}
        # Estructuras para workers y estrategias
        self.kline_workers: dict[tuple[str, str], KlineWorker] = {}
        self.kline_worker_tasks: dict[tuple[str, str], asyncio.Task] = {}
        self.kline_consumer_tasks: dict[tuple[str, str], asyncio.Task] = {}
        self.ticker_workers: dict[str, TickerWorker] = {}
        self.ticker_tasks: dict[str, asyncio.Task] = {}
        self.trade_workers: dict[str, TradeWorker] = {}
        self.trade_tasks: dict[str, asyncio.Task] = {}
        # Private executions WS (fills) cache and worker
        self._fills_by_order: dict[str, dict[str, Any]] = {}
        self._private_exec_worker: PrivateExecWorker | None = None
        self._private_exec_task: asyncio.Task | None = None
        self.strategies: dict[tuple[str, str], StrategyRT] = {}
        self.stream_refs: dict[tuple[str, str], int] = {}
        self.symbol_refs: dict[str, int] = {}
        # Perfiles MTF por símbolo
        self.dep_profiles = {
            name: {
                root: deps
                for root, deps in profile.items()
                if not is_production_env(cfg.app_env) or all(is_tf_ge_1h(tf) for tf in (root, *deps))
            }
            for name, profile in DEPENDENCY_PROFILES.items()
        }
        self.dep_profiles = {name: profile for name, profile in self.dep_profiles.items() if profile}
        self.default_dep_profile_name = cfg.dependency_profile
        self.profile_by_symbol: dict[str, str] = {}
        # Raíz de entrada elegida por símbolo (TF de ejecución permitida)
        self.entry_root_by_symbol: dict[str, str] = {}
        # Últimos precios en vivo por símbolo (desde TickerWorker)
        self.last_prices: dict[str, float] = {}
        # No acceder a la cuenta durante la construcción ni al ejecutar --check.
        self.trader: BybitTrader | None = None
        self._wallet_cache = None
        self._execution_allowed = self.cfg.execute_orders and not self.cfg.execution_blocker()
        if self.cfg.execute_orders and not self._execution_allowed:
            log.warning("Ejecución desactivada: %s", self.cfg.execution_blocker())
            self.cfg.execute_orders = False

        self.alerts: AlertManager | None = None
        # Notifier
        if self.cfg.telegram_token:
            self.notifier = TelegramNotifier(
                self.cfg.telegram_token,
                get_open_positions=self._get_open_positions_for_chat,
                get_stats=self._get_stats_for_chat,
                get_indicators=self.get_indicators_snapshot,
                admin_chat_id=self.cfg.tg_admin_chat_id,
                mirror_channel_id=self.cfg.tg_channel_id if self.cfg.tg_mirror_enabled else 0,
                testnet=self.cfg.bybit_testnet,
            )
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

            async def select_profile(sym: str, name: str) -> bool:
                return self.set_symbol_dependency_profile(sym, name)

            async def select_entry(sym: str, tf: str) -> bool:
                return self.set_entry_root(sym, tf)

            self.notifier.on_set_symbol_dependency_profile = select_profile
            self.notifier.on_set_entry_root = select_entry
            self._use_on_demand = True
            # Inicializar gestor de alertas (símbolo-only, bajo demanda)
            try:
                if hasattr(self.notifier, "send_to_chat"):
                    allowed = list(self.cfg.symbols_by_tf.keys())
                    self.alerts = AlertManager(
                        allowed_symbols=allowed,
                        send_to_chat=self.notifier.send_to_chat,
                        retain_symbol=self.retain_symbol,
                        release_symbol=self.release_symbol,
                        send_to_chat_thread=getattr(self.notifier, "send_to_chat_thread", None),
                    )
            except Exception:
                logging.exception("No se pudo inicializar AlertManager")
        else:
            self.notifier = ConsoleNotifier()  # fallback
            self._use_on_demand = False

            # Una única cartera virtual y el mismo flujo de eventos que Telegram.
            self.pm_by_user[0] = self.pm

        if cfg.paper_database_url:
            if not isinstance(self.notifier, TelegramNotifier):
                raise ValueError("PAPER_DATABASE_URL requiere Telegram privado")
            self.paper = PaperSession(self, self.notifier)
            self.notifier.paper = self.paper

        self.dashboard = Dashboard(self) if cfg.web_enabled else None
        if self.dashboard and isinstance(self.notifier, TelegramNotifier):
            self.notifier.sent_observer = self.dashboard.journal.observe
            self.notifier.webapp_url = cfg.telegram_webapp_url

    def _mux_for(self, category: str) -> PublicMux:
        if category not in self._muxes:
            self._muxes[category] = PublicMux(
                category,
                testnet=self.cfg.bybit_testnet,
                ping_every=self.cfg.ws_ping_interval,
                ping_timeout=self.cfg.ws_ping_timeout,
                heartbeat=self.cfg.bybit_ping_heartbeat,
            )
        return self._muxes[category]

    def _get_pm_for(self, chat_id: int) -> PositionManager:
        """Obtiene (o crea) el gestor de posiciones dedicado al chat indicado."""
        try:
            cid = int(chat_id)
        except Exception:
            cid = chat_id
        if cid not in self.pm_by_user:
            keep = self.cfg.web_enabled and cid == self.cfg.tg_admin_chat_id
            self.pm_by_user[cid] = PositionManager(history_limit=100 if keep else 0)
        return self.pm_by_user[cid]

    def _get_open_positions_for_chat(self, chat_id: int):
        """Devuelve la lista de posiciones abiertas asociadas al chat."""
        pmu = self._get_pm_for(chat_id)
        return pmu.list_open()

    def _get_stats_for_chat(self, chat_id: int):
        """Recupera las estadísticas consolidada de TP/SL del usuario."""
        pmu = self._get_pm_for(chat_id)
        return pmu.get_stats()

    async def tg_close_position(
        self, chat_id: int, symbol: str, interval: str, exit_price: float, closed_at: int
    ) -> dict[str, Any]:
        """Cierra la posición del usuario (chat) para symbol+interval y devuelve el evento de cierre.

        - En futuros (linear) y si la ejecución real está habilitada, envía CLOSE a mercado (reduceOnly) vía Bybit.
        - En spot, ejecuta una venta a MARKET del activo disponible (qty) antes del cierre lógico.
        """

        sym = str(symbol).upper()
        tf, position = self._manual_target(chat_id, sym, str(interval))

        async def settle() -> dict[str, Any]:
            # Consultar la financiación puede tardar. Mientras tanto el stop automático sigue activo.
            session = self.trader, self.cfg.execute_orders
            funding = await self._funding_paid(sym, position, closed_at)
            # Un precio que llega durante la orden no puede registrar otra salida de la misma posición.
            async with self._price_locks.setdefault(sym, asyncio.Lock()):
                if session != (self.trader, self.cfg.execute_orders) or not position.open:
                    raise ValueError("Cambió la sesión o la posición. Revisa Bybit antes de cerrar.")
                position.meta.update(funding)
                return await self._close_manually(chat_id, sym, tf, position, exit_price, closed_at)

        return await self._complete(settle())

    def _manual_target(self, chat_id: int, sym: str, tf: str) -> tuple[str, Position]:
        pmu = self._get_pm_for(chat_id)
        # Resolver TF si viene 'ALL' y hay exactamente una posición abierta para el símbolo
        if tf == "ALL":
            try:
                opens = [pp for pp in pmu.list_open(sym) if (pp.meta or {}).get("interval")]
            except Exception:
                opens = []
            if len(opens) == 1:
                tf = str((opens[0].meta or {}).get("interval"))
            else:
                raise ValueError("Selecciona la posición específica (TF) para cerrar")
        p = pmu.get_open(sym, tf)
        if p is None:
            raise ValueError(f"No hay posición abierta para {sym} (TF={tf})")
        return tf, p

    async def _funding_paid(self, sym: str, position: Position, closed_at: int) -> dict[str, Any]:
        """Financiación de una posición real de futuros, solo informativa."""
        trader = self.trader
        entry_at = int(position.meta.get("entry_at") or 0)
        if not (position.meta.get("live") and trader and self.cfg.market == "linear" and entry_at and closed_at):
            return {}
        try:
            start_ms = entry_at * 1000 if entry_at < 10_000_000_000 else entry_at
            end_ms = closed_at * 1000 if closed_at < 10_000_000_000 else closed_at
            fund = await asyncio.to_thread(trader.get_funding_fees, sym, start_ms, end_ms)
            total, items = float(fund.get("total") or 0), fund.get("items") or []
            return {"funding_usdt": total, "funding_items": items, "funding_applied": True}
        except Exception as exc:
            log.warning("Funding no disponible para %s (%s)", sym, type(exc).__name__)
            return {}

    async def _close_manually(
        self, chat_id: int, sym: str, tf: str, p: Position, exit_price: float, closed_at: int
    ) -> dict[str, Any]:
        pmu = self._get_pm_for(chat_id)
        if self.futures.active:
            if not await self.futures.sync():
                raise ValueError("Financiación o marca pendiente. Vuelve a comprobar la posición.")
            if pmu.get_open(sym, tf) is not p:
                raise ValueError("La posición ya se ha liquidado o cerrado")
        live = bool(p.meta.get("live"))
        if live != self.cfg.execute_orders:
            raise ValueError("El modo actual no coincide con la posición. Verifica la cuenta antes de cerrar.")
        od_msg = elsewhere = None
        if live:
            od = await self._validate_and_place(
                sym,
                {
                    "symbol": sym,
                    "interval": tf,
                    "type": "CLOSE",
                    "price": exit_price,
                    "qty": (p.meta or {}).get("qty"),
                    "closed_at": closed_at,
                },
            )
            if od.get("reason") == "already_flat":
                exit_price, elsewhere = self._elsewhere(sym, p.meta, od, exit_price)
                od = {}
            elif not od.get("executed"):
                if od["reason"] in UNCERTAIN:
                    self._close_failed(sym, p.meta, od)
                raise ValueError(f"No se confirmó el cierre de {sym} en Bybit")
            od_msg = self._build_order_msg(od)
            exit_price = od.get("price") or exit_price
            if od.get("fee_close") is not None:
                p.meta["fees_close"] = od["fee_close"]
        # Cierre lógico y cálculo de PnL/fees
        p.meta.pop("exit_due", None)
        ev = pmu.close(sym, tf, exit_price=float(exit_price), closed_at=int(closed_at))
        if not ev:
            raise ValueError("No se pudo cerrar la posición (estado inconsistente)")
        if od_msg:
            ev["order_close"] = od_msg
        if elsewhere:
            ev["reason"] = elsewhere

        self._paper_apply_for_event(ev)
        if self.paper:
            ev["reason"] = "MANUAL"
            await self.paper.checkpoint((ev,))
        return ev

    async def _maybe_execute_event_order(self, symbol: str, ev: dict, market: str, *, context: str) -> None:
        """Las salidas por ticker y por velas comparten el bloqueo y el límite de posición."""
        meta = ev["meta"]
        if not self.cfg.execute_orders or market != self.cfg.market or not meta.get("live"):
            return
        partial = ev["type"] == "TP_PARTIAL"
        order = await self._validate_and_place(
            symbol,
            {
                "type": "CLOSE",
                "interval": meta["interval"],
                "qty": ev["qty"],
                "partial": partial,
                "label": ev.get("label"),
            },
        )
        ev["order"] = order
        if not order["executed"]:
            log.warning("Sin confirmación del parcial/cierre %s (%s)", symbol, context)
        elif not partial and order.get("fee_close") is not None:
            meta["fees_close"] = order["fee_close"]

    def _apply_offline_qty_defaults(self, ev: dict) -> None:
        """Completa cantidades estimadas cuando la ejecución real está deshabilitada.

        Mejora: en modo dry-run usamos la cantidad real de la posición (qty_init/qty_remain)
        para que los TP parciales muestren unidades reales en lugar de fracciones.
        """
        try:
            if self.cfg.execute_orders:
                return
            t_ev = str(ev.get("type") or "").upper()
            q = float(ev.get("qty") or 0.0)
            meta = ev.get("meta") or {}
            if q <= 0.0:
                try:
                    qty_init = float((meta or {}).get("qty_init") or (meta or {}).get("qty") or 0.0)
                except Exception:
                    qty_init = 0.0
                try:
                    qty_remain_meta = float((meta or {}).get("qty_remain") or 0.0)
                except Exception:
                    qty_remain_meta = 0.0
                if t_ev == "TP_PARTIAL":
                    label = str(ev.get("label") or "").upper()
                    tp1_frac = float(meta.get("tp1_frac") or 0.5)
                    tp2_frac = float(meta.get("tp2_frac") or 0.25)
                    if qty_init > 0:
                        if label == "TP1":
                            q_part = max(
                                0.0,
                                min(qty_init * float(tp1_frac), qty_init if qty_remain_meta <= 0 else qty_remain_meta),
                            )
                            ev["qty"] = float(q_part)
                            # actualizar remanente estimado
                            remain = (qty_remain_meta if qty_remain_meta > 0 else qty_init) - q_part
                            ev["qty_remain"] = max(0.0, float(remain))
                        elif label == "TP2":
                            # Si ya descontamos TP1, usar qty_remain_meta como base
                            base = (
                                qty_remain_meta
                                if qty_remain_meta > 0
                                else max(0.0, qty_init - qty_init * float(tp1_frac))
                            )
                            q_part = max(0.0, min(base, qty_init * float(tp2_frac)))
                            ev["qty"] = float(q_part)
                            ev["qty_remain"] = max(0.0, float(base - q_part))
                    else:
                        # Fallback a fracciones si no conocemos el tamaño
                        if label == "TP1":
                            ev["qty"] = float(tp1_frac)
                            ev["qty_remain"] = max(0.0, 1.0 - float(tp1_frac))
                        elif label == "TP2":
                            ev["qty"] = float(tp2_frac)
                            ev["qty_remain"] = max(0.0, 1.0 - float(tp1_frac) - float(tp2_frac))
                elif t_ev == "TRAIL_STOP":
                    # Cierre total: usar el remanente si es conocido
                    if qty_remain_meta > 0:
                        ev["qty"] = float(qty_remain_meta)
                        ev["qty_remain"] = 0.0
                    elif qty_init > 0:
                        ev["qty"] = float(qty_init)
                        ev["qty_remain"] = 0.0
                    else:
                        ev["qty"] = 1.0
                        ev["qty_remain"] = 0.0
        except Exception:
            pass

    def _paper_active(self) -> bool:
        """Devuelve True si debemos usar capital ficticio y actualizar su balance."""
        try:
            return (not bool(getattr(self.cfg, "execute_orders", False))) and bool(
                getattr(self.cfg, "use_fake_capital_when_dry", True)
            )
        except Exception:
            return False

    def _paper_get_balance(self) -> float:
        """Obtiene el balance paper actual (inicializa desde cfg si no existe)."""
        try:
            bal = getattr(self, "_paper_balance", None)
            if bal is None:
                bal = float(getattr(self.cfg, "fake_capital_usdt", 0.0) or 0.0)
                self._paper_balance = float(bal)
            return float(self._paper_balance)
        except Exception:
            return float(getattr(self.cfg, "fake_capital_usdt", 0.0) or 0.0)

    def _paper_set_balance(self, value: float) -> float:
        """Actualiza balance paper y sincroniza cache visible de wallet."""
        try:
            # El efectivo de cruzado puede ser negativo mientras lo respalda el PnL de otro contrato.
            shared = self.futures.active and self.futures.book.cross and self.futures.book.manager.list_open()
            v = float(value) if shared else max(0.0, float(value))
        except Exception:
            v = 0.0
        self._paper_balance = v
        # reflejar también en config y wallet cache para que Telegram lo vea
        try:
            self.cfg.fake_capital_usdt = max(0.0, float(v))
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
            if (ev.get("meta") or {}).get("live") or not self._paper_active():
                return
            t_ev = str(ev.get("type") or "").upper()
            meta = ev.get("meta") or {}
            delta = None
            if t_ev == "FUNDING":
                delta = float(ev["funding"])
            elif t_ev in {"TP_PARTIAL", "LIQ_PARTIAL"}:
                try:
                    pnl_part = float(ev.get("pnl_part_bruto") or 0.0)
                except Exception:
                    pnl_part = 0.0
                try:
                    fees = float(ev.get("fees_part_total") or 0.0)
                except Exception:
                    fees = 0.0
                delta = float(pnl_part - fees)
            elif t_ev == "CLOSE":
                try:
                    if ev.get("pnl_net") is not None:
                        pnl_net_all = float(ev["pnl_net"])
                    else:
                        pnl = float(ev.get("pnl") or 0.0)
                        fees = float(ev.get("fees") or 0.0)
                        funding = float(ev.get("funding") or 0.0)
                        pnl_net_all = float(pnl - fees + funding)
                except Exception:
                    pnl_net_all = None

                # Fallback extra para backtesting: reconstruir desde entry/exit/qty/side
                if pnl_net_all is None:
                    try:
                        entry = float(ev["entry"])
                        exit_ = float(ev["exit"])
                        # elegir cantidad a cerrar
                        qty_val = None
                        for qc in [
                            ev.get("qty"),
                            ev.get("qty_closed"),
                            (meta or {}).get("qty_closed"),
                            (meta or {}).get("qty"),
                        ]:
                            try:
                                if qc is not None:
                                    qty_val = float(qc)
                                    break
                            except Exception:
                                continue
                        if qty_val is None:
                            qty_val = 0.0
                        side = str(ev.get("side") or "long").lower()
                        gross = (exit_ - entry) * qty_val if side == "long" else (entry - exit_) * qty_val
                        fees = float(ev.get("fees") or 0.0)
                        funding = float(ev.get("funding") or 0.0)
                        pnl_net_all = float(gross - fees + funding)
                    except Exception:
                        pnl_net_all = None

                if pnl_net_all is None:
                    delta = None
                else:
                    # Evitar doble conteo: restar lo ya realizado en parciales (neto)
                    try:
                        meta2 = ev.get("meta") or {}
                        partial_bruto = float(meta2.get("partial_pnl_bruto") or 0.0)
                        partial_fees_tot = float(meta2.get("partial_fees_total") or 0.0)
                        partial_net = float(partial_bruto - partial_fees_tot)
                    except Exception:
                        partial_net = 0.0
                    delta = float(pnl_net_all - partial_net - float(meta.get("funding_booked") or 0))
            if delta is None:
                return
            cur = self._paper_get_balance()
            next_balance = cur + float(delta)
            if self.futures.active:
                next_balance = round(next_balance, 8)
            new_bal = self._paper_set_balance(next_balance)
            if self.futures.active:
                if new_bal > next_balance:
                    # Déficit excepcional al agotar la garantía. Hacer explícito el ajuste en el registro.
                    ev["insurance_usdt"] = new_bal - next_balance
                delta = round(new_bal - cur, 8)
            ev["meta"] = {**meta, "paper_delta": float(delta), "paper_balance": float(new_bal)}
        except Exception:
            if self.futures.active:
                if self.paper:
                    self.paper.db.failed.set()
                raise

    async def _notify_trade_event(self, cid: int, symbol: str, ev: dict) -> None:
        """Publica el parcial ya contabilizado, con texto si falla la imagen."""
        text = self.notifier.fmt_tp_sl(ev)
        if not isinstance(self.notifier, TelegramNotifier):
            await self.notifier.send_text(text)
            return
        meta = ev.get("meta") or {}
        thread = f"TRADE:{symbol.upper()}:{meta.get('interval', 'ALL')}:{meta.get('entry_at', '')}"
        await self.notifier.texts_sent()
        try:
            await self.notifier.create_and_send_candle_chart(cid, ev, thread, caption=text)
        except Exception as exc:
            log.warning("Gráfico de parcial no disponible para %s (%s)", symbol, type(exc).__name__)
            await self.notifier.send_to_chat_thread(cid, thread, text)

    async def _on_mark_price(self, symbol: str, mark: float, next_ms: int, at_ms: int):
        if self.paper:
            await self.paper.before_market()
        if self.futures.active and self.futures.update(symbol, mark, next_ms, at_ms):
            await self.futures.sync()

    async def _tell(self, label: str, send: Callable[[], Awaitable[object]]) -> None:
        """Telegram se atiende aparte y en orden. La consola es inmediata."""
        if isinstance(self.notifier, TelegramNotifier):
            self.outbox.post(label, send)
        else:
            await send()

    async def _complete[T](self, work: Coroutine[Any, Any, T]) -> T:
        """Una orden enviada se termina de registrar aunque se cancele a quien la pidió."""
        if not self.cfg.execute_orders:
            return await work
        task = asyncio.create_task(work, name="bybit:orden")
        self._critical.add(task)
        task.add_done_callback(self._critical.discard)
        return await asyncio.shield(task)

    async def settle_orders(self) -> None:
        """Espera a que terminen de registrarse las órdenes ya enviadas."""
        if self._critical:
            await asyncio.wait(set(self._critical), timeout=15)

    def _fresh_quote(
        self, symbol: str, since: float, quote: tuple[float, float | None, float | None]
    ) -> tuple[float, float | None, float | None] | None:
        """Tras una espera larga decide con el último precio del socket, no con el que quedó retenido."""
        worker = self.ticker_workers.get(symbol)
        if worker is None or time.monotonic() - since < 1:
            return quote
        age = worker.get_status().get("last_message_ago")
        # Sin un precio reciente es mejor esperar al siguiente que cerrar con uno antiguo.
        return worker.latest() if age is not None and age <= 10 else None

    async def _on_tick_price(self, symbol: str, last: float, bid: float | None, ask: float | None):
        if self.paper:
            since = time.monotonic()
            await self.paper.before_market()
            quote = self._fresh_quote(symbol, since, (last, bid, ask))
            if quote is None:
                return
            last, bid, ask = quote
        self.watch.ticks[symbol] = time.monotonic()
        self.last_prices[symbol] = last
        await self._process_price(symbol, last, bid, ask, "tick")
        if self.alerts:
            changed = await self.alerts.on_price(symbol, last)
            if changed and self.paper:
                await self.paper.checkpoint()

    async def _on_trade_price(self, symbol: str, last: float):
        if self.paper:
            await self.paper.before_market()
        await self._process_price(symbol, last, None, None, "trade")

    async def _process_price(self, symbol: str, last: float, bid: float | None, ask: float | None, context: str):
        """Ticker y trades comparten la misma secuencia de parciales y cierres."""

        async def work() -> None:
            # El aviso forma parte del trabajo protegido. Un apagado no puede dejar un cierre real sin comunicar.
            await self._deliver(symbol, await self._settle_price(symbol, last, bid, ask, context))

        await self._complete(work())

    async def _settle_price(
        self, symbol: str, last: float, bid: float | None, ask: float | None, context: str
    ) -> list[tuple[int, dict | str]]:
        """Decide y contabiliza. Los avisos se devuelven para enviarlos fuera del bloqueo."""
        notices: list[tuple[int, dict | str]] = []
        since = time.monotonic()
        async with self._price_locks.setdefault(symbol, asyncio.Lock()):
            if self.futures.active and not await self.futures.sync():
                return []
            quote = self._fresh_quote(symbol, since, (last, bid, ask))
            if quote is None:
                return []
            last, bid, ask = quote
            before = []
            if self.paper:
                # on_price reemplaza los metadatos. Evitar serializar toda la cartera por cada tick sin cambios.
                before = [(p, p.meta) for p in self._get_pm_for(self.paper.cid).list_open(symbol)]
                if not before:
                    return []
            for cid, manager in list(self.pm_by_user.items()):
                for ev in manager.on_price(symbol, last, bid, ask, execution_enabled=self.cfg.execute_orders):
                    if ev["type"] == "TRAIL_UPDATE":
                        continue
                    meta = ev["meta"]
                    interval = str(meta.get("interval") or "ALL")
                    is_partial = ev["type"] == "TP_PARTIAL"
                    if not manager.has_open(symbol, interval):
                        continue
                    elsewhere, exit_price = None, last
                    if meta.get("live"):
                        if not exits.on_hold(meta):
                            await self._maybe_execute_event_order(symbol, ev, ev["market"], context=context)
                        if is_partial:
                            manager.reconcile_partial(ev)
                        order = ev.get("order") or {}
                        if order.get("reason") == "already_flat":
                            is_partial = False
                            exit_price, elsewhere = self._elsewhere(symbol, meta, order, last)
                            del ev["order"]
                        elif not order.get("executed"):
                            if order and not is_partial:
                                meta["stop_hit"] = True  # Aunque el precio rebote, la salida sigue pendiente.
                            if order and (text := self._close_failed(symbol, meta, order, is_partial)):
                                notices.append((cid, text))
                            continue
                        elif not is_partial and order["qty"] < ev["qty"] and not math.isclose(order["qty"], ev["qty"]):
                            meta["qty"] = meta["qty_remain"] = ev["qty"] - order["qty"]
                            meta["execution_unconfirmed"] = meta["stop_hit"] = True
                            notices.append((cid, f"⚠️ Cierre incompleto de {symbol}. Verifica Bybit."))
                            continue
                    else:
                        self._apply_offline_qty_defaults(ev)
                    if is_partial:
                        self._paper_apply_for_event(ev)
                        notices.append((cid, {**ev, "meta": ev["meta"].copy()}))
                        if ev["qty_remain"] > 0 or not meta.get("qty_init"):
                            continue
                    exit_price = (ev.get("order") or {}).get("price") or exit_price
                    closed = manager.close(symbol, interval, exit_price=exit_price, closed_at=int(time.time()))
                    if closed is None:
                        continue
                    closed["reason"] = elsewhere or (ev.get("label") if is_partial else "TRAIL_STOP")
                    if ev.get("order"):
                        closed["order"] = ev["order"]
                    self._paper_apply_for_event(closed)
                    self._set_reentry_guard(symbol, interval, "BUY" if closed["side"] == "long" else "SELL")
                    notices.append((cid, closed))
            # Una salida que la vela dejó pendiente se ejecuta con el primer precio disponible.
            notices.extend(await self._close_due(symbol, last, int(time.time())))
            if self.paper:
                if notices or any(exits.decisive(p.meta) != exits.decisive(old) for p, old in before):
                    await self.paper.checkpoint(tuple(ev for _, ev in notices if isinstance(ev, dict)))
                elif any(p.meta != old for p, old in before):
                    self.paper.save_soon()
        return notices

    async def _deliver(self, symbol: str, notices: list[tuple[int, dict | str]]) -> None:
        """El render de imágenes y la cola de Telegram no interrumpen la siguiente decisión."""
        for cid, notice in notices:
            try:
                if isinstance(notice, str):
                    await self._tell(symbol, lambda text=notice: self.notifier.send_text(text))
                elif notice["type"] == "TP_PARTIAL":
                    event = {**notice, "meta": dict(notice["meta"])}
                    await self._tell(symbol, lambda c=cid, e=event: self._notify_trade_event(c, symbol, e))
                else:
                    await self._send_close(cid, notice)
            except Exception as exc:
                log.warning("No se pudo notificar el evento de %s (%s)", symbol, type(exc).__name__)

    def _mark_exits(self, sym: str, tf: str, strat) -> None:
        """Anota en cada posición lo que exige la última vela, en el mismo paso que mueve la estrategia.

        La anotación se guarda con la posición. Si fallan la marca, la base de datos o la orden, si la vela
        se recuperó tarde o si el proceso se reinicia, la salida sigue pendiente y no espera otra vela.
        """
        condition = strat.last_condition or {}
        for manager in self.pm_by_user.values():
            position = manager.get_open(sym, tf)
            if position is None:
                continue
            meta = position.meta
            long = position.side == "long"
            exits.on_weakness(meta, position.side, strat.weak_long_at if long else strat.weak_short_at)
            # La salida clásica de spot espera al primer parcial. La de LazyBear no tiene parciales.
            waits = meta.get("category") != "linear" and not meta.get("tp1_done") and not exits.is_momentum(meta)
            if (strat.close_long if long else strat.close_short) and not waits:
                meta["exit_due"] = {
                    "close_long": bool(strat.close_long),
                    "close_short": bool(strat.close_short),
                    "cond_long": bool(strat.last_cond_long),
                    "cond_short": bool(strat.last_cond_short),
                    **{key: condition[key] for key in CLOSE_DETAILS if condition.get(key) is not None},
                }
            else:
                # La condición ya no se cumple en la vela más reciente.
                if meta.pop("exit_due", None) and not meta.get("stop_hit"):
                    exits.settled(meta)

    async def _close_due(self, sym: str, price: float, at: int, tf: str | None = None) -> list[tuple[int, dict | str]]:
        """Cierra lo que exigió la última vela. Quien llama tiene el bloqueo de precio del símbolo."""
        notices: list[tuple[int, dict | str]] = []
        for cid, manager in list(self.pm_by_user.items()):
            for position in manager.list_open(sym):
                meta = position.meta
                interval = str(meta.get("interval"))
                if "exit_due" not in meta or (tf is not None and interval != tf):
                    continue
                if exits.on_hold(meta) or bool(meta.get("live")) != self.cfg.execute_orders:
                    continue
                order, elsewhere, exit_price = None, None, price
                due = meta["exit_due"]  # Otra vela puede retirarla mientras la orden está en camino.
                if self.cfg.execute_orders:
                    order = await self._validate_and_place(
                        sym, {"type": "CLOSE", "interval": interval, "price": price, "qty": meta.get("qty")}
                    )
                    # La posición pudo cambiar de metadatos mientras Bybit respondía.
                    meta = position.meta
                    if not order["executed"] and order["reason"] == "already_flat":
                        exit_price, elsewhere = self._elsewhere(sym, meta, order, price)
                        order = None  # No hubo orden del bot.
                    elif not order["executed"]:
                        if text := self._close_failed(sym, meta, order):
                            notices.append((cid, text))
                        continue
                    elif order.get("fee_close") is not None:
                        meta["fees_close"] = order["fee_close"]
                meta.pop("exit_due", None)
                closed = manager.close(sym, interval, exit_price=order["price"] if order else exit_price, closed_at=at)
                if not closed:
                    continue
                closed.update(due)
                if order:
                    closed["order"] = self._build_order_msg(order)
                closed["reason"] = elsewhere or self._close_reason(closed["side"], due)
                self._paper_apply_for_event(closed)
                self._set_reentry_guard(sym, interval, "BUY" if closed["side"] == "long" else "SELL")
                notices.append((cid, closed))
        return notices

    async def tg_get_wallet_overview(self) -> dict[str, Any]:
        """Obtiene el resumen de billetera para responder a un comando de Telegram.

        En modo dry-run (execute_orders=False) y si está habilitado el capital ficticio,
        retorna el capital ficticio como total/disponible para que la UI refleje el "paper".
        """
        exec_on = bool(getattr(self.cfg, "execute_orders", False))
        use_fake = (not exec_on) and bool(getattr(self.cfg, "use_fake_capital_when_dry", True))
        fake_cap = float(getattr(self.cfg, "fake_capital_usdt", 0.0) or 0.0)
        if use_fake:
            # Reflejar capital ficticio como si fuera el total/disponible
            ov = {
                "accountType": "DRY",
                "total": self._paper_get_balance() if self.futures.active else fake_cap,
                "available": self._paper_available() if self.paper or self.futures.active else fake_cap,
            }
            self._wallet_cache = ov
            return ov
        if exec_on and self.trader:
            try:
                wb = await asyncio.to_thread(self.trader.get_wallet_overview)
                self._wallet_cache = wb
                return wb
            except Exception:
                pass
        # Fallback al cache si existe
        try:
            if isinstance(self._wallet_cache, dict):
                return dict(self._wallet_cache)
        except Exception:
            pass
        return {"accountType": "N/A", "total": 0.0, "available": 0.0}

    async def tg_get_unified_balances(self) -> list[dict[str, Any]]:
        """Lista balances por moneda de la cuenta UNIFIED (para Telegram)."""
        if self.cfg.execute_orders and self.trader:
            try:
                items = await asyncio.to_thread(self.trader.get_unified_balances)
                return items or []
            except Exception:
                pass
        return []

    async def tg_spot_sell_base(self, symbol: str, qty: float) -> dict[str, Any]:
        """Vende en spot bajo el mismo bloqueo que usan las órdenes de la estrategia."""
        sym = str(symbol or "").strip().upper()
        failure = {"executed": False, "action": "SPOT_SELL", "symbol": sym}
        try:
            q = float(qty)
        except (ValueError, TypeError):
            q = 0.0
        if not math.isfinite(q) or q <= 0 or not sym:
            return {**failure, "reason": "qty_invalid"}
        lock = self._order_locks.setdefault(sym, asyncio.Lock())
        if lock.locked():
            return {**failure, "reason": "order_in_progress"}
        async with lock:
            if self._closed or not self.cfg.execute_orders or not self.trader:
                return {**failure, "reason": "EXEC_DISABLED"}
            if self._x_lock.get(sym, {}).get("market") == "spot":
                return {**failure, "reason": "managed_spot_position"}
            try:
                response = await asyncio.to_thread(self.trader.place_spot_market_sell, sym, q)
                if response is None:
                    return {**failure, "reason": "qty_invalid"}
                return await self._market_result(response, sym, "SELL", q, "spot", "SPOT_SELL")
            except Exception as exc:
                if self._refused(exc):
                    return {**failure, "reason": "order_rejected"}
                log.warning("Venta manual sin confirmar en %s (%s)", sym, type(exc).__name__)
                return {**failure, "reason": "execution_unconfirmed"}

    async def _set_leverage_bulk(self, symbols: list[str], leverage: int) -> list[str]:
        """Aplica el cambio por lotes y devuelve los símbolos sin confirmación."""
        trader = self.trader
        if not trader:
            raise RuntimeError("Sin conexión privada")

        async def apply(symbol: str) -> bool:
            if self._closed or not self.cfg.execute_orders or self.trader is not trader:
                return False
            try:
                response = await asyncio.to_thread(trader.set_leverage, symbol, leverage)
                return response.get("ok") is True or str(response.get("retCode")) in {"0", "110043"}
            except Exception as exc:
                log.warning("Apalancamiento sin confirmar en %s (%s)", symbol, type(exc).__name__)
                return False

        failed = []
        for offset in range(0, len(symbols), 5):
            if offset:
                await asyncio.sleep(0.2)
            batch = symbols[offset : offset + 5]
            results = await asyncio.gather(*(apply(symbol) for symbol in batch))
            failed.extend(sym for sym, ok in zip(batch, results, strict=True) if not ok)
        return failed

    async def tg_set_market_and_leverage(self, market: str, leverage: int | None) -> tuple[str, int]:
        """Serializa los cambios de mercado con la activación de la sesión privada."""
        m = str(market).lower()
        if m not in {"spot", "linear"}:
            raise ValueError("Mercado inválido.")
        if leverage is not None and (m != "linear" or not 1 <= int(leverage) <= 125):
            raise ValueError("Apalancamiento inválido.")
        async with self._execution_lock:
            if self._closed:
                raise RuntimeError("El bot está detenido")
            if m != self.cfg.market:
                if (self.cfg.execute_orders or self.paper) and m == "spot" and self.cfg.trade_direction != "BUY":
                    raise ValueError("Selecciona BUY antes de cambiar a spot.")
                selected = await self._market_symbols(m)
                if self.stream_refs or self._x_lock or any(pm.list_open() for pm in self.pm_by_user.values()):
                    raise ValueError("Hay planes o posiciones abiertos. Ciérralos antes de cambiar de mercado.")
                refs = self.symbol_refs.copy()
                if set(refs) - set(selected):
                    raise ValueError("Hay alertas de pares no disponibles en ese mercado. Cancélalas antes de cambiar.")
                for sym, count in refs.items():
                    for _ in range(count):
                        await self.release_symbol(sym)
                self.cfg.market = m
                self._set_market_symbols(selected)
                self.last_prices.clear()
                self.futures.quotes.clear()
                self.futures.through_ms = 0
                if self.alerts:
                    self.alerts.reset_prices()
                if self.trader:
                    self.trader.set_category(m)
                if self._private_exec_worker:
                    await self._private_exec_worker.set_category(m)
                for sym, count in refs.items():
                    for _ in range(count):
                        await self.retain_symbol(sym)
            if leverage is not None:
                if self.cfg.execute_orders:
                    failed = await self._set_leverage_bulk(self._active_symbols.copy(), int(leverage))
                    if failed:
                        log.warning("Apalancamiento sin confirmar en %s", ", ".join(failed))
                        raise ValueError(
                            f"No se confirmó el apalancamiento en {len(failed)} pares. "
                            "El cambio puede ser parcial. Compruébalo en Bybit."
                        )
                self.cfg.futures_leverage = int(leverage)
            return self.cfg.market, self.cfg.futures_leverage

    async def tg_set_margin_mode(self, mode: str, expected_scope: str) -> str:
        """Cambia el margen tras la confirmación de alcance en Telegram."""
        mode = mode.lower().strip()
        if mode not in {"isolated", "cross"} or self.cfg.market != "linear":
            raise ValueError("Modo de margen o mercado inválido")
        async with self._execution_lock:
            if self._closed or self.cfg.market != "linear":
                raise RuntimeError("Se cerró la sesión de futuros")
            if self.cfg.execute_orders:
                if not self.trader:
                    raise RuntimeError("Sin conexión privada")
                scope = await asyncio.to_thread(self.trader.margin_switch_scope)
                if scope != expected_scope:
                    raise RuntimeError("Cambió el alcance del margen")
                if scope == "account":
                    target = "ISOLATED_MARGIN" if mode == "isolated" else "REGULAR_MARGIN"
                    await asyncio.to_thread(self.trader.set_account_margin_mode, target)
                    profile = await asyncio.to_thread(self.trader.get_account_profile)
                    if profile.get("marginMode") != target:
                        raise RuntimeError("No se pudo verificar el nuevo margen")
                elif scope == "symbol":
                    for sym in self._active_symbols:
                        await asyncio.to_thread(
                            self.trader.switch_margin_mode,
                            sym,
                            mode,
                            self.cfg.futures_leverage,
                        )
                else:
                    raise RuntimeError("Alcance del margen desconocido")
            elif expected_scope != "paper":
                raise RuntimeError("La sesión de Bybit está inactiva")
            elif self.futures.active and self.cfg.futures_margin_mode != mode and self.futures.book.manager.list_open():
                raise ValueError("Cierra los futuros simulados antes de cambiar el modo de margen.")
            self.cfg.futures_margin_mode = mode
            return mode

    async def tg_set_order_pct(self, pct: float) -> float:
        """Ajusta el porcentaje de capital a utilizar por operación vía Telegram."""
        try:
            v = float(pct)
        except Exception:
            v = getattr(self.cfg, "order_pct", 0.01)
        # clamp 0.001 - 1.0
        v = max(0.001, min(1.0, v))
        self.cfg.order_pct = v
        return v

    async def _stop_private(self) -> None:
        if self._private_exec_worker is not None:
            await self._private_exec_worker.stop()
        if self._private_exec_task is not None:
            if self._private_exec_worker and not self._private_exec_worker.is_connected():
                self._private_exec_task.cancel()
            await asyncio.gather(self._private_exec_task, return_exceptions=True)
        self._private_exec_task = self._private_exec_worker = None
        if self.trader is not None:
            await asyncio.to_thread(self.trader.close)
            self.trader = None
        self._wallet_cache = None

    async def tg_set_execute_orders(self, enabled: bool) -> bool:
        """Telegram puede pausar y reanudar solo si el proceso arrancó autorizado."""
        async with self._execution_lock:
            if not enabled:
                self.cfg.execute_orders = False
                await self._stop_private()
                return False
            if self._closed or not self._execution_allowed or self.cfg.execution_blocker():
                self.cfg.execute_orders = False
                return False
            if self.trader is not None:
                return self.cfg.execute_orders
            if any(not (p.meta or {}).get("live") for pm in self.pm_by_user.values() for p in pm.list_open()):
                log.warning("Cierra primero las posiciones simuladas para reanudar la ejecución")
                self.cfg.execute_orders = False
                return False
            self.cfg.execute_orders = False
            try:
                self.trader = BybitTrader(
                    api_key=self.cfg.bybit_api_key,
                    api_secret=self.cfg.bybit_api_secret,
                    testnet=self.cfg.bybit_testnet,
                    category=self.cfg.market,
                )
                self._wallet_cache = await asyncio.to_thread(self.trader.get_wallet_overview)
                self._private_exec_worker = PrivateExecWorker(
                    self.cfg.bybit_api_key,
                    self.cfg.bybit_api_secret,
                    testnet=self.cfg.bybit_testnet,
                    category=self.cfg.market,
                    on_message=self._on_private_exec,
                    ping_every=self.cfg.ws_ping_interval,
                    ping_timeout=self.cfg.ws_ping_timeout,
                    heartbeat=self.cfg.bybit_ping_heartbeat,
                )
                self._private_exec_task = asyncio.create_task(self._private_exec_worker.run(), name="bybit:execution")
                ready = await self._private_exec_worker.wait_connected(timeout=self.cfg.ws_ping_timeout)
                if self._closed or not ready:
                    raise RuntimeError("Sin confirmación del canal privado de ejecuciones")
                self.cfg.execute_orders = True
                return True
            except Exception as exc:
                log.error("No se pudo iniciar Bybit privado (%s)", type(exc).__name__)
                await self._stop_private()
                return False

    async def tg_get_current_settings(self) -> dict[str, Any]:
        """Arma un snapshot de configuración para responder a Telegram.

        Incluye información de capital ficticio y la fuente de capital efectiva usada
        para el sizing por porcentaje.
        """
        # Valores base desde config
        market = str(self.cfg.market).lower()
        order_pct = float(getattr(self.cfg, "order_pct", 0.01))
        lev = int(getattr(self.cfg, "futures_leverage", 10))
        mmode = str(getattr(self.cfg, "futures_margin_mode", "isolated")).lower()
        exec_on = bool(getattr(self.cfg, "execute_orders", False))
        # Capital ficticio (paper)
        fake_cap = float(getattr(self.cfg, "fake_capital_usdt", 0.0) or 0.0)
        use_fake_when_dry = bool(getattr(self.cfg, "use_fake_capital_when_dry", True))
        # Wallet cache (best-effort, no llamada de red aquí)
        try:
            wallet_total = float((getattr(self, "_wallet_cache", None) or {}).get("total", 0.0))
        except Exception:
            wallet_total = 0.0
        # Decidir fuente efectiva
        use_fake_now = (not exec_on) and use_fake_when_dry
        effective_total_usd = float(fake_cap if use_fake_now else wallet_total)
        effective_source = "fake" if use_fake_now else "real" if exec_on else "none"
        # Trailing/TP settings
        trailing_type = str(getattr(self.cfg, "trailing_type", "percent")).lower()
        trail_pct = float(getattr(self.cfg, "trail_pct", 0.015))
        chand_k = float(getattr(self.cfg, "chandelier_k", 3.0))
        chand_period = int(getattr(self.cfg, "chandelier_period", 14))
        tp1_pct = float(getattr(self.cfg, "tp1_pct", 0.02))
        tp2_pct = float(getattr(self.cfg, "tp2_pct", 0.05))
        tp1_frac = float(getattr(self.cfg, "tp1_frac", 0.5))
        tp2_frac = float(getattr(self.cfg, "tp2_frac", 0.25))
        # Una preferencia local no acredita el margen efectivo de la cuenta.
        scope = None
        actual_margin = None
        if market == "linear" and exec_on and self.trader:
            try:
                trader = self.trader
                profile = await asyncio.to_thread(trader.get_account_profile)
                scope = trader.margin_switch_scope(profile)
                if scope == "account":
                    actual_margin = {
                        "ISOLATED_MARGIN": "isolated",
                        "REGULAR_MARGIN": "cross",
                        "PORTFOLIO_MARGIN": "portfolio",
                    }.get(str(profile.get("marginMode")))
            except Exception as exc:
                log.warning("Margen de Bybit no disponible (%s)", type(exc).__name__)
        return {
            "market": market,
            "order_pct": order_pct,
            "futures_leverage": lev,
            "futures_margin_mode": mmode,
            "futures_margin_scope": scope,
            "futures_margin_actual": actual_margin,
            "order_qty": self.cfg.order_qty,
            "order_usd": self.cfg.order_usd,
            "spot_entry_min_usdt": MIN_SPOT_ENTRY_USDT,
            "execute_orders": exec_on,
            # Capital ficticio (paper)
            "fake_capital_usdt": fake_cap,
            "use_fake_capital_when_dry": use_fake_when_dry,
            "effective_total_usd": effective_total_usd,
            "effective_capital_source": effective_source,
            # salidas
            "exit_mode": self.cfg.exit_mode,
            "exit_stop_atr": self.cfg.exit_stop_atr,
            "exit_tight_atr": self.cfg.exit_tight_atr,
            "trailing_type": trailing_type,
            "trail_pct": trail_pct,
            "chandelier_k": chand_k,
            "chandelier_period": chand_period,
            # EMA55/BE/clamp tunables
            "ema55_trail_init_pct": float(getattr(self.cfg, "ema55_trail_init_pct", 0.015)),
            "ema55_trail_pre_tp1_pct": float(getattr(self.cfg, "ema55_trail_pre_tp1_pct", 0.005)),
            "entry_clamp_pre_tp1_pct": float(getattr(self.cfg, "entry_clamp_pre_tp1_pct", 0.0005)),
            "be_offset_pct": float(getattr(self.cfg, "be_offset_pct", 0.002)),
            # partial TPs
            "tp1_pct": tp1_pct,
            "tp2_pct": tp2_pct,
            "tp1_frac": tp1_frac,
            "tp2_frac": tp2_frac,
        }

    async def list_live_linear_position_symbols(self) -> list[tuple[str, str]]:
        """Incluye ambas piernas y monedas de liquidación independientemente del streaming."""
        if not self.cfg.execute_orders or not self.trader or self.cfg.market != "linear":
            return []
        rows = await asyncio.to_thread(self.trader.list_linear_positions)
        return sorted({(row["symbol"], "long" if row["side"] == "Buy" else "short") for row in rows})

    async def get_live_trades_text(self) -> str:
        """Resume posiciones lineales sin abrir conexiones privadas en simulación."""
        if not self.cfg.execute_orders or not self.trader:
            return "Ejecución deshabilitada: no hay conexión privada a Bybit."
        pos = await asyncio.to_thread(self.trader.list_linear_positions)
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
            sym = str(it.get("symbol") or "?").upper()
            try:
                sz = float(it.get("size") or it.get("positionQty") or it.get("qty") or 0)
            except Exception:
                sz = 0.0
            side_raw = (it.get("side") or it.get("positionSide") or "").strip().lower()
            side_disp = "Long" if side_raw.startswith("buy") or side_raw.startswith("long") else "Short"
            key = (sym, side_disp.lower())
            if key in included:
                continue
            included.add(key)
            entry = 0.0
            with contextlib.suppress(Exception):
                entry = float(it.get("avgPrice") or it.get("entryPrice") or it.get("avgEntryPrice") or 0)
            mark_val = 0.0
            with contextlib.suppress(Exception):
                mark_val = float(it.get("markPrice") or it.get("lastPrice") or 0.0)
            if not mark_val:
                with contextlib.suppress(Exception):
                    mark_val = float(self.last_prices.get(sym) or 0.0)
            # Calcular ROE aproximado y uPnL
            roe = None
            upnl = None
            # 1) Preferir uPnL provisto por Bybit
            with contextlib.suppress(Exception):
                upnl = float(it.get("unrealisedPnl") or it["unrealizedPnl"])
            # 2) Si no viene, calcularlo con entry/mark/size (lineal)
            if (upnl is None) and entry and mark_val and sz:
                try:
                    upnl = (mark_val - entry) * sz if side_disp.lower() == "long" else (entry - mark_val) * sz
                except Exception:
                    upnl = None
            # ROE% ≈ (mark-entry)/entry * leverage
            if entry and mark_val:
                with contextlib.suppress(Exception):
                    base = (
                        (mark_val - entry) / entry * 100.0
                        if side_disp.lower() == "long"
                        else (entry - mark_val) / entry * 100.0
                    )
                    lev = None
                    with contextlib.suppress(Exception):
                        lev = float(it.get("leverage") or 0) or None
                    if lev and lev > 1:
                        base *= lev
                    roe = base
            lev_val = None
            with contextlib.suppress(Exception):
                lev_val = float(it.get("leverage") or 0)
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
        """Informa éxito solo si la lectura posterior de Bybit confirma saldo cero."""
        sym = symbol.upper()
        if not self.cfg.execute_orders or not self.trader or self.cfg.market != "linear":
            return "Cierre no disponible: ejecución deshabilitada o mercado no es linear."
        result = await self._validate_and_place(sym, {"type": "CLOSE", "manual_flatten": True})
        if result.get("executed"):
            # Sin precio de ejecución individual no se inventa un PnL para el cierre global.
            for manager in self.pm_by_user.values():
                for position in manager.list_open(sym):
                    if (position.meta or {}).get("live") and position.meta.get("category") == "linear":
                        position.open = False
                        position.meta.update(exit_at=int(time.time()), qty_remain=0.0, reason="MANUAL_FLATTEN")
            return f"✅ Cierre a MARKET confirmado en {sym}. Restante: 0"
        return f"⚠️ No se confirmó el cierre de {sym}. Verifica la posición en Bybit."

    async def tg_bybit_close_all(self) -> str:
        if not self.cfg.execute_orders or not self.trader or self.cfg.market != "linear":
            return "Cierre no disponible: ejecución deshabilitada o mercado no es linear."
        try:
            symbols = sorted({sym for sym, _ in await self.list_live_linear_position_symbols()})
        except Exception:
            return "No se pudieron consultar posiciones en Bybit."
        if not symbols:
            return "No hay posiciones abiertas para cerrar."
        return "\n".join([await self.tg_bybit_close_symbol(sym) for sym in symbols])

    async def get_spot_trades_text(self) -> str:
        """Muestra órdenes abiertas y holdings relevantes por símbolo para SPOT."""
        if not self.cfg.execute_orders or not self.trader:
            return "Ejecución deshabilitada: no hay conexión privada a Bybit."
        if str(self.cfg.market).lower() != "spot":
            return "📂 Trades (Spot): configure el mercado en SPOT para ver órdenes/holdings."
        lines = ["📂 Trades (Bybit — Spot):\n"]
        any_info = False
        # Por cada símbolo en seguimiento
        for sym in sorted(self.symbol_refs.keys()):
            # Órdenes abiertas
            try:
                orders = await asyncio.to_thread(self.trader.list_open_orders, sym)
            except Exception:
                orders = []
            if orders:
                any_info = True
                lines.append(f"• {sym} — Órdenes abiertas:")
                for od in orders[:5]:
                    try:
                        side = (od.get("side") or "").title()
                        otype = od.get("orderType") or "—"
                        qty = od.get("qty") or od.get("orderQty") or "—"
                        price = od.get("price") or "—"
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

            if not self.cfg.execute_orders or not self.trader:
                return "Ejecución deshabilitada: no hay conexión privada a Bybit."
            trader = self.trader
            limit = max(1, min(int(limit), 100))

            # Helper: parse timestamp to seconds and string
            def _parse_when(t) -> tuple[int | None, str]:
                if t is None:
                    return None, "—"
                try:
                    ts = int(t)
                    if ts > 10_000_000_000:  # ms
                        ts //= 1000
                    return ts, time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(ts))
                except Exception:
                    return None, str(t)

            # Caso especial: en FUTUROS (linear) listar posiciones cerradas (trades completados) con PnL
            if cat == "linear":
                rows = await asyncio.to_thread(trader.get_trade_history, cat, limit, closed=True)
                if rows:
                    lines: list[str] = ["📋 Historial de ventas (cerradas)", ""]
                    sep = "\n────────────────────\n"
                    for idx, it in enumerate(rows[: int(limit)]):
                        try:
                            sym = str(it.get("symbol") or "?").upper()
                            side = (it.get("side") or it.get("positionSide") or "").title() or "—"
                            # Campos de get_closed_pnl
                            oid = it.get("orderId")
                            otype = it.get("orderType") or "—"
                            exect = it.get("execType") or "—"
                            closed_size = it.get("closedSize") or it.get("size") or "—"
                            qty = it.get("qty") or "—"
                            order_price = it.get("orderPrice") or "—"
                            entry = it.get("avgEntryPrice") or "—"
                            exitp = it.get("avgExitPrice") or "—"
                            cum_entry_val = it.get("cumEntryValue") or "—"
                            cum_exit_val = it.get("cumExitValue") or "—"
                            fill_count = it.get("fillCount") or "—"
                            leverage = it.get("leverage") or "—"
                            open_fee = it.get("openFee") or "—"
                            close_fee = it.get("closeFee") or "—"
                            pnl = it.get("closedPnl") or it.get("realisedPnl") or it.get("realizedPnl")
                            t_upd = it.get("updatedTime") or it.get("execTime")
                            t_cre = it.get("createdTime")
                            _, when_upd = _parse_when(t_upd)
                            _, when_cre = _parse_when(t_cre)

                            # signo PnL
                            try:
                                pnlf = float(pnl if pnl is not None else "")
                                pnl_s = ("+" if pnlf >= 0 else "") + (f"{pnlf:.6g}")
                            except Exception:
                                pnl_s = None

                            lines.append(f"🔹 {sym}")
                            lines.append(f"• Acción: {side}")
                            if oid:
                                lines.append(f"• Orden: {oid}")
                            if otype not in (None, "", "—"):
                                lines.append(f"• Tipo: {otype}")
                            if exect not in (None, "", "—"):
                                lines.append(f"• Exec: {exect}")
                            if qty not in (None, "", "—"):
                                lines.append(f"• Qty: {qty}")
                            if closed_size not in (None, "", "—"):
                                lines.append(f"• Tamaño cerrado: {closed_size}")
                            if order_price not in (None, "", "—"):
                                lines.append(f"• Precio: {order_price}")
                            if entry not in (None, "", "—"):
                                lines.append(f"• Entrada prom: {entry}")
                            if exitp not in (None, "", "—"):
                                lines.append(f"• Salida prom: {exitp}")
                            if cum_entry_val not in (None, "", "—"):
                                lines.append(f"• Valor entrada: {cum_entry_val}")
                            if cum_exit_val not in (None, "", "—"):
                                lines.append(f"• Valor salida: {cum_exit_val}")
                            if fill_count not in (None, "", "—"):
                                lines.append(f"• Fills: {fill_count}")
                            if leverage not in (None, "", "—"):
                                lines.append(f"• Leverage: {leverage}")
                            if open_fee not in (None, "", "—"):
                                lines.append(f"• Fee abrir: {open_fee}")
                            if close_fee not in (None, "", "—"):
                                lines.append(f"• Fee cerrar: {close_fee}")
                            if pnl_s is not None:
                                emoji = "✅" if pnl_s.startswith("+") else "❌"
                                lines.append(f"• PnL: {pnl_s} {emoji}")
                            if when_cre != "—":
                                lines.append(f"• Creado: {when_cre}")
                            if when_upd != "—":
                                lines.append(f"• Actualizado: {when_upd}")
                            if idx != min(len(rows), int(limit)) - 1:
                                lines.append(sep)
                        except Exception:
                            continue
                    return "\n".join(lines).rstrip()
                # Si no hay PnL cerrado, caer al flujo de ejecuciones recientes como fallback

            # Unified Trading API — executions (pybit)
            items = await asyncio.to_thread(trader.get_trade_history, cat, limit)
            if not items:
                return "📋 Historial de ventas\n—"

            # Tomar los más recientes hasta `limit`
            recent = list(items[: int(limit)])

            # Agrupar por orderId si existe; si no, por (symbol, side, price, minuteBucket)
            groups: dict[tuple, list[dict]] = {}
            for it in recent:
                try:
                    sym = str(it.get("symbol") or "?").upper()
                    side = (it.get("side") or it.get("execSide") or "").title() or "—"
                    price = it.get("execPrice") or it.get("price") or it.get("lastPrice") or "—"
                    t_raw = it.get("execTime") or it.get("ts") or it.get("transactTime")
                    ts, _ = _parse_when(t_raw)
                    oid = it.get("orderId") or it.get("orderLinkId")
                    minute = (ts // 60) if isinstance(ts, int) else 0
                    key = (oid or None, sym, side, str(price), minute)
                    groups.setdefault(key, []).append(it)
                except Exception:
                    # Si algo falla, dejarlo como un grupo aislado por su execId
                    key = (it.get("execId") or id(it),)
                    groups.setdefault(key, []).append(it)

            # Ordenar grupos por ts más reciente dentro del grupo (desc)
            def _group_time(g: list[dict]) -> int:
                best = 0
                for it in g:
                    t_raw = it.get("execTime") or it.get("ts") or it.get("transactTime")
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
                sym = str(it0.get("symbol") or "?").upper()
                side = (it0.get("side") or it0.get("execSide") or "").title() or "—"
                price = it0.get("execPrice") or it0.get("price") or it0.get("lastPrice") or "—"
                t_raw = it0.get("execTime") or it0.get("ts") or it0.get("transactTime")
                ts, when = _parse_when(t_raw)

                lines.append(f"🔹 {sym}")
                lines.append(f"• Acción: {side}")
                if len(grp) == 1:
                    qty = it0.get("execQty") or it0.get("lastQty") or it0.get("orderQty") or "—"
                    fee = it0.get("execFee") or it0.get("fee")
                    lines.append(f"• Cantidad: {qty}")
                    lines.append(f"• Precio: {price}")
                    if fee not in (None, ""):
                        lines.append(f"• Fee: {fee}")
                    lines.append(f"• Fecha: {when}")
                else:
                    lines.append(f"• Precio: {price}")
                    lines.append(f"• Fecha: {when}")
                    lines.append("• Operaciones:")

                    # Listar fills en orden cronológico (más antiguo → más reciente)
                    def _ts_of(it):
                        t = it.get("execTime") or it.get("ts") or it.get("transactTime")
                        s, _ = _parse_when(t)
                        return s or 0

                    for sub in sorted(grp, key=_ts_of):
                        q = sub.get("execQty") or sub.get("lastQty") or sub.get("orderQty") or "—"
                        f = sub.get("execFee") or sub.get("fee") or "—"
                        lines.append(f"\t•\tqty={q} → fee={f}")
                # Separador entre grupos, excepto después del último
                if idx != len(sorted_groups) - 1:
                    lines.append(sep)

            return "\n".join(lines).rstrip()
        except Exception as e:
            log.warning("No se pudo consultar el historial de Bybit (%s)", type(e).__name__)
            return "No se pudo consultar el historial de Bybit."

    def _paper_available(self) -> float:
        """Las compras spot y el margen lineal ya reservados no financian otra entrada."""
        if self.futures.active:
            return self.futures.available()
        balance = self._paper_get_balance()
        if self.paper:
            for pm in self.pm_by_user.values():
                for pos in pm.list_open():
                    if pos.meta.get("live"):
                        continue
                    if self.cfg.market == "linear":
                        balance -= float(pos.meta["entry"]) * float(pos.meta["qty_remain"]) / pos.meta["leverage"]
                    elif is_spot_usdt(self.cfg.market, pos.symbol):
                        balance -= float(pos.meta["entry"]) * float(pos.meta.get("qty_remain") or 0)
        return max(0.0, balance)

    def _order_size(
        self, symbol: str, price_hint: float | None, lot: dict | None = None
    ) -> tuple[float, Decimal | None]:
        """Devuelve cantidad base estimada e importe de compra si el par spot cotiza en USDT."""
        cfg = self.cfg
        spot = is_spot_usdt(cfg.market, symbol)
        if cfg.order_qty > 0 and not spot:
            return float(cfg.order_qty), None
        price = float(price_hint or self.last_prices.get(symbol.upper()) or 0)
        if not math.isfinite(price) or price <= 0:
            return 0.0, None

        if cfg.order_qty > 0:
            target = Decimal(str(cfg.order_qty)) * Decimal(str(price))
        elif cfg.order_usd > 0:
            target = Decimal(str(cfg.order_usd))
        elif cfg.order_pct > 0:
            if self._paper_active():
                total = self._paper_get_balance()
            else:
                total = float((self._wallet_cache or {}).get("total") or 0)
            if not math.isfinite(total) or total <= 0:
                return 0.0, None
            target = Decimal(str(total)) * Decimal(str(cfg.order_pct))
            if cfg.market == "linear":
                target *= cfg.futures_leverage
        else:
            return 0.0, None

        if spot:
            amount = entry_usdt(target, lot)
            if self._paper_active() and amount > Decimal(str(self._paper_available())):
                return 0.0, None
            return float(amount / Decimal(str(price))), amount
        return float(target) / price, None

    def _compute_order_qty(self, symbol: str, price_hint: float | None) -> float:
        """Calcula el tamaño para el gestor local sin enviar órdenes."""
        try:
            return self._order_size(symbol, price_hint)[0]
        except (ValueError, TypeError, ArithmeticError):
            return 0.0

    def _release_entry(self, sym: str) -> None:
        self._x_lock.pop(sym.upper(), None)
        self._release_symbol_entry_lock(sym, "BUY")
        self._release_symbol_entry_lock(sym, "SELL")

    async def _market_result(
        self,
        response: dict | None,
        symbol: str,
        side: str,
        qty: float,
        market: str,
        action: str,
        *,
        quote_amount: Decimal | None = None,
    ) -> dict:
        """Un acuse V5 no acredita ejecución. Verifica los fills o el estado final."""
        details = {
            "category": market,
            "symbol": symbol,
            "side": side,
            "action": action,
            "qty": qty,
            "orderType": "Market",
            "executed": False,
        }
        if quote_amount is not None:
            details["quote_usdt"] = float(quote_amount)
        if not response or response.get("retCode") not in (0, "0"):
            return {**details, "reason": "order_rejected"}
        oid = (response.get("result") or {}).get("orderId")
        if not oid:
            return {**details, "reason": "execution_unconfirmed"}
        details["order_id"] = oid
        for delay in (0, 0.3, 0.7):
            if delay:
                await asyncio.sleep(delay)
            record = self._fills_by_order.get(oid, {})
            filled = record.get("sum_qty", 0)
            # Una compra por importe se confirma por el total cotizado. La estimación
            # de unidades base puede alcanzarse antes de que termine la ejecución.
            amount = record.get("sum_quote", 0) if quote_amount is not None else filled
            requested = float(quote_amount) if quote_amount is not None else qty
            if (
                record.get("symbol") == symbol
                and record.get("category") in (market, None)
                and filled > 0
                and (amount >= requested or math.isclose(amount, requested))
            ):
                price = record["sum_quote"] / filled
                fee, base = record["sum_fee"], record["base_fee"]
                details["liquidity"] = liquidity(record)
                break
            if not delay or not self.trader or not self.cfg.execute_orders:
                continue
            try:
                row = await asyncio.to_thread(self.trader.get_order_status, symbol, market, oid)
                if row.get("orderStatus") not in {
                    "Filled",
                    "PartiallyFilledCanceled",
                    "Cancelled",
                    "Rejected",
                    "Deactivated",
                }:
                    continue
                filled = float(row.get("cumExecQty") or 0)
                if filled == 0:
                    return {**details, "reason": "order_not_filled"}
                price = float(row.get("avgPrice") or 0)
                if not all(math.isfinite(v) and v > 0 for v in (filled, price)):
                    continue
                fee, base = quote_fees(symbol, price, row.get("cumFeeDetail") or {})
                break
            except Exception:
                log.warning("No se pudo consultar la orden en %s", symbol)
        else:
            return {**details, "reason": "execution_unconfirmed"}
        if fee is not None:
            details["fee_open" if action == "OPEN" else "fee_close"] = fee
        if market == "spot" and side == "BUY" and base > 0:
            # La comisión de compra en base ya salió del inventario disponible.
            details["base_fee"] = base
        return {**details, "executed": True, "qty": filled, "price": price}

    async def _validate_and_place(self, sym: str, sig: dict) -> dict:
        """Serializa por símbolo, comprueba los filtros vigentes y evita reenvíos inciertos."""
        sym = sym.upper()
        side = str(sig.get("type") or "").upper()
        failure = {"symbol": sym, "executed": False, "side": side, "action": "CLOSE" if side == "CLOSE" else "OPEN"}
        async with self._order_locks.setdefault(sym, asyncio.Lock()):
            trader = self.trader
            if self._closed or not self.cfg.execute_orders or not trader:
                return {**failure, "reason": "EXEC_DISABLED"}
            market = self.cfg.market
            if market not in {"linear", "spot"} or side not in {"BUY", "SELL", "CLOSE"}:
                return {**failure, "reason": "invalid_order"}
            tracker = None
            try:
                if side == "CLOSE":
                    return await self._close_market(sym, sig, market)
                if market == "spot" and side == "SELL":
                    return {**failure, "reason": "spot_short_unsupported"}
                price = float(sig.get("price") or 0)
                if price <= 0 or not math.isfinite(price):
                    return {**failure, "reason": "invalid_price"}
                if sym in self._x_lock:
                    return {**failure, "reason": "locked_wait_close"}
                if not self.cfg.order_qty and not self.cfg.order_usd and self.cfg.order_pct:
                    self._wallet_cache = await asyncio.to_thread(trader.get_wallet_overview)
                filters = await asyncio.to_thread(trader.get_symbol_filters, sym)
                lot = filters["lotSizeFilter"]
                try:
                    qty, quote = self._order_size(sym, price, lot)
                    if qty <= 0 or not math.isfinite(qty):
                        return {**failure, "reason": "invalid_qty"}
                    # Bybit valida el importe cotizado exacto en compras spot por USDT.
                    qty = float(BybitTrader.market_quantity(lot, qty, None if quote is not None else price))
                except (ValueError, ArithmeticError) as exc:
                    return {**failure, "reason": "size_invalid", "details": [str(exc)]}
                if (
                    self._closed
                    or not self.cfg.execute_orders
                    or trader is not self.trader
                    or market != self.cfg.market
                ):
                    return {**failure, "reason": "EXEC_DISABLED"}
                tracker = {"state": "pending", "side": side, "interval": sig.get("interval"), "market": market}
                tracker["sent_ms"] = int(time.time() * 1000)
                self._x_lock[sym] = tracker
                kwargs = {"quote_amount": quote} if quote is not None else {}
                known = {"signal": dict(sig), "filters": filters, "quote": quote}
                self.recovery.note(tracker, "OPEN", qty, **known)
                try:
                    response = await asyncio.to_thread(trader.place_market_order, sym, side, qty, **kwargs)
                except Exception as exc:
                    if not self._refused(exc):
                        if isinstance(exc, OrderUncertain):
                            tracker["unsure"]["link_id"] = exc.link_id
                        raise
                    # No salió ninguna orden, así que el símbolo sigue disponible.
                    self._release_entry(sym)
                    log.warning("Bybit no aceptó %s en %s (%s)", side, sym, self._refusal(exc))
                    return {**failure, "reason": "order_rejected", "details": [self._refusal(exc)]}
                tracker["unsure"]["order_id"] = ((response or {}).get("result") or {}).get("orderId")
                details = await self._market_result(response, sym, side, qty, market, "OPEN", quote_amount=quote)
                if details["executed"]:
                    self._accept_entry(tracker, details, filters, quote)
                    del tracker["unsure"]
                elif details["reason"] != "execution_unconfirmed":
                    self._release_entry(sym)
                return details
            except Exception as exc:
                if tracker is None:
                    log.warning("No se pudo preparar %s en %s (%s)", side, sym, type(exc).__name__)
                    return {**failure, "reason": "order_rejected", "details": [self._refusal(exc)]}
                log.error("No se pudo confirmar %s en %s (%s)", side, sym, type(exc).__name__)
                return {**failure, "reason": "execution_unconfirmed"}

    @staticmethod
    def _refused(exc: Exception) -> bool:
        """Solo un rechazo explícito o un fallo anterior al envío garantizan que no hay nada en curso."""
        return isinstance(exc, (OrderNotSent, InvalidRequestError, ValueError))

    @staticmethod
    def _refusal(exc: Exception) -> str:
        code = getattr(exc, "status_code", None)
        return f"código {code}" if code is not None else type(exc).__name__

    def _accept_entry(self, tracker: dict, details: dict, filters: dict, quote: Decimal | None) -> None:
        """Anota el inventario que queda disponible y los límites con los que se podrá reducir."""
        lot = filters["lotSizeFilter"]
        available = Decimal(str(details["qty"])) - Decimal(str(details.get("base_fee", 0)))
        step = Decimal(str(lot.get("qtyStep") or lot.get("basePrecision") or lot["stepSize"]))
        available = (available // step) * step
        tracker.update(state="open", qty=float(available), order_id=details["order_id"])
        details["position_qty"] = float(available)
        details["tick_size"] = (filters.get("priceFilter") or {}).get("tickSize")
        if quote is not None:
            details["spot_lot"] = dict(lot)
        if tracker["market"] == "linear":
            details.update(
                leverage=self.cfg.futures_leverage,
                margin=self.cfg.futures_margin_mode,
                qty_step=float(step),
                min_qty=float(lot.get("minOrderQty") or step),
                maintenance=exits.maintenance_rate(filters),
            )

    async def _close_market(self, sym: str, sig: dict, market: str) -> dict:
        """Una salida automática está limitada al inventario de la entrada de este proceso."""
        failure = {"symbol": sym, "action": "CLOSE", "category": market, "executed": False}
        trader = self.trader
        if not trader or self._closed or not self.cfg.execute_orders:
            return {**failure, "reason": "EXEC_DISABLED"}
        if market == "linear" and sig.get("manual_flatten"):
            summary = await asyncio.to_thread(trader.flatten_position, sym)
            if summary.get("remaining") != 0:
                return {**failure, "reason": "close_unconfirmed"}
            self._release_entry(sym)
            return {**failure, "executed": True, "close_summary": summary}
        tracked = self._x_lock.get(sym)
        if not tracked or tracked.get("market") != market or tracked.get("interval") != sig.get("interval"):
            return {**failure, "reason": "no_tracked_position"}
        if tracked["state"] != "open":
            return {**failure, "reason": "execution_unconfirmed"}
        remaining = tracked["qty"]
        requested = remaining if sig.get("qty") is None else float(sig["qty"])
        if not math.isfinite(requested) or requested <= 0 or remaining <= 0:
            return {**failure, "reason": "invalid_qty"}
        qty = min(requested, remaining)
        side = "SELL" if tracked["side"] == "BUY" else "BUY"
        tracked["state"] = "closing"
        known = {"before": remaining, "label": sig.get("label")}
        try:
            if market == "linear":
                response = await asyncio.to_thread(trader.place_reduce_only_market, sym, side, qty)
            else:
                response = await asyncio.to_thread(trader.place_spot_market_sell, sym, qty)
        except Exception as exc:
            if self._refused(exc):
                tracked["state"] = "open"
                log.warning("Bybit no aceptó el cierre de %s (%s)", sym, self._refusal(exc))
                return {**failure, "reason": "order_rejected", "details": [self._refusal(exc)]}
            tracked["state"] = "pending"
            log.error("No se pudo confirmar el cierre de %s (%s)", sym, type(exc).__name__)
            if isinstance(exc, OrderUncertain):
                self.recovery.note(tracked, "CLOSE", qty, link_id=exc.link_id, **known)
            return {**failure, "reason": "execution_unconfirmed"}
        if response is None:
            tracked["state"] = "open"
            return {**failure, **await self._why_not_reduced(sym, tracked)}
        # Sus ejecuciones pueden llegar antes que este acuse. Desde aquí se reconocen como propias.
        tracked.setdefault("sent", set()).add(((response or {}).get("result") or {}).get("orderId"))
        result = await self._market_result(response, sym, side, qty, market, "CLOSE")
        if not result["executed"]:
            unsure = result["reason"] == "execution_unconfirmed"
            tracked["state"] = "pending" if unsure else "open"
            if unsure and result.get("order_id"):
                self.recovery.note(tracked, "CLOSE", qty, order_id=result["order_id"], **known)
            return result
        left = max(0.0, float(Decimal(str(remaining)) - Decimal(str(result["qty"]))))
        result["remaining"] = left
        if math.isclose(remaining, result["qty"]):
            result["remaining"] = 0.0
            self._release_entry(sym)
        elif sig.get("partial") and left > 0:
            tracked.update(state="open", qty=left)
        else:
            tracked.update(state="pending", qty=left)
            fill = {"qty": result["qty"], "price": result["price"], "fee": result.get("fee_close")}
            self.recovery.note(tracked, "CLOSE", qty, fill=fill, **known)
            result.update(executed=False, reason="partial_close", remaining=left)
        return result

    async def _why_not_reduced(self, sym: str, tracked: dict) -> dict[str, Any]:
        """Distingue una posición que se cerró fuera del bot de una cantidad que no llega al mínimo."""
        trader = self.trader
        assert trader is not None
        try:
            flat = await asyncio.to_thread(trader.is_flat, sym, tracked["side"], tracked["qty"])
        except Exception as exc:
            log.warning("No se pudo leer la posición de %s (%s)", sym, type(exc).__name__)
            return {"reason": "order_rejected"}
        if not flat:
            return {"reason": "below_minimum"}
        found = await self.recovery.explain(sym, tracked)
        self._release_entry(sym)
        return {"reason": "already_flat", "outside": found}

    @staticmethod
    def _elsewhere(sym: str, meta: dict, order: dict, price: float) -> tuple[float, str]:
        """Precio y motivo de un cierre que no hizo el bot. Sin sus ejecuciones el resultado es una estimación."""
        found = order.get("outside") or {}
        if not found:
            log.warning("%s ya estaba cerrada en Bybit. El resultado local es una estimación.", sym)
            return price, "EXTERNAL_CLOSE"
        if found["fee"] is not None:
            meta["fees_close"] = found["fee"]
        return found["price"], found["reason"]

    def _close_failed(self, sym: str, meta: dict, order: dict, partial: bool = False) -> str | None:
        """Un rechazo claro se reintenta. Un resultado incierto se consulta en Bybit antes de repetir nada."""
        if order["reason"] in UNCERTAIN:
            known = bool(meta.get("execution_unconfirmed"))
            meta["execution_unconfirmed"] = True
            return None if known else f"⚠️ No se confirmó el cierre de {sym}. Verifica Bybit mientras lo consulto."
        if self.recovery.outside(self._x_lock.get(sym)):
            # Otra orden redujo la posición, así que el rechazo es normal. El aviso será el de ese cierre.
            if not partial:
                meta["exit_retry_at"] = time.monotonic() + 2
            return None
        if partial:
            return f"⚠️ Bybit no aceptó un parcial de {sym} ({order['reason']}). Esa parte sigue abierta con el stop activo."
        if exits.postpone(meta) not in (1, 6):
            return None
        return f"⚠️ Bybit no aceptó el cierre de {sym} ({order['reason']}). La posición sigue abierta y lo reintento."

    @staticmethod
    def _close_reason(side: str, due: dict) -> str:
        return "OPPOSITE_CONDITION" if due["cond_short" if side == "long" else "cond_long"] else "CLOSE_CONDITION"

    def _parse_kline_item(self, item, sym: str, tf: str):
        """Convierte un elemento crudo de kline en tupla OHLC listada."""
        if isinstance(item, (list, tuple)) and len(item) == 7:
            try:
                _, _, o, h, low, c, t = item
                o = float(o)
                h = float(h)
                low = float(low)
                c = float(c)
                t = int(t)
                if t <= 0 or not valid_ohlc(o, h, low, c):
                    return None
                return o, h, low, c, t
            except Exception as e:
                log.warning("[KLINE] No se pudo castear OHLC para %s %s: %r (err=%s)", sym, tf, item, e)
                return None
        log.warning("[KLINE] Item inválido (se requieren 7 elementos) en cola %s %s: %r", sym, tf, item)
        return None

    def _resolve_subscribers(self, sym: str, tf: str):
        """Obtiene los chats suscritos al símbolo y timeframe indicados."""
        if not self._use_on_demand:
            return [0]
        subs_map = getattr(self.notifier, "subscriptions", {})
        if not isinstance(subs_map, dict):
            return []
        sym_tf = (sym, tf)
        try:
            return [cid for cid, subs in subs_map.items() if sym_tf in (subs or set())]
        except Exception:
            return []

    @staticmethod
    def _build_order_msg(od: dict) -> dict:
        """Limita los datos mostrados a los de la operación."""
        keys = (
            "executed",
            "action",
            "side",
            "qty",
            "price",
            "category",
            "leverage",
            "margin",
            "fee_open",
            "fee_close",
            "position_qty",
            "quote_usdt",
            "spot_lot",
            "tick_size",
            "reason",
            "details",
            "orderType",
            "order_id",
            "liquidity",
            "qty_step",
            "min_qty",
            "maintenance",
        )
        return {key: od[key] for key in keys if od.get(key) is not None}

    async def _on_private_exec(self, msg: dict[str, Any]):
        """Incorpora fills deduplicados, actualiza la comisión de apertura y detecta cierres hechos fuera del bot."""
        if not isinstance(msg, dict) or str(msg.get("topic", "")).split(".", 1)[0] != "execution":
            return
        rows = msg.get("data") or []
        for row in rows if isinstance(rows, list) else [rows]:
            if not isinstance(row, dict):
                continue
            record = record_fill(self._fills_by_order, row)
            if not record:
                continue
            self.recovery.seen(row)
            for manager in self.pm_by_user.values():
                for position in manager.list_open(record["symbol"]):
                    meta = position.meta or {}
                    if meta.get("entry_order_id") != row["orderId"]:
                        continue
                    if record["sum_fee"] is not None and record["sum_qty"] >= meta.get("qty_init", 0):
                        meta["fees_open"] = record["sum_fee"]
                    if kind := liquidity(record):
                        meta["entry_liquidity"] = kind

    def _need_position_check(self, sig: dict | None, mode: str, market: str, strat) -> bool:
        """Determina si es necesario validar posiciones abiertas tras la señal."""
        if market != "linear":
            return False
        if sig is not None:
            return True
        if mode != "BOTH":
            return False
        try:
            return getattr(strat, "close_long", False) or getattr(strat, "close_short", False)
        except Exception:
            return False

    async def _send_close(self, cid: int, event: dict) -> None:
        """Registra el cierre al momento, una sola vez, y deja el aviso en segundo plano."""
        notifier = self.notifier
        text = notifier.fmt_close(event)
        if not isinstance(notifier, TelegramNotifier):
            await notifier.send_text(text)
            return
        meta = event["meta"]
        thread = f"TRADE:{event['symbol']}:{meta['interval']}:{meta.get('entry_at', '')}"
        notifier.record_trade(cid, event)
        self.outbox.post(event["symbol"], lambda: notifier.send_close_notice(cid, event, thread, text))

    async def _close_from_signal(self, sym: str, tf: str, price: float, t: int, reason: str) -> dict:
        """Aplica al registro local el precio y la comisión del cierre confirmado."""

        async def settle() -> dict:
            notices: list[tuple[int, dict | str]] = []
            async with self._price_locks.setdefault(sym, asyncio.Lock()):
                order = await self._validate_and_place(
                    sym, {"symbol": sym, "interval": tf, "type": "CLOSE", "price": price, "closed_at": t}
                )
                external = order.get("reason") == "already_flat"
                for cid, manager in list(self.pm_by_user.items()):
                    position = manager.get_open(sym, tf)
                    if not position or not position.meta.get("live"):
                        continue
                    if not order["executed"] and not external:
                        if order["reason"] != "no_tracked_position" and (
                            text := self._close_failed(sym, position.meta, order)
                        ):
                            notices.append((cid, text))
                        continue
                    if external:
                        exit_price, why = self._elsewhere(sym, position.meta, order, price)
                    else:
                        exit_price, why = order["price"], reason
                        if order.get("fee_close") is not None:
                            position.meta["fees_close"] = order["fee_close"]
                    position.meta.pop("exit_due", None)
                    event = manager.close(sym, tf, exit_price=exit_price, closed_at=t)
                    if event:
                        event["reason"] = why
                        if not external:
                            event["order"] = self._build_order_msg(order)
                        notices.append((cid, event))
            if not order["executed"] and not notices and order["reason"] in UNCERTAIN:
                # También sin posiciones automáticas, donde no hay un registro local que avise.
                notices.append((0, f"⚠️ No se confirmó el cierre de {sym} {tf}. Verifica Bybit."))
            await self._deliver(sym, notices)
            return order

        return await self._complete(settle())

    async def _enter(
        self,
        sym: str,
        tf: str,
        sig: dict,
        price: float,
        t: int,
        mode: str,
        market: str,
        pos_info: dict | None,
        tracked: dict | None,
        targets: list[int],
        strat,
    ) -> dict | None:
        """Orden y registro local van juntos, para que ninguna entrada confirmada quede sin gestionar."""
        done = await self._execute_signal(sym, tf, sig, price, t, mode, market, pos_info, tracked)
        if done:
            await self._notify_signal_to_users(sym, tf, done, targets, strat)
        return done

    async def _execute_signal(
        self,
        sym: str,
        tf: str,
        sig: dict,
        price: float,
        t: int,
        mode: str,
        market: str,
        pos_info: dict | None,
        closed_before: dict | None = None,
    ) -> dict | None:
        """Ejecuta una entrada o una salida, con verificación adicional antes de invertir.

        `closed_before` es la posición propia que había al cerrar la vela.
        """
        side = sig["type"].upper()
        sig = {**sig, "interval": tf}
        existing_side = (pos_info or {}).get("side")
        if market == "linear" and pos_info and sym not in self._x_lock:
            # También puede ser la posición propia, cerrada por un precio mientras se leía la cuenta.
            if closed_before is None or not await self._flat(sym):
                return {**sig, "order": {"executed": False, "reason": "external_position"}}
            existing_side = None
        close_only = mode in {"BUY", "SELL"} and side != mode
        reverse = mode == "BOTH" and market == "linear" and existing_side and existing_side != side
        if close_only or reverse:
            tracked = sym in self._x_lock
            closed = await self._close_from_signal(sym, tf, price, t, "OPPOSITE_CONDITION")
            # Un precio pudo cerrarla mientras se esperaba el turno. El resultado es el mismo.
            gone = tracked and sym not in self._x_lock
            if not closed["executed"] and not gone:
                return {**sig, "order": self._build_order_msg(closed)}
            if close_only:
                return None
            # Una posición manual adicional impide invertir el lado.
            if not await self._flat(sym):
                return {**sig, "order": {"executed": False, "reason": "position_not_flat"}}
        order = await self._validate_and_place(sym, sig)
        if order["executed"]:
            self._set_symbol_entry_lock(sym, side)
        return {**sig, "order": self._build_order_msg(order)}

    async def _flat(self, sym: str) -> bool:
        """Bybit puede tardar unas décimas en publicar la posición ya cerrada."""
        for wait in (0.2, 0.3, 0):
            if not self.trader:
                return False
            if not await asyncio.to_thread(self.trader.get_position, sym):
                return True
            await asyncio.sleep(wait)
        return False

    async def _handle_no_signal_close(
        self,
        sym: str,
        tf: str,
        price: float,
        t: int,
        mode: str,
        market: str,
        strat,
        pos_info: dict | None,
    ) -> None:
        """También permite salir en BOTH si el registro automático de posiciones está apagado."""
        if mode != "BOTH" or market != "linear" or sym not in self._x_lock:
            return
        if any(manager.has_open(sym, tf) for manager in self.pm_by_user.values()):
            return  # _notify_close_to_users procesa las posiciones gestionadas.
        side = (pos_info or {}).get("side")
        if (side == "BUY" and strat.close_long) or (side == "SELL" and strat.close_short):
            await self._close_from_signal(sym, tf, price, t, "CLOSE_CONDITION")

    def _entry_metadata(
        self,
        sym: str,
        tf: str,
        sig: dict,
        order: dict,
        condition: dict,
        entry_at: int,
    ) -> dict[str, Any]:
        """Registra el tamaño, los costes y las reglas vigentes en el momento de la entrada."""
        cfg = self.cfg
        market = order.get("category") or cfg.market
        price = float(order.get("price") or sig["price"])
        meta = {
            "interval": tf,
            "entry": price,
            "entry_at": entry_at,
            "live": bool(order.get("executed")),
            "category": market,
            "tp1_pct": cfg.tp1_pct,
            "tp2_pct": cfg.tp2_pct,
            "tp1_frac": cfg.tp1_frac,
            "tp2_frac": cfg.tp2_frac,
            "trailing_type": cfg.trailing_type,
            "trail_pct": cfg.trail_pct,
            "chandelier_k": cfg.chandelier_k,
            "ema55_pre_tp1_pct": cfg.ema55_trail_pre_tp1_pct,
            "entry_clamp_pre_tp1_pct": cfg.entry_clamp_pre_tp1_pct,
            "be_offset_pct": cfg.be_offset_pct,
            "fee_rate": cfg.fee_rate_linear if market == "linear" else cfg.fee_rate_spot,
        }
        ema = next(
            (data[k] for data in (sig, condition) for k in ("ema_slow_raw", "ema_slow") if data.get(k) is not None),
            None,
        )
        if ema is not None and float(ema) > 0:
            init, clamp = cfg.ema55_trail_init_pct, cfg.entry_clamp_pre_tp1_pct
            if sig["type"] == "BUY":
                trail = min(float(ema) * (1 - init), price * (1 - clamp))
            else:
                trail = max(float(ema) * (1 + init), price * (1 + clamp))
            meta.update(
                ema55_entry=float(ema),
                trail_stop=trail,
                trail_updated_at=entry_at,
                trail_init_source=f"ema55_{init:.4f}",
            )
        atr = sig.get("atr")
        if cfg.trailing_type == "chandelier":
            # Para pares de bajo precio, el ATR redondeado de la señal puede ser cero.
            strategy = self.strategies.get((sym, tf))
            if strategy is not None and strategy.chandelier_atr.value is not None:
                atr = strategy.chandelier_atr.value
            meta["chandelier_period"] = cfg.chandelier_period
        if atr is not None:
            meta["atr"] = float(atr)
        if exits.resolve(cfg.exit_mode, tf) == exits.LAZYBEAR:
            strategy = self.strategies.get((sym, tf))
            raw = strategy.atr.value if strategy is not None else None
            isolated = market == "linear" and (order.get("margin") or cfg.futures_margin_mode) == "isolated"
            meta.update(
                exits.setup(
                    "long" if sig["type"] == "BUY" else "short",
                    price,
                    raw if raw is not None else sig.get("atr"),
                    stop_atr=cfg.exit_stop_atr,
                    tight_atr=cfg.exit_tight_atr,
                    signal_at=int(sig.get("closed_at") or 0),
                    leverage=int(order.get("leverage") or cfg.futures_leverage) if isolated else None,
                    maintenance=float(order.get("maintenance") or 0.01),
                )
            )
        if order.get("fee_open") is not None:
            meta["fees_open"] = order["fee_open"]
        if oid := order.get("order_id"):
            meta["entry_order_id"] = oid
            record = self._fills_by_order.get(oid)
            if record and record.get("sum_fee") is not None and record["sum_qty"] >= order.get("qty", 0):
                meta["fees_open"] = record["sum_fee"]
        if order.get("liquidity"):
            meta["entry_liquidity"] = order["liquidity"]
        if order.get("margin"):
            meta["margin"] = order["margin"]
        if market == "linear":
            meta["leverage"] = int(order.get("leverage") or cfg.futures_leverage)
            meta.update({key: order[key] for key in ("qty_step", "min_qty") if order.get(key) is not None})
        if is_spot_usdt(market, sym):
            meta["spot_lot"] = dict(order.get("spot_lot") or {})
            if order.get("quote_usdt") is not None:
                meta["quote_usdt"] = float(order["quote_usdt"])
        qty = float(order.get("position_qty", order.get("qty")) or 0)
        if not meta["live"] and self._paper_active():
            if "spot_lot" in meta:
                try:
                    qty, amount = self._order_size(sym, price, meta["spot_lot"])
                    if amount is not None:
                        meta["quote_usdt"] = float(amount)
                except (ValueError, ArithmeticError):
                    qty = 0.0
            else:
                qty = self._compute_order_qty(sym, price_hint=price)
                if self.futures.active:
                    side = "long" if sig["type"] == "BUY" else "short"
                    qty = self.futures.entry_size(sym, side, meta, qty)
                    exits.keep_clear(meta, side, meta.get("initial_liquidation_price"))
        if qty > 0:
            meta.update(qty=qty, qty_init=qty, qty_remain=qty)
            if market == "linear":
                meta["margin_initial_usdt"] = price * qty / meta["leverage"]
        return meta

    async def _notify_signal_to_users(self, sym: str, tf: str, sig: dict, target_ids: list, strat):
        """Registra las entradas confirmadas antes de consultar datos para la presentación."""
        condition = getattr(strat, "last_condition", None) or {}
        signal = dict(sig)
        if condition.get("lb_color") is not None:
            signal.setdefault("lb_color", condition["lb_color"])
        order = sig.get("order") or {}
        live = sig.get("order") is not None or self.cfg.execute_orders
        confirmed = bool(order.get("executed") and float(order.get("qty") or 0) > 0)
        side = "long" if sig["type"] == "BUY" else "short"
        entry_at = int(time.time())
        thread = f"TRADE:{sym}:{tf}:{entry_at}"
        notifier = self.notifier
        recipients = []
        tick = order.get("tick_size")
        if self.paper and (live or (self.cfg.market == "spot" and side != "long")):
            return
        # La orden real ya contiene sus propios filtros. En simulación se toman
        # una sola vez por señal, antes de que el gestor reciba el primer tick.
        looked_up = False
        info = None
        for cid in target_ids:
            mode = self.cfg.trade_direction
            if isinstance(notifier, TelegramNotifier):
                mode = notifier.user_modes.get(cid, mode)
            # Una orden ejecutada siempre debe llegar al gestor, incluso si cambió el modo mientras se enviaba.
            if not live and mode in {"BUY", "SELL"} and mode != sig["type"]:
                continue
            manager = self._get_pm_for(cid)
            previous = manager.get_open(sym, tf)
            reverse = (
                self.paper is not None
                and self.cfg.market == "linear"
                and mode == "BOTH"
                and previous is not None
                and previous.side != side
            )
            if previous and not reverse:
                continue
            if live and not confirmed:
                reason = order.get("reason") or "sin ejecución confirmada"
                if reason in {"execution_unconfirmed", "close_unconfirmed", "partial_close", "locked_wait_close"}:
                    text = f"⚠️ Operación pendiente o sin confirmar en {sym} ({tf}). Verifica Bybit."
                else:
                    text = f"❌ No se abrió {sym} ({tf}). Motivo: {reason}"
                await self._tell_thread(sym, cid, thread, text)
                continue
            meta = {}
            if self.cfg.auto_open_positions:
                if not live and not looked_up:
                    looked_up = True
                    try:
                        info = await fetch_instrument_info(
                            self.cfg.market, sym, testnet=self.cfg.bybit_testnet, session=self._session
                        )
                        prices = (info or {}).get("priceFilter") or {}
                        tick = prices.get("tickSize") or prices.get("tick_size")
                        order = {"spot_lot": (info or {}).get("lotSizeFilter") or {}}
                        order["maintenance"] = exits.maintenance_rate(info)
                    except Exception as exc:
                        log.warning("Filtros no disponibles en %s (%s)", sym, type(exc).__name__)
                if not live and self.futures.active and not await self.futures.sync(sym, info):
                    continue
                current = manager.get_open(sym, tf)
                if not live and (self.cfg.execute_orders or (current is not None and current is not previous)):
                    continue
                # Un precio pudo ejecutar antes la salida de esta misma vela. La entrada contraria sigue siendo válida.
                reverse = reverse and current is not None
                closed = None
                if self.paper:
                    # El usuario pudo cambiar de plan mientras Bybit enviaba los filtros.
                    current_mode = self.paper.tg.user_modes.get(cid, self.cfg.trade_direction)
                    if (
                        self._closed
                        or self.strategies.get((sym, tf)) is not strat
                        or cid not in self._resolve_subscribers(sym, tf)
                        or current_mode != mode
                        or current_mode not in {"BOTH", sig["type"]}
                    ):
                        continue
                    if reverse:
                        # Una señal válida de signo opuesto libera el margen y realiza el resultado
                        # antes de calcular la nueva posición. Ambos cambios se confirman juntos.
                        closed = manager.close(sym, tf, float(signal["price"]), signal.get("closed_at"))
                        if not closed:
                            continue
                        closed["reason"] = "OPPOSITE_CONDITION"
                        self._paper_apply_for_event(closed)
                        self._set_reentry_guard(sym, tf, "BUY" if closed["side"] == "long" else "SELL")
                meta = self._entry_metadata(sym, tf, signal, order, condition, entry_at)
                if (
                    not live
                    and self._paper_active()
                    and (self.paper or self.futures.active or "spot_lot" in meta)
                    and not meta.get("qty_init")
                ):
                    if self.paper and closed:
                        await self.paper.checkpoint((closed,))
                        await self._send_close(cid, closed)
                    text = f"Señal {sym} ({tf}) sin apertura simulada. Revisa el tamaño y el saldo."
                    if "spot_lot" in meta:
                        text += f" La entrada mínima spot es de {MIN_SPOT_ENTRY_USDT} USDT."
                    elif self.futures.active:
                        text = f"Señal {sym} ({tf}) sin apertura simulada. {meta['size_error']}"
                    await self._tell_thread(sym, cid, thread, text)
                    continue
                if tick is not None:
                    with contextlib.suppress(ValueError, TypeError):
                        meta.update(tick_size=float(tick), price_scale=count_decimals_from_str(str(tick)))
                pos = manager.add(symbol=sym, side=side, tp=None, sl=None, meta=meta)
                if self.paper:
                    opened = {
                        "type": "OPEN",
                        "symbol": sym,
                        "side": side,
                        "reference": pos.reference,
                        "meta": meta,
                        "entry": meta["entry"],
                        "qty": meta.get("qty_init"),
                        "signal": signal,
                    }
                    await self.paper.checkpoint((closed, opened) if closed else (opened,))
                    if closed:
                        await self._send_close(cid, closed)
            recipients.append((cid, meta))
        for cid, meta in recipients:
            message = dict(signal)
            if meta:
                thread = f"TRADE:{sym}:{tf}:{meta['entry_at']}"
                message["open_setup"] = {"symbol": sym, "side": side, "price": meta["entry"], "meta": meta}
            caption = notifier.fmt_signal(message)
            if isinstance(notifier, TelegramNotifier):
                entry = meta.get("entry", sig["price"])
                chart = {**message, "symbol": sym, "side": side, "meta": dict(meta), "entry": entry}
                self.outbox.post(sym, functools.partial(self._send_entry, notifier, cid, chart, thread, caption))
            else:
                await notifier.send_text(caption)

    async def _tell_thread(self, sym: str, cid: int, thread: str, text: str) -> None:
        """Mantiene los avisos sin imagen en el mismo orden que los gráficos."""
        notifier = self.notifier
        if isinstance(notifier, TelegramNotifier):
            self.outbox.post(sym, lambda: notifier.send_to_chat_thread(cid, thread, text))
        else:
            await notifier.send_text(text)

    @staticmethod
    async def _send_entry(notifier: TelegramNotifier, cid: int, chart: dict, thread: str, caption: str) -> None:
        await notifier.texts_sent()
        try:
            await notifier.create_and_send_candle_chart(cid, chart, thread, caption=caption)
        except Exception as exc:
            log.warning("Gráfico de entrada no disponible en %s (%s)", chart["symbol"], type(exc).__name__)
            await notifier.send_to_chat_thread(cid, thread, caption)

    async def _notify_close_to_users(self, sym: str, tf: str, c: float, t: int, strat) -> None:
        """Cierra la posición del intervalo que emitió la condición de salida."""
        self._mark_exits(sym, tf, strat)
        if not any("exit_due" in p.meta for m in self.pm_by_user.values() if (p := m.get_open(sym, tf))):
            return
        if time.time() * 1000 - t > CLOSE_GRACE * 1000 and self.watch.fresh(sym):
            c = self.last_prices.get(sym, c)  # Una vela recuperada tarde no se cierra a su precio pasado.
        if self.futures.active and not await self.futures.sync():
            return  # Queda anotada en la posición. La ejecuta el primer precio con los datos completos.

        async def settle() -> None:
            async with self._price_locks.setdefault(sym, asyncio.Lock()):
                notices = await self._close_due(sym, c, t, tf)
                if self.paper and notices:
                    await self.paper.checkpoint(tuple(ev for _, ev in notices if isinstance(ev, dict)))
            await self._deliver(sym, notices)

        await self._complete(settle())

    async def _broadcast_condition_if_needed(self, sym: str, tf: str, strat, has_targets: bool):
        """Difunde la última condición de mercado cuando hay chats interesados."""
        cond = getattr(strat, "last_condition", None)
        if not cond:
            return
        msg_cond = (
            self.notifier.fmt_market_condition(cond) if hasattr(self.notifier, "fmt_market_condition") else str(cond)
        )

        # Enviar sólo mediante send_for si está disponible; no hay fallback legacy.
        if isinstance(self.notifier, TelegramNotifier):
            await self.notifier.send_for(sym, tf, msg_cond)
            return
        if not self._use_on_demand:
            await self.notifier.send_text(msg_cond)

    async def _recover_gap(self, sym: str, tf: str, close_ms: int) -> bool:
        """Rellena cierres perdidos sin disparar órdenes o avisos del pasado."""
        strategy = self.strategies[(sym, tf)]
        previous = strategy.last_closed_at
        code = INTERVAL_MAP[tf]
        if previous is not None and close_ms <= candle_end_ms(previous + 1, code):
            return True
        until = candle_start_ms(close_ms, code) - 1
        async with self._history_slot():
            bars = await fetch_ohlcv(
                self.cfg.market,
                sym,
                code,
                limit=self.cfg.warmup_limit,
                end_ms=until,
                testnet=self.cfg.bybit_testnet,
                session=self._session,
            )
        # La vela actual se decide una vez con el dato de WebSocket, aunque REST la incluya.
        bars = [bar for bar in bars if bar["closed_at"] <= until]
        if not bars or bars[-1]["closed_at"] != until:
            return False
        return await self._apply_closed_history(sym, tf, bars)

    async def _apply_closed_history(self, sym: str, tf: str, candles: list[dict]) -> bool:
        """Avanza solo por barras consecutivas. No opera en el pasado, pero anota la salida que siga vigente."""
        key = (sym, tf)
        strategy = self.strategies[key]
        previous = strategy.last_closed_at
        code = INTERVAL_MAP[tf]
        fresh = candles if previous is None else [c for c in candles if c["closed_at"] > previous]
        if not fresh:
            return previous is not None
        contiguous = all(
            current["closed_at"] == candle_end_ms(prior["closed_at"] + 1, code)
            for prior, current in zip(fresh, fresh[1:], strict=False)
        )
        if contiguous and previous is not None and fresh[0]["closed_at"] != candle_end_ms(previous + 1, code):
            if len(fresh) == self.cfg.warmup_limit:
                # Si el corte excede la ventana completa, reconstruir los indicadores desde cero.
                strategy = StrategyRT(
                    sym,
                    tf,
                    self.cfg.refractory_seconds,
                    strict_entry_lb=strategy.strict_entry_lb,
                    chandelier_period=self.cfg.chandelier_period,
                    collect_chart=self.cfg.web_enabled,
                )
                self.strategies[key] = strategy
            else:
                contiguous = False
        if not contiguous:
            log.warning("Histórico incompleto en %s %s. Se omite la señal hasta recuperar los cierres.", sym, tf)
            return False
        if self.paper and previous is not None:
            for index, bar in enumerate(fresh):
                strategy.on_candle_close(bar, compute_regime=index == len(fresh) - 1)
                self._advance_guards(sym, tf, strategy, bar)
            # Antes de ceder el control. Un guardado intermedio no puede dar la vela por vista sin su salida.
            self._mark_exits(sym, tf, strategy)
            await self.paper.db.incident(f"Recuperadas {len(fresh)} velas de {sym} {tf} sin operar en el pasado")
        else:
            strategy.replay(fresh)
            self._mark_exits(sym, tf, strategy)
        if previous is not None:
            log.info("Recuperadas %d velas de %s %s sin ejecutar señales históricas", len(fresh), sym, tf)
        return True

    def _advance_guards(self, sym: str, tf: str, strat, bar: dict) -> None:
        self._update_reentry_guard_touch(sym, tf, strat, bar["high"], bar["low"], bar["closed_at"])
        self._maybe_clear_reentry_guard(
            sym,
            tf,
            strat,
            bar["close"],
            bool(getattr(strat, "last_cond_long", False)),
            bool(getattr(strat, "last_cond_short", False)),
        )

    async def _parents_ready(self, sym: str, tf: str, at: int) -> bool:
        """En un cierre simultáneo la vela mayor puede llegar unos milisegundos después que la de entrada."""
        parents = self._deps(sym, tf)
        limit = time.monotonic() + PARENT_WAIT
        while any(self.watch.behind(sym, parent, at) for parent in parents):
            if time.monotonic() >= limit:
                return False
            await asyncio.sleep(0.02)
        return True

    async def _wait_for_bar(self, sym: str, tf: str, queue: asyncio.Queue):
        """Si el cierre no llega por WebSocket a su hora, lo pide por REST y lo procesa como vigente."""
        if not self.cfg.warmup_enabled:
            return await queue.get()
        key, code = (sym, tf), INTERVAL_MAP[tf]
        while True:
            last = self.strategies[key].last_closed_at
            seen, tries = self._repairs.get(key, (last, 0))
            if seen != last:
                tries = 0
            wait = CLOSE_GRACE * 2 ** min(tries, 5) if tries or last is None else 0.0
            if last is not None:
                wait = max(wait, (candle_end_ms(last + 1, code) - time.time() * 1000) / 1000 + CLOSE_GRACE)
            try:
                # Un equipo suspendido detiene este reloj. Se vuelve a mirar la hora real cada poco.
                async with asyncio.timeout(min(wait, self.watch.limit)):
                    return await queue.get()
            except TimeoutError:
                if last is not None and time.time() * 1000 < candle_end_ms(last + 1, code) + CLOSE_GRACE * 1000:
                    continue
                self._repairs[key] = (last, tries + 1)
            if self.paper:
                await self.paper.before_market()
            if queue.empty():
                await self._repair_bar(sym, tf, code, queue)

    async def _repair_bar(self, sym: str, tf: str, code: str, queue: asyncio.Queue) -> None:
        """Una vela reciente vuelve a la cola normal. Una antigua actualiza indicadores y salidas, no entradas."""
        async with self._history_slot():
            last = self.strategies[(sym, tf)].last_closed_at
            if last is None:
                await self._warmup_one(self.cfg.market, sym, code, tf)
                bars = []
            else:
                try:
                    bars = await fetch_ohlcv(
                        self.cfg.market, sym, code, limit=3, testnet=self.cfg.bybit_testnet, session=self._session
                    )
                except Exception as exc:
                    log.warning("No se pudo recuperar el cierre de %s %s (%s)", sym, tf, type(exc).__name__)
                    return
        if last is not None:
            if not bars or bars[-1]["closed_at"] <= last or not queue.empty():
                return
            bar = bars[-1]
            if time.time() * 1000 - bar["closed_at"] <= self.watch.limit * 1000:
                log.info("Cierre de %s %s recuperado por REST", sym, tf)
                queue.put_nowait((sym, code, *(bar[k] for k in ("open", "high", "low", "close", "closed_at"))))
                return
            async with self._history_slot():
                await self._warmup_one(self.cfg.market, sym, code, tf)
        if self.paper:
            await self.paper.checkpoint()

    async def _consume_kline(self, sym: str, tf: str, q: asyncio.Queue):
        """Consume cierres de vela, actualiza estrategia, ejecuta órdenes y notifica.

        Recibe OHLC real desde KlineWorker con formato ESTRICTO de 7 elementos:
        (symbol, interval_code, open, high, low, close, close_time).
        """
        cfg = self.cfg
        while True:
            item = await self._wait_for_bar(sym, tf, q)
            strat = self.strategies[(sym, tf)]
            try:
                if self.paper:
                    await self.paper.before_market()
                parsed = self._parse_kline_item(item, sym, tf)
                if not parsed:
                    continue
                o, h, low, c, t = parsed
                if strat.last_closed_at is not None and t <= strat.last_closed_at:
                    continue
                if cfg.warmup_enabled:
                    if not await self._recover_gap(sym, tf, t):
                        continue
                    strat = self.strategies[(sym, tf)]
                trader = self.trader if cfg.execute_orders else None

                ohlc = {"open": o, "high": h, "low": low, "close": c, "closed_at": t}
                if self.paper and time.time() * 1000 - t > self.watch.limit * 1000:
                    await self._apply_closed_history(sym, tf, [ohlc])
                    await self.paper.checkpoint()
                    continue
                tracked = self._x_lock.get(sym)
                sig = strat.on_candle_close(ohlc)
                self._mark_exits(sym, tf, strat)
                if sig and not await self._parents_ready(sym, tf, t):
                    log.warning("Señal omitida en %s %s. Falta el cierre simultáneo de una vela mayor.", sym, tf)
                    sig = None
                late = time.time() * 1000 - t > self.watch.limit * 1000
                if sig and (late if not self.paper else not self.watch.allow_entry(sym, tf, t)):
                    log.warning("Señal omitida por datos atrasados o incompletos en %s %s", sym, tf)
                    sig = None
                if sig and time.time() * 1000 - t > CLOSE_GRACE * 1000 and self.watch.fresh(sym):
                    # Una vela recuperada tarde entra al precio de ahora, igual que las salidas.
                    sig = {**sig, "price": self.last_prices.get(sym, c)}

                # Suscriptores para (sym, tf)
                target_ids = self._resolve_subscribers(sym, tf)
                has_targets = bool(target_ids)

                # Modo/mercado actuales
                try:
                    mode = str(cfg.trade_direction or "BUY").upper()
                except Exception:
                    mode = "BUY"
                try:
                    market = str(cfg.market).lower()
                except Exception:
                    market = "spot"

                # Obtener posición una sola vez si puede ser necesaria
                pos_info = None
                if trader and self._need_position_check(sig, mode, market, strat):
                    try:
                        pos_info = await asyncio.to_thread(trader.get_position, sym)
                    except Exception as exc:
                        # Sin conocer la cuenta no se abre nada, pero la salida de esta vela sigue su curso.
                        log.warning("Posición de %s no disponible (%s). Se omite la entrada.", sym, type(exc).__name__)
                        sig = None

                self._advance_guards(sym, tf, strat, ohlc)

                # Gateo multi-timeframe y reentrada antes de ejecutar
                if sig:
                    active: set[str] = set()
                    allowed_tf = None
                    stype = str(sig.get("type", "")).upper()
                    # Reentrada: bloquear si corresponde y anotar motivo
                    if self._is_reentry_blocked(sym, tf, stype):
                        try:
                            cond_cur = getattr(strat, "last_condition", {}) or {}
                            reasons = list(cond_cur.get("waiting_reasons") or [])
                            reasons.append("Reentrada: esperando pullback a EMA55 y continuación")
                            cond_cur["waiting_reasons"] = reasons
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
                                sym,
                                tf,
                                stype,
                                sorted(list(active)) if isinstance(active, set) else active,
                                allowed_tf,
                            )
                        except Exception:
                            pass
                        if allowed_tf != tf:
                            try:
                                cond_cur = getattr(strat, "last_condition", {}) or {}
                                reasons = list(cond_cur.get("waiting_reasons") or [])
                                if not allowed_tf:
                                    need = self._deps(sym, str(tf))
                                    active = set()
                                    with contextlib.suppress(Exception):
                                        active = self._mtf_active_set(sym, stype)
                                    missing = [d for d in need if d not in active]
                                    dir_key = "cond_long" if stype == "BUY" else "cond_short"
                                    if need:
                                        if missing:
                                            reasons.append(
                                                f"Dependencias MTF no activas: faltan {', '.join(missing)} con {dir_key}=True"
                                            )
                                        else:
                                            reasons.append(
                                                f"Dependencias MTF no activas para {tf}: se requieren {', '.join(need)} con {dir_key}=True"
                                            )
                                else:
                                    reasons.append(f"Prioridad MTF: operar en {allowed_tf}, no en {tf}")
                                cond_cur["waiting_reasons"] = reasons
                                strat.last_condition = cond_cur
                                # Log: MTF blocked due to priority/dependencies with reasons
                                try:
                                    log.info(
                                        "MTF gate blocked (priority/dependencies): sym=%s tf=%s stype=%s allowed_tf=%s active_set=%s reasons=%s",
                                        sym,
                                        tf,
                                        stype,
                                        allowed_tf,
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
                                cond_cur = getattr(strat, "last_condition", {}) or {}
                                cond_cur["waiting_reasons"] = list(reasons)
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
                                            last_flag = bool(
                                                getattr(
                                                    hstrat,
                                                    "last_cond_long" if stype == "BUY" else "last_cond_short",
                                                    False,
                                                )
                                            )
                                        except Exception:
                                            last_flag = False
                                        cond_htf = getattr(hstrat, "last_condition", {}) or {}
                                        line = (
                                            f"{htf}: last_cond={last_flag} lb={cond_htf.get('lb_color')} "
                                            f"adx={cond_htf.get('adx_trend')} section={cond_htf.get('section')} "
                                            f"closed_at={cond_htf.get('closed_at')}"
                                        )
                                        dep_lines.append(line)
                                    log.info(
                                        "MTF gate blocked (regime): sym=%s tf=%s stype=%s reasons=%s | dependencies=[%s]",
                                        sym,
                                        tf,
                                        stype,
                                        " | ".join(reasons),
                                        ", ".join(dep_lines),
                                    )
                                except Exception:
                                    pass
                            except Exception:
                                pass
                            sig = None
                        else:
                            # Log: MTF gates passed (priority/dependencies and regime)
                            try:
                                log.debug(
                                    "MTF gates passed: sym=%s tf=%s stype=%s allowed_tf=%s", sym, tf, stype, allowed_tf
                                )
                            except Exception:
                                pass

                # Gateo por símbolo: 1 posición por símbolo/lado (Bybit + lock)
                if sig:
                    try:
                        stype = str(sig.get("type", "")).upper()
                        # Bybit: si ya hay posición abierta del mismo lado, bloquear
                        sym_has_pos = self._has_open_position_linear(sym, stype, pos_info)
                        sym_locked = self._is_symbol_entry_locked(sym, stype)
                        if sym_has_pos or sym_locked:
                            cond_cur = getattr(strat, "last_condition", {}) or {}
                            reasons = list(cond_cur.get("waiting_reasons") or [])
                            reasons.append("Posición abierta/lock por símbolo: no se permiten nuevas entradas")
                            cond_cur["waiting_reasons"] = reasons
                            strat.last_condition = cond_cur
                            try:
                                log.info(
                                    "Symbol gate blocked: sym=%s stype=%s has_pos=%s locked=%s",
                                    sym,
                                    stype,
                                    sym_has_pos,
                                    sym_locked,
                                )
                            except Exception:
                                pass
                            sig = None
                    except Exception:
                        pass

                # 1) Ejecutar orden si hay señal
                sent = bool(sig and has_targets and cfg.execute_orders and trader)
                if sig and sent:
                    price = sig.get("price", c)
                    entry = self._enter(sym, tf, sig, price, t, mode, market, pos_info, tracked, target_ids, strat)
                    sig = await self._complete(entry)

                # 2) Cierre sin señal (BOTH+linear) por flags
                if (not sig) and cfg.execute_orders and trader:
                    await self._handle_no_signal_close(sym, tf, c, t, mode, market, strat, pos_info)

                # 3) Notificar señales a usuarios
                if sig and has_targets and not sent:
                    await self._notify_signal_to_users(sym, tf, sig, target_ids, strat)

                # 4) Cierres por usuario: revisar PM y notificar/ejecutar CLOSE
                if getattr(self, "pm_by_user", None):
                    await self._notify_close_to_users(sym, tf, c, t, strat)

                # 5) Difundir condición de mercado
                if self.paper:
                    await self.paper.checkpoint()
                await self._broadcast_condition_if_needed(sym, tf, strat, has_targets)
            except Exception:
                log.exception("Error procesando cierre de %s %s", sym, tf)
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
            self._reentry_block = getattr(self, "_reentry_block", {})
            self._reentry_block[(sym.upper(), str(tf), str(dir_key).upper())] = {
                "since": int(time.time()),
                "touched": False,
                "touched_at": None,
            }
        except Exception:
            pass

    def _is_reentry_blocked(self, sym: str, tf: str, dir_key: str) -> bool:
        """Indica si la guardia de reentrada sigue bloqueando el símbolo."""
        try:
            blk = getattr(self, "_reentry_block", {})
            return (sym.upper(), str(tf), str(dir_key).upper()) in blk
        except Exception:
            return False

    # ===== Symbol-level entry locks to enforce 1 position per symbol/side =====
    def _set_symbol_entry_lock(self, sym: str, dir_key: str):
        """Marca un bloqueo por símbolo/dirección para evitar entradas duplicadas."""
        try:
            d = getattr(self, "_symbol_entry_lock", {})
            d[(sym.upper(), str(dir_key).upper())] = {"since": int(time.time())}
            self._symbol_entry_lock = d
        except Exception:
            pass

    def _release_symbol_entry_lock(self, sym: str, dir_key: str):
        """Elimina el bloqueo de entrada asociado al símbolo y dirección."""
        try:
            d = getattr(self, "_symbol_entry_lock", {})
            d.pop((sym.upper(), str(dir_key).upper()), None)
            self._symbol_entry_lock = d
        except Exception:
            pass

    def _is_symbol_entry_locked(self, sym: str, dir_key: str) -> bool:
        """Verifica si el símbolo permanece bloqueado para nuevas entradas."""
        try:
            d = getattr(self, "_symbol_entry_lock", {})
            return (sym.upper(), str(dir_key).upper()) in d
        except Exception:
            return False

    def _has_open_position_linear(self, sym: str, dir_key: str, pos_info: dict | None) -> bool:
        """Retorna True si hay posición abierta en Bybit Linear del mismo lado (BUY/SELL)."""
        if self.cfg.market != "linear" or not pos_info:
            return False
        sides = pos_info.get("sides") or {str(pos_info.get("side", "")).upper()}
        return float(pos_info.get("size") or 0) > 0 and dir_key.upper() in sides

    def _update_reentry_guard_touch(self, sym: str, tf: str, strat, high: float, low: float, closed_at: int):
        """Marca 'touched' en la guarda de reentrada cuando la vela toca la EMA55.

        - Para BUY bloqueado: toca si low <= EMA55.
        - Para SELL bloqueado: toca si high >= EMA55.
        """
        try:
            blk = getattr(self, "_reentry_block", {})
            if not blk:
                return
            cond = getattr(strat, "last_condition", {}) or {}
            ema55 = float(cond.get("ema_slow") or 0.0)
            if ema55 <= 0:
                return
            key_buy = (sym.upper(), str(tf), "BUY")
            key_sell = (sym.upper(), str(tf), "SELL")
            # BUY side
            node = blk.get(key_buy)
            if isinstance(node, dict) and not bool(node.get("touched")):
                if float(low) <= ema55:
                    node["touched"] = True
                    node["touched_at"] = int(closed_at)
                    blk[key_buy] = node
            # SELL side
            node = blk.get(key_sell)
            if isinstance(node, dict) and not bool(node.get("touched")):
                if float(high) >= ema55:
                    node["touched"] = True
                    node["touched_at"] = int(closed_at)
                    blk[key_sell] = node
            self._reentry_block = blk
        except Exception:
            pass

    def _maybe_clear_reentry_guard(self, sym: str, tf: str, strat, price: float, cond_long: bool, cond_short: bool):
        """Retira bloqueos de reentrada cuando hubo toque a EMA55 y hay continuación."""
        try:
            blk = getattr(self, "_reentry_block", {})
            if not blk:
                return
            # Se requiere EMA55 válida para consistencia (aunque el toque ya se computa aparte)
            cond = getattr(strat, "last_condition", {}) or {}
            ema55 = float(cond.get("ema_slow") or 0.0)
            if ema55 <= 0:
                return
            key_buy = (sym.upper(), str(tf), "BUY")
            key_sell = (sym.upper(), str(tf), "SELL")
            # Liberar sólo si hubo toque previo y hay continuación en esa dirección
            node_buy = blk.get(key_buy)
            if isinstance(node_buy, dict) and bool(node_buy.get("touched")) and cond_long:
                blk.pop(key_buy, None)
            node_sell = blk.get(key_sell)
            if isinstance(node_sell, dict) and bool(node_sell.get("touched")) and cond_short:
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
        """Cambia el perfil y descarta la raíz seleccionada para el perfil anterior."""
        symbol = sym.strip().upper()
        selected = next((p for p in self.dep_profiles if p.casefold() == name.strip().casefold()), None)
        if symbol not in self._active_symbols or not selected:
            return False
        if selected != self.get_symbol_dependency_profile(symbol):
            self.entry_root_by_symbol.pop(symbol, None)
        self.profile_by_symbol[symbol] = selected
        self._apply_strict_entry_flag_for_symbol(symbol)
        return True

    def get_symbol_dependency_profile(self, sym: str) -> str | None:
        """Devuelve el perfil efectivo si está habilitado en el entorno."""
        name = self.profile_by_symbol.get(sym.upper(), self.default_dep_profile_name)
        return name if name in self.dep_profiles else None

    def get_dependencies_for_symbol(self, sym: str) -> dict[str, list[str]]:
        name = self.get_symbol_dependency_profile(sym)
        return {root: deps.copy() for root, deps in self.dep_profiles[name].items()} if name else {}

    # ========= Helpers para TF de entrada estricto =========
    def _priority_order(self) -> list[str]:
        return ["1m", "5m", "15m", "1h", "4h", "12h", "1d", "1w"]

    def _pick_smallest_entry_root_for_symbol(self, sym: str) -> str | None:
        """Elige el TF de ENTRADA más pequeño permitido para el símbolo.
        - Si el usuario fijó explícitamente una raíz, usarla.
        - Si no, tomar la más pequeña de las raíces del perfil (claves del deps_map).
        """
        try:
            s = (sym or "").upper()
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
            s = (sym or "").upper()
            strict_tf = self._pick_smallest_entry_root_for_symbol(s)
            for (sym2, tf), strat in self.strategies.items():
                if sym2 != s:
                    continue
                want_strict = strict_tf is not None and tf == strict_tf
                try:
                    strat.set_strict_entry_lb(want_strict)
                except Exception:
                    try:
                        strat.strict_entry_lb = bool(want_strict)
                    except Exception:
                        pass
            try:
                log.info("Modo estricto LazyBear: %s → %s", s, strict_tf or "-")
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
            if s not in self._active_symbols or t not in self.get_dependencies_for_symbol(s):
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
                getattr(strat, "last_cond_long" if str(sig_dir).upper() == "BUY" else "last_cond_short", False)
            )
            if not dep_flag:
                return False
            cond = getattr(strat, "last_condition", None)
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
                    getattr(strat, "last_cond_long" if str(sig_dir).upper() == "BUY" else "last_cond_short", False)
                )
            except Exception:
                dep_flag = False
            if not dep_flag:
                reasons.append(f"{htf}: condición {'long' if str(sig_dir).upper() == 'BUY' else 'short'} no activa")
            cond = getattr(strat, "last_condition", None)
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
                if str(dir_key).upper() == "BUY":
                    if bool(getattr(strat, "last_cond_long", False)):
                        active.add(tf2)
                elif str(dir_key).upper() == "SELL":
                    if bool(getattr(strat, "last_cond_short", False)):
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
            priority = ["1m", "5m", "15m", "1h", "4h", "12h", "1d", "1w"]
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
                if tf not in allowed_entries:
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
        """Conecta antes de cargar el histórico para no perder el cierre en curso."""
        sym = sym.upper()
        if self._closed:
            return
        if sym not in self._active_symbols or tf not in INTERVAL_MAP:
            raise ValueError(f"Suscripción no admitida: {sym} {tf}")
        if is_production_env(self.cfg.app_env) and not is_tf_ge_1h(tf):
            log.warning("Solicitud de TF bloqueada en producción: %s", tf)
            return
        key = (sym, tf)
        await self.retain_symbol(sym)
        self.stream_refs[key] = self.stream_refs.get(key, 0) + 1
        if self.stream_refs[key] > 1:
            return
        queue = asyncio.Queue(maxsize=self.cfg.queue_maxsize)
        self.kline_queues[key] = queue
        saved = self.paper.take_strategy(sym, tf) if self.paper else None
        self.strategies[key] = saved or StrategyRT(
            sym,
            tf,
            refractory_seconds=self.cfg.refractory_seconds,
            chandelier_period=self.cfg.chandelier_period,
            collect_chart=self.cfg.web_enabled,
        )
        self._apply_strict_entry_flag_for_symbol(sym)
        worker = KlineWorker(
            self.cfg.market,
            sym,
            INTERVAL_MAP[tf],
            queue,
            self.cfg.ws_ping_interval,
            self.cfg.ws_ping_timeout,
            mux=self._mux_for(self.cfg.market),
        )
        self.kline_workers[key] = worker
        self.kline_worker_tasks[key] = asyncio.create_task(worker.run(), name=f"kline:{sym}:{tf}")
        self.kline_consumer_tasks[key] = asyncio.create_task(
            self._run_consumer(sym, tf, queue), name=f"strategy:{sym}:{tf}"
        )

    @contextlib.asynccontextmanager
    async def _history_slot(self):
        """Limita tanto la concurrencia como la frecuencia de arranque y recuperación."""
        async with self._warmup_slots:
            async with self._history_lock:
                loop = asyncio.get_running_loop()
                delay = self._next_history_request - loop.time()
                if delay > 0:
                    await asyncio.sleep(delay)
                self._next_history_request = loop.time() + 0.1
            yield

    async def _run_consumer(self, sym: str, tf: str, queue: asyncio.Queue) -> None:
        if self.paper:
            await self.paper.before_market()
        if self.cfg.warmup_enabled:
            async with self._history_slot():
                await self._warmup_one(self.cfg.market, sym, INTERVAL_MAP[tf], tf)
            if self.paper:
                await self.paper.checkpoint()
        await self._consume_kline(sym, tf, queue)

    def get_indicators_snapshot(self) -> dict[str, dict[str, Any]]:
        """Conserva los indicadores ya disponibles aunque otros sigan en calentamiento."""

        def rounded(value: float | None, decimals: int = 2) -> float | None:
            return round(float(value), decimals) if value is not None else None

        out: dict[str, dict[str, Any]] = {}
        for (sym, tf), strat in self.strategies.items():
            out.setdefault(sym, {})[tf] = {
                "price": rounded(self.last_prices.get(sym, strat.prev_close)),
                "ema_fast": rounded(strat.ema_fast.value),
                "ema_slow": rounded(strat.ema_slow.value),
                "atr": rounded(strat.atr.value),
                "adx": rounded(strat.adx.adx),
                "lazybear": rounded(strat._lb_prev, 4),
            }
        return out

    def get_kline_status_for_symbol(self, sym: str) -> dict[str, Any]:
        """Devuelve mapa {tf: status_dict} para KLINE de un símbolo dado."""
        out: dict[str, Any] = {}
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

    def get_last_condition(self, sym: str, tf: str) -> dict[str, Any] | None:
        """Devuelve la última condición de mercado calculada por la estrategia para (sym, tf).
        Requiere que el stream para ese símbolo/TF esté activo.
        """
        try:
            key = (str(sym).upper(), str(tf))
            strat = self.strategies.get(key)
            if strat is None:
                return None
            cond = getattr(strat, "last_condition", None)
            if isinstance(cond, dict):
                # Asegurar interval presente
                if cond.get("interval") is None:
                    cond = dict(cond)
                    cond["interval"] = str(tf)
                return cond
        except Exception:
            pass
        return None

    def get_all_last_conditions(self) -> dict[str, dict[str, Any | None]]:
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
        out: dict[str, dict[str, Any | None]] = {}
        try:
            for (sym, tf), strat in self.strategies.items():
                cond = getattr(strat, "last_condition", None)
                if isinstance(cond, dict):
                    if cond.get("interval") is None:
                        cond = dict(cond)
                        cond["interval"] = str(tf)
                bucket = out.setdefault(sym, {})
                bucket[tf] = cond if isinstance(cond, dict) else None
        except Exception:
            pass
        return out

    def get_ws_statuses(self) -> dict[str, Any]:
        """Resumen del estado de los WebSockets (kline/ticker/trade/liquidations/private)."""
        out: dict[str, Any] = {"kline": {}, "ticker": {}, "trade": {}, "liquidations": {}, "private": {}}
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
            liq = getattr(self, "liquidations", None)
            if liq is not None and hasattr(liq, "get_statuses"):
                try:
                    liq_stats = liq.get_statuses()
                    if isinstance(liq_stats, dict):
                        out["liquidations"] = liq_stats
                except Exception:
                    pass
            # private executions (fills)
            pew = getattr(self, "_private_exec_worker", None)
            if pew is not None and hasattr(pew, "get_status"):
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

        def _fmt_status(d: dict[str, Any]) -> str:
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
        lines: list[str] = []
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
                    tname = str(priv.get("topic") or "execution")
                except Exception:
                    tname = "execution"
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
        """Libera únicamente las referencias de una suscripción existente."""
        sym = sym.upper()
        key = (sym, tf)
        if key not in self.stream_refs:
            return
        self.stream_refs[key] -= 1
        if not self.stream_refs[key]:
            del self.stream_refs[key]
            self.kline_queues.pop(key, None)
            self.strategies.pop(key, None)
            worker = self.kline_workers.pop(key)
            producer = self.kline_worker_tasks.pop(key)
            consumer = self.kline_consumer_tasks.pop(key)
            await worker.stop()
            consumer.cancel()
            await asyncio.gather(producer, consumer, return_exceptions=True)
        await self.release_symbol(sym)

    async def retain_symbol(self, sym: str):
        """Asegura ticker/trade WS para un símbolo usando conteo de referencias compartido."""
        sym = (sym or "").upper()
        if not sym or self._closed:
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
                mark_callback=self._on_mark_price if self.futures.active else None,
                ping_every=self.cfg.ws_ping_interval,
                ping_timeout=self.cfg.ws_ping_timeout,
                mux=self._mux_for(self.cfg.market),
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
                mux=self._mux_for(self.cfg.market),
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
        workers = [self.ticker_workers.pop(sym, None), self.trade_workers.pop(sym, None)]
        tasks = [self.ticker_tasks.pop(sym, None), self.trade_tasks.pop(sym, None)]
        for worker in workers:
            if worker is not None:
                await worker.stop()
        await asyncio.gather(*(task for task in tasks if task is not None), return_exceptions=True)
        if sym not in self.symbol_refs:
            self.last_prices.pop(sym, None)
            self.watch.ticks.pop(sym, None)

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
        if (self.cfg.execute_orders or self.paper) and cur_market == "spot" and m != "BUY":
            return self.cfg.trade_direction
        if m == "BOTH" and cur_market != "linear":
            # Mantener el modo actual; BOTH no aplicable en SPOT
            return str(self.cfg.trade_direction).upper()
        self.cfg.trade_direction = m
        try:
            log.info("Modo de operación actualizado (TRADE_DIRECTION): %s", m)
        except Exception:
            pass
        return m

    async def tg_set_exit_mode(self, mode: str) -> str:
        """Cambia la salida de las próximas posiciones. Las abiertas terminan con la que tenían."""
        if mode in exits.MODES:
            self.cfg.exit_mode = mode
            log.info("Salida de las nuevas posiciones: %s", mode)
        return self.cfg.exit_mode

    async def tg_set_trailing_type(self, t_type: str) -> str:
        """Actualiza el tipo de trailing configurado desde Telegram."""
        try:
            t = str(t_type or "").strip().lower()
        except Exception:
            t = "percent"
        if t not in {"percent", "chandelier"}:
            t = str(getattr(self.cfg, "trailing_type", "percent")).lower()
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
            v = float(getattr(self.cfg, "trail_pct", 0.015))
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
            v = float(getattr(self.cfg, "chandelier_k", 3.0))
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
            v = int(getattr(self.cfg, "chandelier_period", 14))
        v = max(5, min(50, v))
        for strategy in self.strategies.values():
            strategy.set_chandelier_period(v)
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
            v = float(getattr(self.cfg, "tp1_pct", 0.02))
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
            v = float(getattr(self.cfg, "tp2_pct", 0.05))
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
            v = float(getattr(self.cfg, "tp1_frac", 0.5))
        v = min(1 - self.cfg.tp2_frac, max(0.05, min(0.95, v)))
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
            v = float(getattr(self.cfg, "tp2_frac", 0.25))
        v = min(1 - self.cfg.tp1_frac, max(0.05, min(0.95, v)))
        self.cfg.tp2_frac = v
        try:
            log.info("TP2 fracción actualizada: %.3f", v)
        except Exception:
            pass
        return v

    async def _market_symbols(self, market: str) -> list[str]:
        symbols = await fetch_market_symbols(market, testnet=self.cfg.bybit_testnet, session=self._session)
        requested = list(self.cfg.symbols_by_tf)
        if not symbols:
            # Una caída temporal de REST no debe inutilizar los WebSockets.
            log.warning("Catálogo de %s no disponible. Se intentarán los símbolos configurados.", market)
            return requested
        active = [sym for sym in requested if sym in symbols]
        if not active:
            raise ValueError(f"Ningún símbolo de SYMBOLS está disponible en {market} para esta red")
        skipped = [sym for sym in requested if sym not in symbols]
        if skipped:
            log.warning("Símbolos omitidos en %s para esta red: %s", market, ", ".join(skipped))
        return active

    def _set_market_symbols(self, symbols: list[str]) -> None:
        self._active_symbols = symbols
        if isinstance(self.notifier, TelegramNotifier):
            self.notifier.allowed_symbols = symbols.copy()
            if self.alerts:
                self.alerts.allowed = frozenset(symbols)

    async def start(self):
        """Arranca notificaciones y, según modo, lanza workers bajo demanda o todos."""
        if self.paper:
            await self.paper.load()
        try:
            log.info("Modo de operación (TRADE_DIRECTION): %s", str(self.cfg.trade_direction).upper())
        except Exception:
            pass
        self._session = public_session()
        self._set_market_symbols(await self._market_symbols(self.cfg.market))
        if self.dashboard:
            await self.dashboard.start()
        if self.cfg.execute_orders:
            await self.tg_set_execute_orders(True)
        log.info(
            "Red %s | mercado %s | órdenes %s",
            "testnet" if self.cfg.bybit_testnet else "principal",
            self.cfg.market,
            "activas" if self.cfg.execute_orders else "desactivadas",
        )
        if self.cfg.native_stop_pct and (blocker := self.cfg.native_stop_blocker()):
            log.warning("Stop de protección en Bybit sin efecto: %s", blocker)
        # Configurar Telegram para on-demand si aplica
        if getattr(self, "_use_on_demand", False) and isinstance(self.notifier, TelegramNotifier):
            # Configurar listas visibles en el bot
            # Unificar TFs disponibles en config y filtrar por entorno
            tf_set = set()
            for tfs in self.cfg.symbols_by_tf.values():
                tf_set.update(tfs)
            # Incluir TFs presentes en perfiles de dependencias (claves y valores)
            try:
                for _prof in self.dep_profiles.values():
                    for _tfk, _deps in (_prof or {}).items():
                        tf_set.add(str(_tfk))
                        for _d in _deps or []:
                            tf_set.add(str(_d))
            except Exception:
                pass
            # Asegurar que 5m esté disponible en la UI (si no está en config por defecto)
            tf_set.add("5m")
            prod = is_production_env(getattr(self.cfg, "app_env", None))
            if prod:
                tf_set = {tf for tf in tf_set if is_tf_ge_1h(tf)}
            # Mostrar pares (label, value) iguales
            self.notifier.tf_choices = [(tf, tf) for tf in sorted(tf_set, key=lambda x: (x.endswith("M"), x))]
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
                self.notifier.settle_orders = self.settle_orders
                self.notifier.post_notice = self.outbox.post
                self.notifier.set_exit_mode = self.tg_set_exit_mode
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
            alerts = self.alerts
            if alerts:

                async def _alerts_add_pct(chat_id: int, sym: str, pct: float):
                    """Crea una alerta porcentual desde la interfaz de Telegram."""
                    return await alerts.add_percent(chat_id, sym, pct, direction="both", repeat=True)

                async def _alerts_add_abs(chat_id: int, sym: str, price: float):
                    """Registra una alerta a precio fijo solicitada por el usuario."""
                    return await alerts.add_absolute(chat_id, sym, price, direction="both")

                async def _alerts_list(chat_id: int):
                    """Lista todas las alertas del chat para mostrarlas en Telegram."""
                    return alerts.list_rules(chat_id)

                async def _alerts_delete(chat_id: int, rule_id: str):
                    """Elimina una alerta identificada por su ID desde Telegram."""
                    return await alerts.remove(chat_id, rule_id)

                self.notifier._alerts_add_pct = _alerts_add_pct
                self.notifier._alerts_add_abs = _alerts_add_abs
                self.notifier._alerts_list = _alerts_list
                self.notifier._alerts_delete = _alerts_delete
            # Inyección de callbacks para liquidaciones por símbolo
            try:
                allowed_syms = list(self.cfg.symbols_by_tf)
                self.liquidations = LiquidationManager(
                    allowed_symbols=allowed_syms,
                    send_to_chat=self.notifier.send_to_chat,
                    fmt_liq=TelegramNotifier.fmt_liquidation,
                    mux=self._mux_for("linear"),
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

                self.notifier._liq_list = _liq_list
                self.notifier._liq_subscribe = _liq_subscribe
                self.notifier._liq_unsubscribe = _liq_unsubscribe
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
                    lp = await fetch_last_price(
                        self.cfg.market, sym_u, testnet=self.cfg.bybit_testnet, session=self._session
                    )
                    if lp is not None:
                        return float(lp)
                except Exception:
                    return None
                return None

            self.notifier._get_last_price = _get_last_price
            # Inyectar comando oculto de auditoría para estado de WS
            try:
                self.notifier.get_ws_statuses_text = self.get_ws_statuses_text
            except Exception:
                pass
        if self.paper:
            await self.paper.resume()
        await self.notifier.start()
        if isinstance(self.notifier, TelegramNotifier):
            # Propagar fallos de polling en vez de dejar un proceso vivo sin bot.
            if self.paper:
                await self.paper.supervise()
            else:
                await self._supervise(self.notifier.wait_polling())
        else:
            for sym in self._active_symbols:
                for tf in self.cfg.symbols_by_tf[sym]:
                    await self.start_stream(sym, tf)
            if not self.stream_refs:
                raise ValueError("No hay temporalidades habilitadas para este entorno")
            await self._supervise(self._forever.wait(), *([self.futures.watch()] if self.futures.active else []))

    async def _supervise(self, main: Awaitable[object], *others: Awaitable[object]) -> None:
        """Mantiene la vigilancia mientras dure `main`. El fallo de una tarea esencial detiene el proceso."""
        first = asyncio.ensure_future(main)
        tasks = [first, *(asyncio.ensure_future(work) for work in (self._watch_market(), *others))]
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
            if first not in done and not self._closed:
                raise RuntimeError("Una tarea esencial del bot terminó")
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _watch_market(self) -> None:
        """Fuera del servicio de simulación, vigila los canales y resuelve las órdenes sin confirmar."""
        checked = time.monotonic()
        while not self._closed:
            await asyncio.sleep(1)
            if self.cfg.execute_orders:
                await self.recovery.run()
                await self.native_stop.run()
            if time.monotonic() - checked < 15 or self._closed:
                continue
            checked = time.monotonic()
            if message := await self.watch.check():
                log.warning(message)
                await self._tell("canales", functools.partial(self.notifier.send_text, message))

    async def shutdown(self, broadcast_text: str | None = None):
        """Cierra productores, consumidores, clientes y sesiones incluso tras Ctrl+C."""
        if self._closed:
            return
        self._closed = True
        self._forever.set()
        try:
            if self.paper:
                broadcast_text = None
                await self.paper.tg.stop_polling()
                await self.paper.freeze()
            await self._stop_workers(broadcast_text)
        finally:
            try:
                if self.dashboard:
                    await self.dashboard.close()
            finally:
                if self.paper:
                    await self.paper.close()

    async def _stop_workers(self, broadcast_text: str | None) -> None:
        consumers = list(self.kline_consumer_tasks.values())
        for task in consumers:
            task.cancel()
        workers = [*self.kline_workers.values(), *self.ticker_workers.values(), *self.trade_workers.values()]
        for worker in workers:
            await worker.stop()
        producers = [*self.kline_worker_tasks.values(), *self.ticker_tasks.values(), *self.trade_tasks.values()]
        await asyncio.gather(*consumers, *producers, return_exceptions=True)
        # Una orden enviada debe quedar registrada antes de cerrar el cliente privado.
        await self.settle_orders()
        await self.outbox.drain(5)
        if getattr(self, "liquidations", None):
            await self.liquidations.shutdown()
        for mux in self._muxes.values():
            await mux.stop()
        self._muxes.clear()
        for mapping in (
            self.kline_workers,
            self.kline_worker_tasks,
            self.kline_consumer_tasks,
            self.kline_queues,
            self.ticker_workers,
            self.ticker_tasks,
            self.trade_workers,
            self.trade_tasks,
            self.stream_refs,
            self.symbol_refs,
            self.strategies,
            self.last_prices,
        ):
            mapping.clear()
        try:
            if isinstance(self.notifier, TelegramNotifier):
                await self.notifier.stop(broadcast_text=broadcast_text)
        finally:
            await self._stop_private()
            if self._session is not None:
                await self._session.close()
                self._session = None

    async def _warmup_one(self, category: str, sym: str, interval_code: str, tf: str):
        """Inicializa el estado de la estrategia sin emitir órdenes históricas."""
        try:
            candles = await fetch_ohlcv(
                category,
                sym,
                interval_code,
                limit=self.cfg.warmup_limit,
                testnet=self.cfg.bybit_testnet,
                session=self._session,
            )
            if not candles:
                log.warning("Sin histórico para %s %s", sym, tf)
                return
            if await self._apply_closed_history(sym, tf, candles):
                log.info("Histórico cargado: %s %s (%d velas)", sym, tf, len(candles))
        except Exception:
            log.exception("No se pudo cargar el histórico para %s %s", sym, tf)

    async def tg_set_tsl_init_pct(self, pct: float) -> float:
        """Ajusta el porcentaje inicial del TSL respecto a EMA55 al abrir.
        Rango sugerido: 0.0 - 0.20 (0% a 20%)."""
        try:
            v = float(pct)
        except Exception:
            v = float(getattr(self.cfg, "ema55_trail_init_pct", 0.015))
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
            v = float(getattr(self.cfg, "ema55_trail_pre_tp1_pct", 0.005))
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
            v = float(getattr(self.cfg, "entry_clamp_pre_tp1_pct", 0.0005))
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
            v = float(getattr(self.cfg, "be_offset_pct", 0.002))
        v = max(0.0, min(0.02, v))
        self.cfg.be_offset_pct = v
        try:
            log.info("BE offset %% actualizado: %.4f", v)
        except Exception:
            pass
        return v


if __name__ == "__main__":
    from bot.main import main

    main()
