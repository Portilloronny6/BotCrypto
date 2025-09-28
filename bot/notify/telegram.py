"""Notificador Telegram basado en aiogram.

Expone una clase TelegramNotifier que maneja comandos, suscripciones de usuarios,
yt publica señales, condiciones de mercado y recursos gráficos (tarjetas y
charts). Esta edición sólo añade documentación y comentarios sin alterar la
lógica existente.
"""

import asyncio
import logging
import contextlib
import time
from datetime import datetime, timedelta, timezone
import os
import re
import html

from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.filters import CommandStart, Command
from aiogram.types import Message, ReplyKeyboardMarkup, KeyboardButton, InlineKeyboardMarkup, InlineKeyboardButton, \
    CallbackQuery, FSInputFile, InputMediaPhoto, BufferedInputFile
from aiogram.exceptions import TelegramRetryAfter, TelegramForbiddenError, TelegramBadRequest, TelegramNetworkError
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set, Tuple
import aiohttp

from bot.constants import DEFAULT_SYMBOLS, DEFAULT_SYMBOLS_SET
from bot.utils.generate_trade_cards import generate_trade_card_with_icons
from bot.utils.generate_candle_chart import generate_candle_chart
from bot.rest.bybit_rest import fetch_ohlcv
from bot.config import INTERVAL_MAP, symbol_to_display
from bot.utils.helpers import _fmt_num, adx_trend_arrow, fmt_duration, round_to_tick, ts_to_str


@dataclass
class TelegramNotifier:
    """Implementación de notificador que publica mensajes en Telegram.

    Attributes:
        token: Token del bot de Telegram (BotFather).
        chat_ids: Conjunto de chats suscritos dinámicamente.
        bot: Instancia de aiogram.Bot inicializada en start().
        dp: Dispatcher de aiogram para manejar comandos.
        get_open_positions: Callable opcional para obtener posiciones abiertas.
        get_stats: Callable opcional para obtener estadísticas TP/SL por símbolo.
    """

    token: str
    get_open_positions: Optional[Callable[[int], List[Any]]] = None
    get_stats: Optional[Callable[[int], Dict[str, Dict[str, Any]]]] = None
    get_indicators: Optional[Callable[[], Dict[str, Dict[str, Any]]]] = None
    # Callback opcional para obtener un texto de estado de WS (inyectado desde App)
    get_ws_statuses_text: Optional[Callable[[], str]] = None
    # Callback para conocer estado de KLINE por símbolo (TFs activas)
    get_kline_status_for_symbol: Optional[Callable[[str], Dict[str, Any]]] = None
    # Callbacks para configuración avanzada (inyectados desde App)
    get_wallet_overview: Optional[Callable[[], Awaitable[Dict[str, Any]]]] = None
    get_unified_balances: Optional[Callable[[], Awaitable[List[Dict[str, Any]]]]] = None
    spot_sell_base: Optional[Callable[[str, float], Awaitable[Dict[str, Any]]]] = None
    set_market_and_leverage: Optional[Callable[[str, Optional[int]], Awaitable[Tuple[str, int]]]] = None
    set_order_pct: Optional[Callable[[float], Awaitable[float]]] = None
    get_current_settings: Optional[Callable[[], Awaitable[Dict[str, Any]]]] = None
    set_execute_orders: Optional[Callable[[bool], Awaitable[bool]]] = None
    set_margin_mode: Optional[Callable[[str], Awaitable[str]]] = None
    # Trailing control
    set_trailing_type: Optional[Callable[[str], Awaitable[str]]] = None
    set_trail_pct: Optional[Callable[[float], Awaitable[float]]] = None
    set_chandelier_k: Optional[Callable[[float], Awaitable[float]]] = None
    set_chandelier_period: Optional[Callable[[int], Awaitable[int]]] = None
    set_tp1_pct: Optional[Callable[[float], Awaitable[float]]] = None
    set_tp2_pct: Optional[Callable[[float], Awaitable[float]]] = None
    set_tp1_frac: Optional[Callable[[float], Awaitable[float]]] = None
    set_tp2_frac: Optional[Callable[[float], Awaitable[float]]] = None
    # New: EMA55/BE/clamp tunables
    set_tsl_init_pct: Optional[Callable[[float], Awaitable[float]]] = None
    set_tsl_pre_tp1_pct: Optional[Callable[[float], Awaitable[float]]] = None
    set_entry_clamp_pct: Optional[Callable[[float], Awaitable[float]]] = None
    set_be_offset_pct: Optional[Callable[[float], Awaitable[float]]] = None
    # Nuevo: callback para cerrar una posición de un usuario (chat)
    close_user_position: Optional[Callable[[int, str, str, float, int], Awaitable[Dict[str, Any]]]] = None
    chat_ids: Set[int] = field(default_factory=set)
    bot: Optional[Bot] = None
    dp: Optional[Dispatcher] = None
    # Tareas internas
    _polling_task: Optional[asyncio.Task] = None
    _subs_log_task: Optional[asyncio.Task] = None
    # Suscripciones por usuario: (symbol, tf)
    subscriptions: Dict[int, Set[Tuple[str, str]]] = field(default_factory=dict)
    # Callbacks para activar/desactivar streams bajo demanda
    on_subscribe: Optional[Callable[[str, str], Awaitable[None]]] = None
    on_unsubscribe: Optional[Callable[[str, str], Awaitable[None]]] = None
    # Callbacks para controlar el modo de operación (inyectados desde App)
    on_set_trade_direction: Optional[Callable[[str], Awaitable[str]]] = None
    get_trade_direction: Optional[Callable[[], str]] = None
    # Modo por usuario (BUY/SELL/BOTH)
    user_modes: Dict[int, str] = field(default_factory=dict)
    # Preferencia por usuario para recibir condiciones de mercado (default=True)
    user_market_updates_enabled: Dict[int, bool] = field(default_factory=dict)
    # Símbolos y TF disponibles en el flujo de configuración (se sobreescriben desde App)
    allowed_symbols: List[str] = field(default_factory=lambda: list(DEFAULT_SYMBOLS))
    tf_choices: List[Tuple[str, str]] = field(
        default_factory=lambda: [("1m", "1m"), ("5m", "5m"), ("15m", "15m"), ("1h", "1h"), ("4h", "4h"), ("1d", "1d"),
                                 ("1w", "1w"),
                                 ("1M", "1M")])
    # Selección temporal (por chat) durante el flujo de inline buttons
    _pending_symbol: Dict[int, str] = field(default_factory=dict)
    # Registro periódico de altas/bajas del bot
    log_interval_seconds: int = 600
    _recent_subscribed: List[Tuple[int, str]] = field(default_factory=list)
    _recent_unsubscribed: List[Tuple[int, str]] = field(default_factory=list)

    # Cola y envío serializado con rate limiting y reintentos
    _out_q: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(maxsize=1000))
    _sender_task: Optional[asyncio.Task] = None
    _per_chat_last_send: Dict[int, float] = field(default_factory=dict)
    _global_min_spacing: float = 0.04  # ~25 msgs/seg global
    _per_chat_spacing: float = 1.1  # ~1 msg/seg por chat

    # Hilos por chat: último message_id por clave de hilo (p.ej., TRADE:SYM:TF)
    _last_msg_by_chat_thread: Dict[int, Dict[str, int]] = field(default_factory=dict)

    # Coalescing buffers por chat
    _buf: Dict[int, List[str]] = field(default_factory=dict)
    _buf_task: Dict[int, asyncio.Task] = field(default_factory=dict)
    _buf_window: float = 1  # ventana de acumulación en segundos

    # Historial de operaciones cerradas por chat
    trade_history: Dict[int, List[Dict[str, Any]]] = field(default_factory=dict)

    # Fear & Greed daily scheduler
    _fng_task: Optional[asyncio.Task] = None
    _FNG_STOCK_THREAD: str = "FNG:STOCK"
    _FNG_CRYPTO_THREAD: str = "FNG:CRYPTO"
    _FNG_ANALYSIS_THREAD: str = "FNG:ANALYSIS"

    # -----------------------------------------------------------------
    # Helpers de uso general
    # -----------------------------------------------------------------
    def _label_from_message(self, msg: Message) -> str:
        """Componer etiqueta legible para logs a partir de un mensaje."""
        try:
            user = getattr(msg, 'from_user', None)
            if user:
                username = getattr(user, 'username', None)
                if username:
                    return f"@{username}"
                first = getattr(user, 'first_name', '') or ''
                last = getattr(user, 'last_name', '') or ''
                name = f"{first} {last}".strip()
                if name:
                    return name
            chat = getattr(msg, 'chat', None)
            if chat:
                title = getattr(chat, 'title', None)
                if title:
                    return str(title)
        except Exception:
            pass
        with contextlib.suppress(Exception):
            return str(msg.chat.id)
        return "unknown"

    async def _subscriptions_logger_loop(self):
        """Emite periódicamente resumen de altas/bajas."""
        while True:
            try:
                await asyncio.sleep(self.log_interval_seconds)
                subs = list(self._recent_subscribed)
                unsubs = list(self._recent_unsubscribed)
                if not subs and not unsubs:
                    continue
                self._recent_subscribed.clear()
                self._recent_unsubscribed.clear()
                mins = int(
                    self.log_interval_seconds // 60) if self.log_interval_seconds >= 60 else self.log_interval_seconds
                header = f"[Telegram] Altas/bajas en últimos {mins} {'min' if mins != 1 else 'min'}:"
                lines = [header]
                if subs:
                    lines.append("Altas:")
                    for cid, label in subs:
                        lines.append(f"  + {label} (id={cid})")
                else:
                    lines.append("Altas: Ninguna")
                if unsubs:
                    lines.append("Bajas:")
                    for cid, label in unsubs:
                        lines.append(f"  - {label} (id={cid})")
                else:
                    lines.append("Bajas: Ninguna")
                lines.append(f"Activos ahora: {len(self.chat_ids)}")
                logging.info("\n".join(lines))
            except Exception:
                logging.exception("Error registrando resumen de suscripciones")

    async def _fetch_current_settings(self) -> Dict[str, Any]:
        """Obtiene snapshot de ajustes actuales con valores por defecto."""
        base: Dict[str, Any] = {
            "order_pct": 0.01,
            "market": "spot",
            "futures_leverage": 10,
            "execute_orders": False,
            "futures_margin_mode": "isolated",
            "trailing_type": "percent",
            "trail_pct": 0.015,
            "chandelier_k": 3.0,
            "chandelier_period": 14,
            "tp1_pct": 0.02,
            "tp2_pct": 0.05,
            "tp1_frac": 0.5,
            "tp2_frac": 0.25,
        }
        if self.get_current_settings:
            with contextlib.suppress(Exception):
                data = await self.get_current_settings()
                if isinstance(data, dict):
                    base.update(data)
        return base

    async def _fetch_wallet_overview(self) -> Dict[str, float]:
        """Snapshot de billetera con fallback seguro."""
        base: Dict[str, float] = {"total": 0.0, "available": 0.0}
        if self.get_wallet_overview:
            with contextlib.suppress(Exception):
                data = await self.get_wallet_overview()
                if isinstance(data, dict):
                    base.update({
                        "total": float(data.get("total", base["total"])),
                        "available": float(data.get("available", base["available"])),
                    })
        return base

    def _build_symbols_kb(self, chat_id: Optional[int] = None) -> InlineKeyboardMarkup:
        """Helper para construir símbolos teclado."""
        rows: List[List[InlineKeyboardButton]] = []
        row: List[InlineKeyboardButton] = []

        def _sym_has_active_tf(sym: str) -> bool:
            """Helper para símbolo tiene activo timeframe."""
            getter = getattr(self, "get_kline_status_for_symbol", None)
            try:
                if callable(getter):
                    st = getter(sym) or {}
                    if isinstance(st, dict) and len(st) > 0:
                        return True
            except Exception:
                pass
            if chat_id is not None:
                try:
                    subs = self.subscriptions.get(int(chat_id), set())
                    su = str(sym).upper()
                    for s, _tf in subs:
                        if str(s).upper() == su:
                            return True
                except Exception:
                    pass
            return False

        for i, sym in enumerate(self.allowed_symbols, start=1):
            label = str(sym)
            with contextlib.suppress(Exception):
                if _sym_has_active_tf(sym):
                    label = f"{label} ✅"
            row.append(InlineKeyboardButton(text=label, callback_data=f"sym:{sym}"))
            if i % 2 == 0:
                rows.append(row)
                row = []
        if row:
            rows.append(row)
        rows.append([InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")])
        return InlineKeyboardMarkup(inline_keyboard=rows)

    def _build_tf_kb(self, sym: Optional[str] = None) -> InlineKeyboardMarkup:
        """Helper para construir timeframe teclado."""
        active_tfs: Set[str] = set()
        if sym:
            getter = getattr(self, "get_kline_status_for_symbol", None)
            if callable(getter):
                with contextlib.suppress(Exception):
                    st = getter(sym) or {}
                    active_tfs = set(st.keys())
        rows: List[List[InlineKeyboardButton]] = []
        row: List[InlineKeyboardButton] = []
        for i, (label, tf_internal) in enumerate(self.tf_choices, start=1):
            lab = str(label)
            if tf_internal in active_tfs:
                lab = f"{lab} ✅"
            row.append(InlineKeyboardButton(text=lab, callback_data=f"tf:{tf_internal}"))
            if i % 3 == 0:
                rows.append(row)
                row = []
        if row:
            rows.append(row)
        rows.append([
            InlineKeyboardButton(text="⬅️ Atrás", callback_data="back:symbols"),
            InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main"),
        ])
        return InlineKeyboardMarkup(inline_keyboard=rows)

    def _build_mode_kb(self, current_mode: str, current_market: str) -> InlineKeyboardMarkup:
        """Helper para construir mode teclado."""
        cur = (current_mode or "BUY").upper()
        mkt_in = (current_market or "SPOT").upper()
        mkt = "FUTUROS" if mkt_in in ("LINEAR", "FUTUROS") else "SPOT"
        options = ["BOTH", "BUY", "SELL"]
        row1: List[InlineKeyboardButton] = []
        for opt in options:
            label = f"{opt} ✅" if opt == cur else opt
            row1.append(InlineKeyboardButton(text=label, callback_data=f"MODE:{opt}"))
        mkts = ["SPOT", "FUTUROS"]
        row2: List[InlineKeyboardButton] = []
        for opt in mkts:
            label = f"{opt} ✅" if opt == mkt else opt
            row2.append(
                InlineKeyboardButton(text=label, callback_data=f"MARKET:{'linear' if opt == 'FUTUROS' else 'spot'}")
            )
        return InlineKeyboardMarkup(
            inline_keyboard=[row1, row2, [InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")]])

    def _build_leverage_kb(self, current_lev: int) -> InlineKeyboardMarkup:
        """Helper para construir apalancamiento teclado."""
        options = [5, 10, 20]
        row: List[InlineKeyboardButton] = []
        for x in options:
            label = f"{x}x ✅" if int(current_lev or 10) == x else f"{x}x"
            row.append(InlineKeyboardButton(text=label, callback_data=f"LEV:{x}"))
        return InlineKeyboardMarkup(
            inline_keyboard=[
                row,
                [
                    InlineKeyboardButton(text="⬅️ Atrás", callback_data="back:mode"),
                    InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main"),
                ],
            ]
        )

    def _build_config_pct_kb(self, current_pct: float, exec_enabled: bool, market: str,
                             margin_mode: Optional[str]) -> InlineKeyboardMarkup:
        """Helper para construir config porcentaje teclado."""
        choices = [0.01, 0.03, 0.05, 0.10, 0.20, 0.30, 0.50, 1.00]
        rows: List[List[InlineKeyboardButton]] = []
        row: List[InlineKeyboardButton] = []
        for i, p in enumerate(choices, start=1):
            label = f"{int(p * 100)}%"
            if p > 0.10:
                label += " ⚠️"
            if abs((current_pct or 0) - p) < 1e-6:
                label += " ✅"
            row.append(InlineKeyboardButton(text=label, callback_data=f"PCT:{p}"))
            if i % 3 == 0:
                rows.append(row)
                row = []
        if row:
            rows.append(row)
        exec_label = "🟢 Ejecutar en Bybit: ON" if exec_enabled else "⚪️ Ejecutar en Bybit: OFF"
        rows.append([InlineKeyboardButton(text=exec_label, callback_data="EXEC:TOGGLE")])
        if str(market) == "linear":
            mode = str(margin_mode or "isolated").upper()
            next_label = "AISLADO" if mode != "ISOLATED" else "CROSS"
            margin_text = f"🔀 {mode} (cambiar a {next_label})"
            rows.append([InlineKeyboardButton(text=margin_text, callback_data="MARGIN:TOGGLE")])
        rows.append([InlineKeyboardButton(text="🔧 Trailing/TPs", callback_data="CFG:TRAIL")])
        rows.append([InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")])
        return InlineKeyboardMarkup(inline_keyboard=rows)

    def _fmt_margin_label(self, mode: Optional[str]) -> str:
        """Helper para formatear margin label."""
        try:
            m = str(mode or "").upper()
            if "PORTFOLIO" in m:
                return "PORTFOLIO"
            if "REGULAR" in m:
                return "REGULAR"
            if "ISOLATED" in m:
                return "ISOLATED"
            if "CROSS" in m:
                return "CROSS"
            return m or "UNKNOWN"
        except Exception:
            return "UNKNOWN"

    def _render_subs_view(self, chat_id: int, market: Optional[str] = None) -> Tuple[str, InlineKeyboardMarkup]:
        """Helper para render suscripciones view."""
        subs = self.subscriptions.get(chat_id, set())
        if not subs:
            text = "No tienes planes activas. Usa 🎯 operar para agregarlas."
            kb = InlineKeyboardMarkup(
                inline_keyboard=[[InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")]])
            return text, kb
        items = sorted(list(subs), key=lambda x: (x[0], x[1]))
        if market:
            mkt_h = "FUTUROS" if str(market) == "linear" else "SPOT"
            lines = [f"🧾 <b>Planes</b> — Mercado actual: <b>{mkt_h}</b>"]
        else:
            lines = ["🧾 <b>Planes</b>:"]
        btn_rows: List[List[InlineKeyboardButton]] = []
        row: List[InlineKeyboardButton] = []
        for i, (sym, tf) in enumerate(items, start=1):
            lines.append(f"• <b>{sym}</b> — TF=<b>{tf}</b>")
            row.append(InlineKeyboardButton(text=f"❌ {sym} {tf}", callback_data=f"unsub:{sym}:{tf}"))
            if i % 2 == 0:
                btn_rows.append(row)
                row = []
        if row:
            btn_rows.append(row)
        btn_rows.append([InlineKeyboardButton(text="❎ Cancelar todas", callback_data="unsuball")])
        btn_rows.append([InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")])
        return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=btn_rows)

    @staticmethod
    def _safe_float(value: Any) -> Optional[float]:
        """Convierte a float best-effort, devolviendo None si no es posible."""
        if value is None:
            return None
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    def _compute_accumulated_pnl(self, ev: Dict[str, Any]) -> Tuple[Optional[float], Optional[float]]:
        """Obtiene el PnL acumulado (bruto y neto) considerando parciales."""

        meta = ev.get('meta') or {}
        pnl_base = self._safe_float(ev.get('pnl'))
        partial_bruto = self._safe_float((meta or {}).get('partial_pnl_bruto')) or 0.0
        gross_total: Optional[float]
        if pnl_base is not None:
            gross_total = float(pnl_base + partial_bruto)
        elif partial_bruto:
            gross_total = float(partial_bruto)
        else:
            gross_total = None

        pnl_net = self._safe_float(ev.get('pnl_net'))
        if pnl_net is None and gross_total is not None:
            fees_total = self._safe_float(ev.get('fees'))
            if fees_total is None:
                fees_total = self._safe_float((meta or {}).get('fees_total'))
            if fees_total is None:
                fees_total = 0.0
            partial_fees_total = self._safe_float((meta or {}).get('partial_fees_total')) or 0.0
            funding = self._safe_float(ev.get('funding'))
            if funding is None:
                funding = self._safe_float((meta or {}).get('funding_usdt')) or 0.0
            pnl_net = float(gross_total - (fees_total + partial_fees_total) + funding)

        return gross_total, pnl_net

    def _compute_realized_return_pct(self, ev: Dict[str, Any]) -> Tuple[Optional[float], Optional[float]]:
        """Devuelve (bruto_pct, neto_pct) ponderados por cantidad inicial.

        - bruto_pct: usa PnL bruto acumulado (parciales + cierre)
        - neto_pct: usa PnL neto final (después de fees y funding)
        """
        meta = (ev.get('meta') or {})
        e = self._safe_float(ev.get('entry') or meta.get('entry'))
        if not e or e <= 0:
            return None, None

        qty_closed = self._safe_float(ev.get('qty_closed') or meta.get('qty_closed')) or 0.0
        partial_filled = self._safe_float(meta.get('partial_qty_filled')) or 0.0
        qty_init = self._safe_float(meta.get('qty_init'))

        # Determinar cantidad inicial efectiva (robusto ante fallos de registro de parciales)
        if qty_init and qty_init > 0:
            total_qty = qty_init
        else:
            cand = [
                (qty_closed or 0.0) + (partial_filled or 0.0),
                self._safe_float(meta.get('qty')),  # qty viva en meta
                self._safe_float(meta.get('qty_remain_before')),
                self._safe_float(ev.get('qty_open')),
            ]
            # escoger la mayor válida (>0) como aproximación del tamaño inicial
            cand_valid = [c for c in cand if c and c > 0]
            total_qty = max(cand_valid) if cand_valid else 0.0

        if not total_qty or total_qty <= 0:
            return None, None

        gross_pnl, pnl_net = self._compute_accumulated_pnl(ev)
        if gross_pnl is None:
            return None, None

        base_notional = e * total_qty
        if base_notional <= 0:
            return None, None

        gross_pct = (gross_pnl / base_notional) * 100.0
        net_pct = (pnl_net / base_notional) * 100.0 if pnl_net is not None else None
        return gross_pct, net_pct

    def _get_leverage(self, ev: Dict[str, Any]) -> Optional[float]:
        meta = (ev.get('meta') or {})
        order = ev.get('order') or {}
        order_close = ev.get('order_close') or {}
        lev = (
                self._safe_float((order or {}).get('leverage'))
                or self._safe_float((order_close or {}).get('leverage'))
                or self._safe_float(ev.get('leverage'))
                or self._safe_float(meta.get('leverage'))
                or self._safe_float(meta.get('lev'))
        )
        if lev and lev > 0:
            return float(lev)
        return None

    def _render_history_page(self, chat_id: int, page: int, per_page: int = 5) -> Tuple[str, InlineKeyboardMarkup]:
        """Helper para render historial page."""
        items = list(self.trade_history.get(chat_id, []) or [])
        total = len(items)
        if total == 0:
            text = "🕘 <b>Historial</b>\n\nNo hay operaciones cerradas aún."
            kb = InlineKeyboardMarkup(
                inline_keyboard=[[InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")]])
            return text, kb
        items = list(reversed(items))
        total_pages = (total + per_page - 1) // per_page
        page = max(1, min(int(page or 1), total_pages))
        start = (page - 1) * per_page
        end = start + per_page
        chunk = items[start:end]

        lines: List[str] = [f"🕘 <b>Historial</b> — página {page}/{total_pages} (total {total})", ""]
        for ev in chunk:
            sym = ev.get('symbol')
            side = ev.get('side')
            meta = ev.get('meta') or {}
            tf = meta.get('interval')
            entry = ev.get('entry')
            exitp = ev.get('exit')
            pnl = ev.get('pnl')
            outcome = str(ev.get('outcome', '')).upper()
            icon = {"POS": "🟢", "NEG": "🔴", "EVEN": "➖"}.get(outcome, "ℹ️")
            ent_t = meta.get('entry_at')
            ext_t = meta.get('exit_at')
            ent_s = ts_to_str(ent_t)
            ext_s = ts_to_str(ext_t)
            dur_s = None
            if ent_t and ext_t:
                with contextlib.suppress(Exception):
                    et = int(ent_t)
                    xt = int(ext_t)
                    if et > 10_000_000_000:
                        et //= 1000
                    if xt > 10_000_000_000:
                        xt //= 1000
                    dur_s = fmt_duration(max(0, xt - et))
            tf_s = f" · TF={tf}" if tf else ""
            lines.append(f"{icon} <b>{sym}</b> ({side}){tf_s}")
            if ent_s or ext_s or dur_s:
                parts = []
                if ent_s:
                    parts.append(f"Abrió: {ent_s}")
                if ext_s:
                    parts.append(f"Cerró: {ext_s}")
                if dur_s:
                    parts.append(f"Duración: {dur_s}")
                lines.append("\n".join(parts))
            lines.append(f"Entrada: {entry}  →  Salida: <b>{exitp}</b>")
            pnl_total, pnl_net_total = self._compute_accumulated_pnl(ev)
            pnl_disp_val = pnl_total if pnl_total is not None else self._safe_float(pnl)
            if pnl_disp_val is not None:
                pnl_disp = _fmt_num(pnl_disp_val)
            elif pnl is not None:
                pnl_disp = str(pnl)
            else:
                pnl_disp = "?"
            try:
                tp1_pct = float((meta or {}).get('tp1_pct') or (meta or {}).get('TP1_PCT') or 0.02)
                tp2_pct = float((meta or {}).get('tp2_pct') or (meta or {}).get('TP2_PCT') or 0.05)
                trailing_type = str((meta or {}).get('trailing_type') or 'percent').lower()
                trail_pct = float((meta or {}).get('trail_pct') or 0.015)
                chand_k = float((meta or {}).get('chandelier_k') or 3.0)
                atr_entry = (meta or {}).get('atr') or (meta or {}).get('atr_entry')
                try:
                    atr_entry = float(atr_entry) if atr_entry is not None else None
                except Exception:
                    atr_entry = None
                tp1_done = bool((meta or {}).get('tp1_done', False))
                tp2_done = bool((meta or {}).get('tp2_done', False))
                e = float(entry) if entry is not None else None
                if e and e > 0:
                    if str(side).lower() in ('short', 'sell'):
                        tp1_price = e * (1.0 - tp1_pct)
                        tp2_price = e * (1.0 - tp2_pct)
                    else:
                        tp1_price = e * (1.0 + tp1_pct)
                        tp2_price = e * (1.0 + tp2_pct)
                    lines.append(
                        f"🎯 TP1: {_fmt_num(tp1_price)} {'✅' if tp1_done else '➖'}\n🎯 TP2: {_fmt_num(tp2_price)} {'✅' if tp2_done else '➖'}"
                    )
                trail_final = (meta or {}).get('trail_stop')
                if trail_final is not None:
                    with contextlib.suppress(Exception):
                        lines.append(f"🏹 TSL final: <b>{_fmt_num(float(trail_final))}</b>")
            except Exception:
                pass
            try:
                reason_key = str((ev.get('reason') or '')).upper()
                reason_h = {
                    'TRAIL_STOP': 'Trailing stop',
                    'OPPOSITE_CONDITION': 'Condición contraria',
                    'CLOSE_CONDITION': 'Condición de cierre',
                }.get(reason_key)
                if reason_h:
                    lines.append(f"📕 Motivo: <b>{reason_h}</b>")
            except Exception:
                pass
            gross_pct, net_pct = self._compute_realized_return_pct(ev)
            meta_obj = (ev.get('meta') or {})
            # Intentar ROE por margen inicial si está disponible
            roe_from_margin = None
            try:
                margin0 = float(meta_obj.get('margin_initial_usdt')) if meta_obj.get(
                    'margin_initial_usdt') is not None else None
            except Exception:
                margin0 = None
            if margin0 and margin0 > 0 and (pnl_net_total is not None):
                try:
                    roe_from_margin = (float(pnl_net_total) / float(margin0)) * 100.0
                except Exception:
                    roe_from_margin = None
            if roe_from_margin is not None:
                lines.append(f"PnL: <b>{pnl_disp} USDT</b>  ({roe_from_margin:+.2f}% neto (ROE))")
            elif net_pct is not None:
                try:
                    category = str(meta_obj.get('category') or '').lower()
                except Exception:
                    category = ''
                lev = self._get_leverage(ev)
                if category == 'linear' and lev and lev > 1:
                    roe_pct = net_pct * lev
                    lines.append(f"PnL: <b>{pnl_disp} USDT</b>  ({roe_pct:+.2f}% neto (ROE))")
                else:
                    lines.append(f"PnL: <b>{pnl_disp} USDT</b>  ({net_pct:+.2f}% neto)")
            else:
                lines.append(f"PnL: <b>{pnl_disp} USDT</b>")
            if pnl_net_total is not None:
                lines.append(f"PnL neto: <b>{_fmt_num(pnl_net_total)} USDT</b>")
            lines.append(f"Resultado: <b>{outcome}</b>")
            lines.append("")

        btns: List[List[InlineKeyboardButton]] = []
        nav: List[InlineKeyboardButton] = []
        if page > 1:
            nav.append(InlineKeyboardButton(text="⬅️ Anterior", callback_data=f"hist:{page - 1}"))
        if page < total_pages:
            nav.append(InlineKeyboardButton(text="Siguiente ➡️", callback_data=f"hist:{page + 1}"))
        if nav:
            btns.append(nav)
        btns.append([InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")])
        return "\n".join(lines).strip(), InlineKeyboardMarkup(inline_keyboard=btns)

    def _build_mc_toggle_kb(self, cid: int) -> InlineKeyboardMarkup:
        """Helper para construir mc toggle teclado."""
        enabled = bool(self.user_market_updates_enabled.get(cid, False))
        label = "🔕 Desactivar" if enabled else "🔔 Activar"
        return InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text=label, callback_data="MC:TOGGLE")],
            [InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")],
        ])

    async def _get_settings_overview(self) -> Tuple[str, InlineKeyboardMarkup, Dict[str, Any], Dict[str, float]]:
        """Helper para obtener settings resumen."""
        wallet = await self._fetch_wallet_overview()
        settings = await self._fetch_current_settings()
        pct = float(settings.get("order_pct", 0.01))
        mkt = str(settings.get("market", "spot"))
        lev = int(settings.get("futures_leverage", 10))
        exec_on = bool(settings.get("execute_orders", False))
        mmode = str(settings.get("futures_margin_mode", "isolated"))
        pct_label = f"{int(pct * 100)}%{' ⚠️' if pct > 0.10 else ''}"
        # Capital efectivo para sizing y fuente
        effective_total = float(settings.get('effective_total_usd', float(wallet.get('total', 0.0))))
        cap_src = str(settings.get('effective_capital_source', 'real')).lower()
        is_fake_active = (not exec_on) and bool(settings.get('use_fake_capital_when_dry', True))
        fake_cap_cfg = float(settings.get('fake_capital_usdt', 0.0))
        lines = [
            "⚙️ Ajustes",
            f"• Saldo Bybit (reportado): <b>{wallet.get('total', 0.0):.4f} USDT</b>",
            f"• Disponible: <b>{wallet.get('available', 0.0):.4f} USDT</b>",
        ]
        if is_fake_active:
            lines.append(f"• Capital ficticio (paper): <b>{fake_cap_cfg:.4f} USDT</b> ✅")
        lines.extend([
            f"• Fuente de capital: <b>{'FICTICIO' if cap_src == 'fake' else 'REAL'}</b>",
            f"• Por operación: <b>{pct_label}</b>",
            f"• Monto por operación: <b>{effective_total * float(pct):.4f} USDT</b>",
            f"• Mercado actual: <b>{'FUTUROS' if mkt == 'linear' else 'SPOT'}</b>",
            f"• Ejecución real: <b>{'ACTIVADA ✅' if exec_on else 'DESACTIVADA ⛔️'}</b>",
        ])
        if mkt == "linear":
            lines.append(f"• Apalancamiento: <b>{lev}x</b>")
            lines.append(f"• Modo de margen: <b>{mmode.upper()}</b>")
        if pct > 0.10:
            lines.append("")
            lines.append(
                "⚠️ <i>Advertencia:</i> Usar más del 10% de tu capital por operación incrementa significativamente el riesgo. Ajusta con precaución."
            )
        text = "\n".join(lines)
        kb = self._build_config_pct_kb(pct, exec_on, mkt, mmode)
        return text, kb, settings, wallet

    async def _get_trailing_settings_content(self) -> Tuple[str, InlineKeyboardMarkup, Dict[str, Any]]:
        """Helper para obtener trailing settings content."""
        settings = await self._fetch_current_settings()
        ttype = str(settings.get("trailing_type", "percent")).lower()
        trail_pct = float(settings.get("trail_pct", 0.015))
        chand_k = float(settings.get("chandelier_k", 3.0))
        tp1_pct = float(settings.get("tp1_pct", 0.02))
        tp2_pct = float(settings.get("tp2_pct", 0.05))
        tp1_frac = float(settings.get("tp1_frac", 0.5))
        tp2_frac = float(settings.get("tp2_frac", 0.25))
        chand_p = int(settings.get("chandelier_period", 14))
        # Nuevos parámetros configurables
        ema55_init = float(settings.get("ema55_trail_init_pct", 0.015))
        ema55_pre = float(settings.get("ema55_trail_pre_tp1_pct", 0.005))
        clamp_pre = float(settings.get("entry_clamp_pre_tp1_pct", 0.0005))
        be_off = float(settings.get("be_offset_pct", 0.002))
        txt = (
            "⚙️ Ajustes de Trailing/TP actuales:\n"
            f"• Tipo: <b>{ttype}</b>\n"
            f"• Trail % (percent): <b>{trail_pct * 100:.2f}%</b>\n"
            f"• EMA55 TSL inicial: <b>{ema55_init * 100:.2f}%</b>\n"
            f"• EMA55 TSL pre-TP1: <b>{ema55_pre * 100:.2f}%</b>\n"
            f"• Clamp vs entrada (pre-TP1): <b>{clamp_pre * 100:.3f}%</b>\n"
            f"• Offset BE tras TP1: <b>{be_off * 100:.2f}%</b>\n"
            f"• Chandelier k: <b>{chand_k:.2f}</b>\n"
            f"• Chandelier period: <b>{chand_p}</b>\n"
            f"• TP1: al <b>{tp1_pct * 100:.2f}%</b> el <b>{tp1_frac * 100:.0f}%</b>\n"
            f"• TP2: al <b>{tp2_pct * 100:.2f}%</b> el <b>{tp2_frac * 100:.0f}%</b>\n"
            "\nElige el tipo de trailing o ajusta parámetros:"
        )
        kb = InlineKeyboardMarkup(inline_keyboard=[
            [
                InlineKeyboardButton(text=("✅ Percent" if ttype == "percent" else "Percent"),
                                     callback_data="TRAILTYPE:percent"),
                InlineKeyboardButton(text=("✅ Chandelier" if ttype == "chandelier" else "Chandelier"),
                                     callback_data="TRAILTYPE:chandelier"),
            ],
            [
                InlineKeyboardButton(text="TP1% -0.5", callback_data="TPADJ:tp1_pct:-0.005"),
                InlineKeyboardButton(text="TP1% +0.5", callback_data="TPADJ:tp1_pct:0.005"),
            ],
            [
                InlineKeyboardButton(text="TP2% -0.5", callback_data="TPADJ:tp2_pct:-0.005"),
                InlineKeyboardButton(text="TP2% +0.5", callback_data="TPADJ:tp2_pct:0.005"),
            ],
            [
                InlineKeyboardButton(text="TP1 frac -5%", callback_data="TPADJ:tp1_frac:-0.05"),
                InlineKeyboardButton(text="TP1 frac +5%", callback_data="TPADJ:tp1_frac:0.05"),
            ],
            [
                InlineKeyboardButton(text="TP2 frac -5%", callback_data="TPADJ:tp2_frac:-0.05"),
                InlineKeyboardButton(text="TP2 frac +5%", callback_data="TPADJ:tp2_frac:0.05"),
            ],
            [
                InlineKeyboardButton(text="Trail% -0.1", callback_data="TPADJ:trail_pct:-0.001"),
                InlineKeyboardButton(text="Trail% +0.1", callback_data="TPADJ:trail_pct:0.001"),
            ],
            [
                InlineKeyboardButton(text="EMA init -0.1", callback_data="TPADJ:ema_init:-0.001"),
                InlineKeyboardButton(text="EMA init +0.1", callback_data="TPADJ:ema_init:0.001"),
            ],
            [
                InlineKeyboardButton(text="EMA pre -0.1", callback_data="TPADJ:ema_pre:-0.001"),
                InlineKeyboardButton(text="EMA pre +0.1", callback_data="TPADJ:ema_pre:0.001"),
            ],
            [
                InlineKeyboardButton(text="Clamp -0.01", callback_data="TPADJ:clamp_pre:-0.0001"),
                InlineKeyboardButton(text="Clamp +0.01", callback_data="TPADJ:clamp_pre:0.0001"),
            ],
            [
                InlineKeyboardButton(text="BE off -0.1", callback_data="TPADJ:be_off:-0.001"),
                InlineKeyboardButton(text="BE off +0.1", callback_data="TPADJ:be_off:0.001"),
            ],
            [
                InlineKeyboardButton(text="Chand k -0.5", callback_data="TPADJ:chand_k:-0.5"),
                InlineKeyboardButton(text="Chand k +0.5", callback_data="TPADJ:chand_k:0.5"),
            ],
            [
                InlineKeyboardButton(text="Chand p -1", callback_data="TPADJ:chand_p:-1"),
                InlineKeyboardButton(text="Chand p +1", callback_data="TPADJ:chand_p:1"),
            ],
            [
                InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")
            ],
        ])
        return txt, kb, settings

    async def start(self):
        """Inicializa bot/dispatcher, registra handlers y lanza el polling."""
        self.bot = Bot(self.token, default=DefaultBotProperties(parse_mode='HTML'))
        self.dp = Dispatcher()

        keyboard = ReplyKeyboardMarkup(
            keyboard=
            [
                [
                    KeyboardButton(text="🎯 Operar"),
                    KeyboardButton(text="🎛 Modo"),
                    KeyboardButton(text="⚙️ Ajustes")
                ],
                [
                    KeyboardButton(text="📊 Stats"),
                    KeyboardButton(text="🧾 Planes"),
                    KeyboardButton(text="📂 Trades")
                ],
                [
                    KeyboardButton(text='📈 Condiciones'),
                    KeyboardButton(text="🔔 Alertas"),
                    KeyboardButton(text="🕘 Hist")
                ],
            ],
            resize_keyboard=True,
        )

        @self.dp.message(CommandStart())
        async def handle_start(msg: Message):
            """Suscribe el chat que envía /start y confirma por mensaje."""
            prev = msg.chat.id in self.chat_ids
            self.chat_ids.add(msg.chat.id)
            # Inicializar preferencia de condiciones de mercado por defecto en False
            if msg.chat.id not in self.user_market_updates_enabled:
                self.user_market_updates_enabled[msg.chat.id] = False
            if not prev:
                self._recent_subscribed.append((msg.chat.id, self._label_from_message(msg)))
            await msg.answer(
                "Bienvenido a <b>Bot Portillo</b>\n\n"
                "🔎 <i>Disclaimer:</i> este bot funciona mejor en temporalidades altas (≥ 4h).",
                reply_markup=keyboard,
            )

        @self.dp.message(F.text == "/stop")
        async def handle_stop(msg: Message):
            """Desuscribe el chat que envía /stop, limpia sus suscripciones y notifica al orquestador."""
            was = msg.chat.id in self.chat_ids
            self.chat_ids.discard(msg.chat.id)
            if was:
                self._recent_unsubscribed.append((msg.chat.id, self._label_from_message(msg)))
            chat_id = msg.chat.id
            removed = list(self.subscriptions.pop(chat_id, set()))
            # Notificar al orquestador por cada (sym, tf) removido
            if self.on_unsubscribe:
                for sym, tf in removed:
                    try:
                        await self.on_unsubscribe(sym, tf)
                    except Exception:
                        pass
            await msg.answer(f"🛑 Desuscrito. Suscripciones canceladas: {len(removed)}")

        @self.dp.message(F.text == "🎯 Operar")
        async def handle_config(msg: Message):
            """Inicia el flujo de configuración: primero elige símbolo."""
            prev = msg.chat.id in self.chat_ids
            self.chat_ids.add(msg.chat.id)
            if not prev:
                self._recent_subscribed.append((msg.chat.id, self._label_from_message(msg)))
            chat_id = msg.chat.id
            cur = str(self.user_modes.get(chat_id, "BUY")).upper()
            await msg.answer(f"Modo actual: {cur}\nElige el símbolo:", reply_markup=self._build_symbols_kb(msg.chat.id))

        @self.dp.callback_query(F.data.startswith("sym:"))
        async def handle_sym(call: CallbackQuery):
            """Realiza la operación handle símbolo."""
            sym = call.data.split(":", 1)[1].upper()
            chat_id = call.message.chat.id if call.message else call.from_user.id
            prev = chat_id in self.chat_ids
            self.chat_ids.add(chat_id)
            if not prev:
                # primer contacto con el bot vía callback
                # intentar componer etiqueta desde el mensaje original del callback
                label_msg = call.message if call and call.message else None
                if label_msg is not None:
                    try:
                        lbl = self._label_from_message(label_msg)
                    except Exception:
                        lbl = str(chat_id)
                else:
                    lbl = str(chat_id)
                self._recent_subscribed.append((chat_id, lbl))
            self._pending_symbol[chat_id] = sym
            # Preguntar por el perfil MTF antes de elegir TFs
            names: List[str] = ["light", "intraday", "swing"]
            getter_names = getattr(self, 'get_dependency_profile_names', None)
            if callable(getter_names):
                with contextlib.suppress(Exception):
                    nm = getter_names()
                    if isinstance(nm, list) and nm:
                        names = nm
            # Display labels with icons if available
            display_map: Dict[str, str] = {}
            getter_disp = getattr(self, 'get_dependency_profile_display_names', None)
            if callable(getter_disp):
                with contextlib.suppress(Exception):
                    dm = getter_disp()
                    if isinstance(dm, dict):
                        display_map = dm
            cur_prof = None
            getter_cur = getattr(self, 'get_symbol_dependency_profile', None)
            if callable(getter_cur):
                with contextlib.suppress(Exception):
                    cur_prof = getter_cur(sym)
            rows: List[List[InlineKeyboardButton]] = []
            for p in names:
                mark = "✅ " if cur_prof == p else ""
                label = display_map.get(p, p)
                rows.append([InlineKeyboardButton(text=f"{mark}{label}", callback_data=f"SYMPROFILE:{p}")])
            if cur_prof:
                cur_label = display_map.get(cur_prof, cur_prof)
                rows.append([InlineKeyboardButton(text=f"➡️ Continuar con perfil actual: {cur_label}",
                                                  callback_data="SYMPROFILE_USE_CUR")])
            kb = InlineKeyboardMarkup(inline_keyboard=rows)
            await call.message.edit_text(
                f"Símbolo: <b>{sym}</b>\nElige el perfil MTF para este símbolo:",
                reply_markup=kb,
            )
            await call.answer()

        @self.dp.callback_query(F.data.startswith("SYMPROFILE:"))
        async def handle_symprofile(call: CallbackQuery):
            """Realiza la operación handle symprofile."""
            name = call.data.split(":", 1)[1]
            chat_id = call.message.chat.id if call.message else call.from_user.id
            sym = self._pending_symbol.get(chat_id)
            if not sym:
                return await call.answer("Primero elige un símbolo.", show_alert=True)
            ok = False
            setter = getattr(self, 'on_set_symbol_dependency_profile', None)
            if callable(setter):
                with contextlib.suppress(Exception):
                    ok = await setter(sym, name)
            if not ok:
                return await call.answer("No se pudo actualizar el perfil", show_alert=True)
            # Obtener mapa de dependencias para este símbolo y determinar raíces (TFs de entrada)
            deps_map: Dict[str, List[str]] = {}
            getter_map = getattr(self, 'get_dependencies_for_symbol', None)
            if callable(getter_map):
                with contextlib.suppress(Exception):
                    deps_map = getter_map(sym) or {}
            roots: List[str] = list((deps_map or {}).keys())
            # Si hay más de una raíz, pedir elegir TF de entrada
            if len(roots) > 1:
                rows: List[List[InlineKeyboardButton]] = []
                for r in sorted(roots):
                    rows.append([InlineKeyboardButton(text=f"Entrar en {r}", callback_data=f"SYMENTRY:{r}")])
                rows.append([InlineKeyboardButton(text="⬅️ Símbolos", callback_data="back:symbols")])
                kb = InlineKeyboardMarkup(inline_keyboard=rows)
                with contextlib.suppress(Exception):
                    if call.message:
                        await call.message.edit_text(
                            f"Símbolo: <b>{sym}</b>\nPerfil: <b>{name}</b>\nElige la TF de entrada:",
                            reply_markup=kb,
                        )
                return await call.answer()
            # Si solo hay una raíz, activar esa raíz + dependencias y volver a símbolos
            # 1) TF permitidas por entorno/menú
            try:
                allowed_tfs = {v for (_lbl, v) in (self.tf_choices or [])}
            except Exception:
                allowed_tfs = set()
            # 2) TFs activas globalmente (para no duplicar mensajes innecesarios)
            active_tfs: Set[str] = set()
            getter_st = getattr(self, "get_kline_status_for_symbol", None)
            if callable(getter_st):
                with contextlib.suppress(Exception):
                    st = getter_st(sym) or {}
                    active_tfs = set(st.keys())
            # 3) Calcular dependencias DIRECTAS desde la única raíz (sin cierre transitivo)
            tfs_needed: Set[str] = set()
            if roots:
                root_tf = roots[0]
                tfs_needed.add(root_tf)
                for dep in (deps_map.get(root_tf, []) or []):
                    tfs_needed.add(dep)
            # 4) Suscribir usuario e iniciar streams necesarios
            subs = self.subscriptions.setdefault(chat_id, set())
            for tf_a in sorted(tfs_needed):
                if allowed_tfs and tf_a not in allowed_tfs:
                    continue
                if (sym, tf_a) not in subs:
                    subs.add((sym, tf_a))
                    if self.on_subscribe:
                        with contextlib.suppress(Exception):
                            await self.on_subscribe(sym, tf_a)
            # 5) Volver a lista de símbolos con check
            try:
                if call.message:
                    await call.message.edit_text("Elige el símbolo:", reply_markup=self._build_symbols_kb(chat_id))
            except Exception:
                pass
            await call.answer("Perfil aplicado y TFs activados")

        @self.dp.callback_query(F.data == "SYMPROFILE_USE_CUR")
        async def handle_symprofile_use_cur(call: CallbackQuery):
            """Realiza la operación handle symprofile use cur."""
            chat_id = call.message.chat.id if call.message else call.from_user.id
            sym = self._pending_symbol.get(chat_id)
            if not sym:
                return await call.answer("Primero elige un símbolo.", show_alert=True)
            # Obtener mapa y raíces
            deps_map: Dict[str, List[str]] = {}
            getter_map = getattr(self, 'get_dependencies_for_symbol', None)
            if callable(getter_map):
                with contextlib.suppress(Exception):
                    deps_map = getter_map(sym) or {}
            roots: List[str] = list((deps_map or {}).keys())
            if len(roots) > 1:
                rows: List[List[InlineKeyboardButton]] = []
                for r in sorted(roots):
                    rows.append([InlineKeyboardButton(text=f"Entrar en {r}", callback_data=f"SYMENTRY:{r}")])
                rows.append([InlineKeyboardButton(text="⬅️ Símbolos", callback_data="back:symbols")])
                kb = InlineKeyboardMarkup(inline_keyboard=rows)
                with contextlib.suppress(Exception):
                    if call.message:
                        await call.message.edit_text(
                            f"Símbolo: <b>{sym}</b>\nElige la TF de entrada:",
                            reply_markup=kb,
                        )
                return await call.answer()
            # Si hay una sola raíz (o ninguna), activar esa raíz + dependencias DIRECTAS
            try:
                allowed_tfs = {v for (_lbl, v) in (self.tf_choices or [])}
            except Exception:
                allowed_tfs = set()
            tfs_needed: Set[str] = set()
            if roots:
                root_tf = roots[0]
                tfs_needed.add(root_tf)
                for dep in (deps_map.get(root_tf, []) or []):
                    tfs_needed.add(dep)
            subs = self.subscriptions.setdefault(chat_id, set())
            for tf_a in sorted(tfs_needed):
                if allowed_tfs and tf_a not in allowed_tfs:
                    continue
                if (sym, tf_a) not in subs:
                    subs.add((sym, tf_a))
                    if self.on_subscribe:
                        with contextlib.suppress(Exception):
                            await self.on_subscribe(sym, tf_a)
            try:
                if call.message:
                    await call.message.edit_text("Elige el símbolo:", reply_markup=self._build_symbols_kb(chat_id))
            except Exception:
                pass
            await call.answer("Perfil aplicado")

        @self.dp.callback_query(F.data.startswith("SYMENTRY:"))
        async def handle_symentry(call: CallbackQuery):
            """Realiza la operación handle symentry."""
            tf_root = call.data.split(":", 1)[1]
            chat_id = call.message.chat.id if call.message else call.from_user.id
            sym = self._pending_symbol.get(chat_id)
            if not sym:
                return await call.answer("Primero elige un símbolo.", show_alert=True)
            # Validar TF contra opciones visibles actuales
            try:
                allowed_tfs = {v for (_lbl, v) in (self.tf_choices or [])}
            except Exception:
                allowed_tfs = set()
            if allowed_tfs and tf_root not in allowed_tfs:
                return await call.answer("Timeframe no permitido en este entorno.", show_alert=True)
            # Guardar raíz de entrada en el orquestador
            setter = getattr(self, 'on_set_entry_root', None)
            if callable(setter):
                with contextlib.suppress(Exception):
                    await setter(sym, tf_root)
            # Construir dependencias DIRECTAS sólo desde la raíz seleccionada (sin cierre transitivo)
            deps_map: Dict[str, List[str]] = {}
            getter_map = getattr(self, 'get_dependencies_for_symbol', None)
            if callable(getter_map):
                with contextlib.suppress(Exception):
                    deps_map = getter_map(sym) or {}
            tfs_needed: Set[str] = set([tf_root])
            for dep in (deps_map.get(tf_root, []) or []):
                tfs_needed.add(dep)
            # Suscribir usuario e iniciar streams necesarios
            subs = self.subscriptions.setdefault(chat_id, set())
            for tf_a in sorted(tfs_needed):
                if allowed_tfs and tf_a not in allowed_tfs:
                    continue
                if (sym, tf_a) not in subs:
                    subs.add((sym, tf_a))
                    if self.on_subscribe:
                        with contextlib.suppress(Exception):
                            await self.on_subscribe(sym, tf_a)
            # Volver a símbolos
            with contextlib.suppress(Exception):
                if call.message:
                    await call.message.edit_text("Elige el símbolo:", reply_markup=self._build_symbols_kb(chat_id))
            return await call.answer("TF de entrada activada")

        @self.dp.callback_query(F.data.startswith("tf:"))
        async def handle_tf(call: CallbackQuery):
            """Realiza la operación handle timeframe."""
            tf_internal = call.data.split(":", 1)[1]
            chat_id = call.message.chat.id if call.message else call.from_user.id
            sym = self._pending_symbol.get(chat_id)
            if not sym:
                await call.answer("Primero elige un símbolo.", show_alert=True)
                return
            # Validar TF contra las opciones visibles actuales
            try:
                allowed_tfs = {v for (_lbl, v) in (self.tf_choices or [])}
            except Exception:
                allowed_tfs = set()
            if allowed_tfs and tf_internal not in allowed_tfs:
                await call.answer("Timeframe no permitido en este entorno.", show_alert=True)
                return

            subs = self.subscriptions.setdefault(chat_id, set())

            # Si ya existe, refrescar y avisar cómo desactivar
            if (sym, tf_internal) in subs:
                with contextlib.suppress(Exception):
                    if call.message:
                        await call.message.edit_text(
                            f"Símbolo: <b>{sym}</b>\nAhora elige la temporalidad:",
                            reply_markup=self._build_tf_kb(sym))
                return await call.answer('Esta temporalidad ya está activa. Para desactivarla, ve a "Planes".',
                                         show_alert=True)

            # Determinar TFs activas globalmente para este símbolo (para evitar disclaimers/altas innecesarias)
            active_tfs: Set[str] = set()
            getter = getattr(self, "get_kline_status_for_symbol", None)
            if callable(getter):
                try:
                    st = getter(sym) or {}
                    active_tfs = set(st.keys())
                except Exception:
                    active_tfs = set()

            # Dependencias por TF (para habilitar MTF automáticamente)
            # Obtener dependencias dinámicas por símbolo si hay callback
            deps_map: Dict[str, List[str]] = {}
            getter = getattr(self, 'get_dependencies_for_symbol', None)
            if callable(getter):
                with contextlib.suppress(Exception):
                    deps_map = getter(sym) or {}

            # Lista de TFs a activar (incluye la seleccionada)
            to_activate: List[str] = [tf_internal]
            disclaimer_lines: List[str] = []

            # Agregar dependencias si no están activas globalmente ni ya suscritas por el usuario
            for dep in (deps_map.get(tf_internal, []) or []):
                if allowed_tfs and dep not in allowed_tfs:
                    continue
                if dep in active_tfs:
                    # Ya hay conexión para esta TF -> no activar ni mostrar disclaimer
                    continue
                if (sym, dep) not in subs:
                    to_activate.append(dep)
                    disclaimer_lines.append(
                        f"ℹ️ Para operar en {tf_internal} también se necesita {dep}. Se ha activado {dep} automáticamente.")

            # Registrar en subs del usuario y notificar al orquestador
            for tf_a in to_activate:
                if (sym, tf_a) not in subs:
                    subs.add((sym, tf_a))
                    if self.on_subscribe:
                        with contextlib.suppress(Exception):
                            await self.on_subscribe(sym, tf_a)

            # Refrescar la pantalla del símbolo mostrando checks
            header = f"Símbolo: <b>{sym}</b>\nAhora elige la temporalidad:"
            if disclaimer_lines:
                header = header + "\n\n" + "\n".join(disclaimer_lines)
            with contextlib.suppress(Exception):
                if call.message:
                    await call.message.edit_text(header, reply_markup=self._build_tf_kb(sym))
            await call.answer("Listo")

        # ==============================
        # Control de modo BUY/SELL/BOTH
        # ==============================
        @self.dp.message(F.text == "🎛 Modo")
        async def handle_mode_btn(msg: Message):
            # Mostrar el modo por USUARIO y el mercado actual
            """Realiza la operación handle mode btn."""
            chat_id = msg.chat.id
            cur = str(self.user_modes.get(chat_id, "BUY")).upper()
            mkt = "spot"
            if self.get_current_settings:
                try:
                    s = await self.get_current_settings()
                    mkt = str((s or {}).get("market", "spot"))
                except Exception:
                    mkt = "spot"
            await msg.answer(
                f"Selecciona el modo de operación (actual: {cur}).\nEste ajuste aplica SOLO para tu cuenta.",
                reply_markup=self._build_mode_kb(cur, mkt),
            )

        @self.dp.message(Command("mode"))
        async def handle_mode_cmd(msg: Message):
            """Realiza la operación handle mode cmd."""
            chat_id = msg.chat.id
            cur = str(self.user_modes.get(chat_id, "BUY")).upper()
            mkt = "spot"
            if self.get_current_settings:
                try:
                    s = await self.get_current_settings()
                    mkt = str((s or {}).get("market", "spot"))
                except Exception:
                    mkt = "spot"
            await msg.answer(
                f"Selecciona el modo de operación (actual: {cur}).\nEste ajuste aplica SOLO para tu cuenta.",
                reply_markup=self._build_mode_kb(cur, mkt),
            )

        @self.dp.callback_query(F.data.startswith("MODE:"))
        async def handle_mode_select(call: CallbackQuery):
            """Realiza la operación handle mode select."""
            try:
                mode = call.data.split(":", 1)[1].upper()
            except Exception:
                return await call.answer("Formato inválido", show_alert=True)
            if mode not in ("BUY", "SELL", "BOTH"):
                return await call.answer("Modo inválido", show_alert=True)
            # Obtener mercado actual antes de aplicar el cambio
            mkt = "spot"
            if self.get_current_settings:
                try:
                    s = await self.get_current_settings()
                    mkt = str((s or {}).get("market", "spot"))
                except Exception:
                    mkt = "spot"
            # Restringir BOTH a FUTUROS (linear)
            if mode == "BOTH" and mkt != "linear":
                return await call.answer(
                    "El modo BOTH solo está disponible en FUTUROS. Cambia el mercado a FUTUROS para usar BOTH.",
                    show_alert=True)
            # Guardar modo por usuario
            chat_id = call.message.chat.id if call.message else call.from_user.id
            self.user_modes[chat_id] = mode
            # Propagar al modo global de ejecución si hay callback
            if self.on_set_trade_direction:
                with contextlib.suppress(Exception):
                    await self.on_set_trade_direction(mode)
            # Re-render keyboard with new selection
            try:
                txt = f"Modo actualizado: {mode}. Selecciona para cambiar:"
                if call.message:
                    await call.message.edit_text(txt, reply_markup=self._build_mode_kb(str(mode).upper(), mkt))
            except Exception:
                pass
            await call.answer(f"Modo: {mode}")

        # ==============================
        # Perfil MTF por símbolo (comandos)
        # ==============================
        @self.dp.message(Command("set_profile"))
        async def handle_set_profile(msg: Message):
            # Uso: /set_profile SYMBOL PROFILE
            """Realiza la operación handle ajustar perfil."""
            try:
                parts = (msg.text or "").strip().split()
                if len(parts) != 3:
                    names = []
                    getter = getattr(self, 'get_dependency_profile_names', None)
                    if callable(getter):
                        with contextlib.suppress(Exception):
                            names = getter() or []
                    # Map to display labels with icons if available
                    labels = names
                    getter_disp = getattr(self, 'get_dependency_profile_display_names', None)
                    if callable(getter_disp):
                        with contextlib.suppress(Exception):
                            dm = getter_disp() or {}
                            if isinstance(dm, dict) and names:
                                labels = [dm.get(n, n) for n in names]
                    return await msg.answer(
                        "Uso: /set_profile SYMBOL PROFILE\nPerfiles disponibles: " + (
                            ", ".join(labels) if labels else "light, intraday, swing"))
                _, sym, prof = parts
                ok = False
                setter = getattr(self, 'on_set_symbol_dependency_profile', None)
                if callable(setter):
                    with contextlib.suppress(Exception):
                        ok = await setter(sym.upper(), prof.strip())
                await msg.answer(
                    "Perfil actualizado" if ok else "No se pudo cambiar el perfil (verifica símbolo/perfil)")
            except Exception:
                await msg.answer("Error procesando el comando. Uso: /set_profile SYMBOL PROFILE")

        @self.dp.message(Command("get_profile"))
        async def handle_get_profile(msg: Message):
            # Uso: /get_profile SYMBOL
            """Realiza la operación handle obtener perfil."""
            try:
                parts = (msg.text or "").strip().split()
                if len(parts) != 2:
                    return await msg.answer("Uso: /get_profile SYMBOL")
                _, sym = parts
                cur = None
                getter = getattr(self, 'get_symbol_dependency_profile', None)
                if callable(getter):
                    with contextlib.suppress(Exception):
                        cur = getter(sym.upper())
                if not cur:
                    await msg.answer(f"{sym.upper()}: perfil no establecido (usando default)")
                else:
                    await msg.answer(f"{sym.upper()}: perfil actual = {cur}")
            except Exception:
                await msg.answer("Error procesando el comando. Uso: /get_profile SYMBOL")

        @self.dp.callback_query(F.data.startswith("MARKET:"))
        async def handle_market_select(call: CallbackQuery):
            """Realiza la operación handle mercado select."""
            try:
                cat = call.data.split(":", 1)[1]
            except Exception:
                return await call.answer("Formato inválido", show_alert=True)
            if cat not in ("spot", "linear"):
                return await call.answer("Mercado inválido", show_alert=True)
            # Si hay planes activos, solicitar confirmación antes de cerrar conexiones/posiciones
            chat_id = call.message.chat.id if call.message else call.from_user.id
            try:
                existing = list(self.subscriptions.get(chat_id, set()) or [])
            except Exception:
                existing = []
            if existing:
                n = len(existing)
                target_h = "FUTUROS" if cat == "linear" else "SPOT"
                lines = [
                    f"⚠️ Tienes {n} plan{'es' if n != 1 else ''} activos.",
                    f"Para cambiar a <b>{target_h}</b> se cerrarán conexiones actuales y posiciones ligadas a esos planes.",
                    "¿Deseas continuar?",
                ]
                kb = InlineKeyboardMarkup(inline_keyboard=[
                    [InlineKeyboardButton(text="✅ Confirmar y cerrar", callback_data=f"MARKETCONFIRM:{cat}")],
                    [InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")],
                ])
                try:
                    if call.message:
                        await call.message.edit_text("\n".join(lines), reply_markup=kb)
                except Exception:
                    pass
                return await call.answer("Confirma para continuar")
            # Aplicar cambio de mercado
            if self.set_market_and_leverage:
                try:
                    await self.set_market_and_leverage(cat, None)
                except Exception:
                    pass
            # Si es futuros, abrir submenu de apalancamiento
            if cat == "linear":
                lev = 10
                if self.get_current_settings:
                    with contextlib.suppress(Exception):
                        s = await self.get_current_settings()
                        lev = int((s or {}).get("futures_leverage", 10))
                try:
                    if call.message:
                        await call.message.edit_text(
                            "Mercado: FUTUROS. Elige apalancamiento:", reply_markup=self._build_leverage_kb(lev))
                except Exception:
                    pass
                return await call.answer("Mercado: Futuros")
            # Si es spot, volver a teclado de modo
            cur = str(self.user_modes.get(call.message.chat.id if call.message else call.from_user.id, "BUY")).upper()
            try:
                if call.message:
                    await call.message.edit_text(
                        f"Mercado: SPOT. Selecciona el modo de operación (actual: {cur}).",
                        reply_markup=self._build_mode_kb(cur, "spot"))
            except Exception:
                pass
            await call.answer("Mercado: Spot")

        @self.dp.callback_query(F.data.startswith("MARKETCONFIRM:"))
        async def handle_market_confirm(call: CallbackQuery):
            # Confirmación para cerrar conexiones/posiciones y volver al menú
            """Realiza la operación handle mercado confirm."""
            try:
                cat = call.data.split(":", 1)[1]
            except Exception:
                return await call.answer("Formato inválido", show_alert=True)
            if cat not in ("spot", "linear"):
                return await call.answer("Mercado inválido", show_alert=True)
            chat_id = call.message.chat.id if call.message else call.from_user.id
            # Remover todas las suscripciones del chat
            removed = list(self.subscriptions.pop(chat_id, set()))
            # Detener streams
            if self.on_unsubscribe:
                for sym, tf in removed:
                    with contextlib.suppress(Exception):
                        await self.on_unsubscribe(sym, tf)
            # Cerrar posiciones activas asociadas a los planes removidos
            try:
                if self.close_user_position and self.get_open_positions and removed:
                    positions = []
                    with contextlib.suppress(Exception):
                        positions = self.get_open_positions(chat_id) or []
                    removed_set = {(s.upper(), tf) for (s, tf) in removed}
                    for p in list(positions):
                        try:
                            is_open = getattr(p, 'open', True)
                            psym = getattr(p, 'symbol', None)
                            pmeta = getattr(p, 'meta', {}) or {}
                            ptf = pmeta.get('interval') if isinstance(pmeta, dict) else None
                        except Exception:
                            is_open = bool(p.get('open', True)) if isinstance(p, dict) else True
                            psym = p.get('symbol') if isinstance(p, dict) else None
                            pmeta = p.get('meta') if isinstance(p, dict) else {}
                            ptf = pmeta.get('interval') if isinstance(pmeta, dict) else None
                        if not is_open:
                            continue
                        key = (str(psym).upper(), str(ptf))
                        if key not in removed_set:
                            continue
                        # Determinar precio actual por símbolo
                        exit_price = None
                        if hasattr(self, "_get_last_price") and callable(getattr(self, "_get_last_price")):
                            with contextlib.suppress(Exception):
                                exit_price = await getattr(self, "_get_last_price")(psym)
                        if exit_price is None:
                            continue
                        with contextlib.suppress(Exception):
                            await self.close_user_position(chat_id, key[0], key[1], float(exit_price), int(time.time()))
            except Exception:
                logging.exception("No se pudieron cerrar posiciones al confirmar cambio de mercado")
            # Informar y devolver al menú/teclado de modo sin cambiar el mercado aún
            try:
                cur_mode = str(self.user_modes.get(chat_id, "BUY")).upper()
            except Exception:
                cur_mode = "BUY"
            # Obtener mercado actual (aún no cambiado)
            mkt = "spot"
            if self.get_current_settings:
                with contextlib.suppress(Exception):
                    s = await self.get_current_settings()
                    mkt = str((s or {}).get("market", "spot"))
            # Avisar resultado y renderizar teclado
            try:
                n = len(removed)
                msg = (
                    f"✅ Limpieza realizada. Se cancelaron {n} plan{'es' if n != 1 else ''}.\n"
                    f"Ahora puedes cambiar a <b>{'FUTUROS' if cat == 'linear' else 'SPOT'}</b> sin problemas."
                )
                if call.message:
                    await call.message.edit_text(msg, reply_markup=self._build_mode_kb(cur_mode, mkt))
            except Exception:
                pass
            return await call.answer("Listo")

        # ==============================
        # Trailing Stop: ver/ajustar tipo
        # ==============================
        @self.dp.message(Command("trailing"))
        async def handle_trailing_cmd(msg: Message):
            """Realiza la operación handle trailing cmd."""
            txt, kb, _ = await self._get_trailing_settings_content()
            await msg.answer(txt, reply_markup=kb)

        @self.dp.callback_query(F.data.startswith("TRAILTYPE:"))
        async def handle_trailing_type(call: CallbackQuery):
            """Realiza la operación handle trailing tipo."""
            try:
                ttype = call.data.split(":", 1)[1].lower()
            except Exception:
                return await call.answer("Formato inválido", show_alert=True)
            if ttype not in ("percent", "chandelier"):
                return await call.answer("Tipo inválido", show_alert=True)
            if not self.set_trailing_type:
                return await call.answer("Acción no disponible", show_alert=True)
            # Aplicar cambio
            with contextlib.suppress(Exception):
                await self.set_trailing_type(ttype)
            # Refrescar ajustes utilizando helper compartido
            txt, kb, settings = await self._get_trailing_settings_content()
            ttype_cur = str((settings or {}).get("trailing_type", ttype)).lower()
            try:
                if call.message:
                    await call.message.edit_text(txt, reply_markup=kb)
            except Exception:
                pass
            await call.answer(f"Trailing: {ttype_cur}")

        @self.dp.callback_query(F.data.startswith("TPADJ:"))
        async def handle_tpadj(call: CallbackQuery):
            # Formato: TPADJ:param:delta
            """Realiza la operación handle tpadj."""
            try:
                _, param, delta_s = call.data.split(":", 2)
            except Exception:
                return await call.answer("Formato inválido", show_alert=True)
            # Leer ajustes actuales
            s = {}
            if self.get_current_settings:
                with contextlib.suppress(Exception):
                    s = await self.get_current_settings()
            # Mapa setters
            setters = {
                "tp1_pct": self.set_tp1_pct,
                "tp2_pct": self.set_tp2_pct,
                "tp1_frac": self.set_tp1_frac,
                "tp2_frac": self.set_tp2_frac,
                "trail_pct": self.set_trail_pct,
                "chand_k": self.set_chandelier_k,
                "chand_p": self.set_chandelier_period,
                # nuevos parámetros interactivos
                "ema_init": self.set_tsl_init_pct,
                "ema_pre": self.set_tsl_pre_tp1_pct,
                "clamp_pre": self.set_entry_clamp_pct,
                "be_off": self.set_be_offset_pct,
            }
            if param not in setters or not setters[param]:
                return await call.answer("Acción no disponible", show_alert=True)
            # Valor actual
            cur_val = None
            if param == "tp1_pct":
                cur_val = float((s or {}).get("tp1_pct", 0.02))
            elif param == "tp2_pct":
                cur_val = float((s or {}).get("tp2_pct", 0.05))
            elif param == "tp1_frac":
                cur_val = float((s or {}).get("tp1_frac", 0.5))
            elif param == "tp2_frac":
                cur_val = float((s or {}).get("tp2_frac", 0.25))
            elif param == "trail_pct":
                cur_val = float((s or {}).get("trail_pct", 0.015))
            elif param == "chand_k":
                cur_val = float((s or {}).get("chandelier_k", 3.0))
            elif param == "chand_p":
                cur_val = int((s or {}).get("chandelier_period", 14))
            elif param == "ema_init":
                cur_val = float((s or {}).get("ema55_trail_init_pct", 0.015))
            elif param == "ema_pre":
                cur_val = float((s or {}).get("ema55_trail_pre_tp1_pct", 0.005))
            elif param == "clamp_pre":
                cur_val = float((s or {}).get("entry_clamp_pre_tp1_pct", 0.0005))
            elif param == "be_off":
                cur_val = float((s or {}).get("be_offset_pct", 0.002))
            # Delta
            try:
                if param == "chand_p":
                    delta = int(float(delta_s))
                else:
                    delta = float(delta_s)
            except Exception:
                delta = 0
            new_val = (cur_val + delta) if (cur_val is not None) else delta
            # Aplicar
            try:
                await setters[param](new_val)
            except Exception:
                return await call.answer("No se pudo aplicar", show_alert=True)
            txt, kb, settings = await self._get_trailing_settings_content()
            ttype_cur = str((settings or {}).get("trailing_type", "percent")).lower()
            try:
                if call.message:
                    await call.message.edit_text(txt, reply_markup=kb)
            except Exception:
                pass
            await call.answer("Actualizado")

        # Comandos para ajustar TSL/BE en caliente
        @self.dp.message(Command("tsl_init"))
        async def handle_tsl_init_cmd(msg: Message):
            if not self.set_tsl_init_pct:
                return await msg.answer("Acción no disponible")
            parts = (msg.text or "").split()
            if len(parts) < 2:
                return await msg.answer("Uso: /tsl_init 0.015  (1.5%)")
            val_s = parts[1].strip()
            try:
                if val_s.endswith("%"):
                    v = float(val_s[:-1]) / 100.0
                else:
                    v = float(val_s)
            except Exception:
                return await msg.answer("Valor inválido")
            try:
                v = await self.set_tsl_init_pct(v)
            except Exception:
                return await msg.answer("No se pudo aplicar")
            await msg.answer(f"TSL inicial (EMA55): {v * 100:.3f}%")

        @self.dp.message(Command("tsl_pre"))
        async def handle_tsl_pre_cmd(msg: Message):
            if not self.set_tsl_pre_tp1_pct:
                return await msg.answer("Acción no disponible")
            parts = (msg.text or "").split()
            if len(parts) < 2:
                return await msg.answer("Uso: /tsl_pre 0.005  (0.5%)")
            val_s = parts[1].strip()
            try:
                if val_s.endswith("%"):
                    v = float(val_s[:-1]) / 100.0
                else:
                    v = float(val_s)
            except Exception:
                return await msg.answer("Valor inválido")
            try:
                v = await self.set_tsl_pre_tp1_pct(v)
            except Exception:
                return await msg.answer("No se pudo aplicar")
            await msg.answer(f"TSL pre-TP1 (EMA55): {v * 100:.3f}%")

        @self.dp.message(Command("tsl_clamp"))
        async def handle_tsl_clamp_cmd(msg: Message):
            if not self.set_entry_clamp_pct:
                return await msg.answer("Acción no disponible")
            parts = (msg.text or "").split()
            if len(parts) < 2:
                return await msg.answer("Uso: /tsl_clamp 0.0005  (0.05%)")
            val_s = parts[1].strip()
            try:
                if val_s.endswith("%"):
                    v = float(val_s[:-1]) / 100.0
                else:
                    v = float(val_s)
            except Exception:
                return await msg.answer("Valor inválido")
            try:
                v = await self.set_entry_clamp_pct(v)
            except Exception:
                return await msg.answer("No se pudo aplicar")
            await msg.answer(f"Clamp pre-TP1 (vs entrada): {v * 100:.4f}%")

        @self.dp.message(Command("be_offset"))
        async def handle_be_offset_cmd(msg: Message):
            if not self.set_be_offset_pct:
                return await msg.answer("Acción no disponible")
            parts = (msg.text or "").split()
            if len(parts) < 2:
                return await msg.answer("Uso: /be_offset 0.002  (0.2%)")
            val_s = parts[1].strip()
            try:
                if val_s.endswith("%"):
                    v = float(val_s[:-1]) / 100.0
                else:
                    v = float(val_s)
            except Exception:
                return await msg.answer("Valor inválido")
            try:
                v = await self.set_be_offset_pct(v)
            except Exception:
                return await msg.answer("No se pudo aplicar")
            await msg.answer(f"Break Even offset: {v * 100:.3f}%")

        @self.dp.callback_query(F.data.startswith("LEV:"))
        async def handle_lev_select(call: CallbackQuery):
            """Realiza la operación handle lev select."""
            try:
                lev = int(call.data.split(":", 1)[1])
            except Exception:
                return await call.answer("Formato inválido", show_alert=True)
            if self.set_market_and_leverage:
                with contextlib.suppress(Exception):
                    await self.set_market_and_leverage("linear", lev)
            # Volver a teclado de modo con mercado FUTUROS
            cur = str(self.user_modes.get(call.message.chat.id if call.message else call.from_user.id, "BUY")).upper()
            try:
                if call.message:
                    await call.message.edit_text(
                        f"Apalancamiento establecido: {lev}x. Selecciona el modo de operación (actual: {cur}).",
                        reply_markup=self._build_mode_kb(cur, "linear"))
            except Exception:
                pass
            await call.answer(f"Apalancamiento: {lev}x")

        @self.dp.message(F.text == "⚙️ Ajustes")
        async def handle_settings(msg: Message):
            """Realiza la operación handle settings."""
            text, kb, _, _ = await self._get_settings_overview()
            await msg.answer(text, reply_markup=kb)

        @self.dp.callback_query(F.data == "CFG:TRAIL")
        async def handle_cfg_trail(call: CallbackQuery):
            # Mostrar la misma tarjeta de Trailing/TPs que /trailing pero desde Ajustes
            """Realiza la operación handle cfg trailing."""
            txt, kb, _ = await self._get_trailing_settings_content()
            try:
                if call.message:
                    await call.message.edit_text(txt, reply_markup=kb)
            except Exception:
                pass
            await call.answer("Trailing/TPs")

        @self.dp.callback_query(F.data.startswith("PCT:"))
        async def handle_pct_select(call: CallbackQuery):
            """Realiza la operación handle porcentaje select."""
            try:
                pct = float(call.data.split(":", 1)[1])
            except Exception:
                return await call.answer("Formato inválido", show_alert=True)
            if self.set_order_pct:
                with contextlib.suppress(Exception):
                    pct = await self.set_order_pct(pct)
            text, kb, settings, _ = await self._get_settings_overview()
            pct_effective = float(settings.get("order_pct", pct))
            try:
                if call.message:
                    await call.message.edit_text(text, reply_markup=kb)
            except Exception:
                pass
            await call.answer(f"Porcentaje por operación: {int(pct_effective * 100)}%")

        @self.dp.callback_query(F.data == "EXEC:TOGGLE")
        async def handle_exec_toggle(call: CallbackQuery):
            # Leer estado actual y alternar
            """Realiza la operación handle exec toggle."""
            cur_exec = False
            if self.get_current_settings:
                with contextlib.suppress(Exception):
                    s = await self.get_current_settings()
                    cur_exec = bool((s or {}).get("execute_orders", False))
            new_exec = not cur_exec
            # Aplicar si existe callback
            ok = new_exec
            if self.set_execute_orders:
                try:
                    ok = await self.set_execute_orders(new_exec)
                except Exception:
                    ok = cur_exec
            text, kb, settings, _ = await self._get_settings_overview()
            exec_on = bool(settings.get("execute_orders", ok))
            try:
                if call.message:
                    await call.message.edit_text(text, reply_markup=kb)
            except Exception:
                pass
            # Mensaje contextual: si se intentó activar pero no se pudo (sin claves), mostrar alerta
            if new_exec and not exec_on:
                await call.answer("No se puede activar la ejecución real: configure sus credenciales API.",
                                  show_alert=True)
            else:
                await call.answer("Ejecución real " + ("ACTIVADA" if exec_on else "DESACTIVADA"))

        @self.dp.callback_query(F.data == "MARGIN:TOGGLE")
        async def handle_margin_toggle(call: CallbackQuery):
            # Leer estado y alternar entre isolated/cross
            """Realiza la operación handle margin toggle."""
            cur_mode = "isolated"
            mkt = "spot"
            if self.get_current_settings:
                with contextlib.suppress(Exception):
                    s = await self.get_current_settings()
                    cur_mode = str((s or {}).get("futures_margin_mode", "isolated"))
                    mkt = str((s or {}).get("market", "spot"))
            if mkt != "linear":
                return await call.answer("Disponible solo en Futuros", show_alert=True)
            new_mode = "cross" if cur_mode == "isolated" else "isolated"
            ok_mode = new_mode
            if self.set_margin_mode:
                with contextlib.suppress(Exception):
                    ok_mode = await self.set_margin_mode(new_mode)
            text, kb, settings, _ = await self._get_settings_overview()
            mmode = str(settings.get("futures_margin_mode", ok_mode))
            try:
                if call.message:
                    await call.message.edit_text(text, reply_markup=kb)
            except Exception:
                pass
            await call.answer(f"Margen: {mmode.upper()}")

        # ==============================
        # Preferencia: Condiciones de mercado ON/OFF
        # ==============================
        @self.dp.message(F.text == "📈 Condiciones")
        async def handle_mc_pref(msg: Message):
            """Realiza la operación handle mc pref."""
            chat_id = msg.chat.id
            enabled = bool(self.user_market_updates_enabled.get(chat_id, False))
            status = "ACTIVADAS ✅" if enabled else "DESACTIVADAS ⛔️"
            await msg.answer(
                f"Notificaciones de condiciones de mercado: {status}\n"
                f"Se envían en cada cierre de vela de tus planes activos.",
                reply_markup=self._build_mc_toggle_kb(chat_id),
            )

        @self.dp.callback_query(F.data == "MC:TOGGLE")
        async def handle_mc_toggle(call: CallbackQuery):
            """Realiza la operación handle mc toggle."""
            chat_id = call.message.chat.id if call.message else call.from_user.id
            cur = bool(self.user_market_updates_enabled.get(chat_id, True))
            new_val = not cur
            self.user_market_updates_enabled[chat_id] = new_val
            status = "ACTIVADAS ✅" if new_val else "DESACTIVADAS ⛔️"
            try:
                if call.message:
                    await call.message.edit_text(
                        f"Notificaciones de condiciones de mercado: {status}\n"
                        f"Se envían en cada cierre de vela de tus planes activos.",
                        reply_markup=self._build_mc_toggle_kb(chat_id),
                    )
            except Exception:
                pass
            await call.answer("Preferencia actualizada")

        @self.dp.message(F.text == "📂 Trades")
        async def handle_open_positions(msg: Message):
            """Responde con el listado de posiciones/órdenes abiertas.
            - Linear (Futuros): consulta Bybit en vivo si la ejecución está habilitada y ofrece cierre por símbolo.
            - Spot: muestra órdenes abiertas y holdings relevantes (base coin) por símbolo.
            - Fallback: muestra posiciones locales del PositionManager.
            """
            # Leer ajustes actuales
            market = 'spot'
            exec_enabled = False
            settings = {}
            if self.get_current_settings:
                try:
                    settings = await self.get_current_settings() or {}
                    market = str(settings.get('market', 'spot')).lower()
                    exec_enabled = bool(settings.get('execute_orders'))
                except Exception:
                    market = 'spot'
                    exec_enabled = False

            # 1) Futuros (linear) con ejecución real: intentar consulta en vivo SIEMPRE que la ejecución esté activa
            # (independientemente del mercado configurado), para incluir posiciones abiertas manualmente.
            if exec_enabled and callable(getattr(self, 'get_live_trades', None)):
                try:
                    text = await self.get_live_trades()
                except Exception as e:
                    text = f"No se pudieron obtener posiciones en vivo: {html.escape(str(e))}"
                # Construir teclado: botones de cierre por símbolo (Bybit) y, solo para posiciones
                # gestionadas por el bot (PM del usuario), botones de Trade Card y Gráfica.
                kb = None
                try:
                    rows = []
                    # 1) Botones de cierre por símbolo (Bybit en vivo)
                    if callable(getattr(self, 'list_live_linear_positions', None)) and callable(
                            getattr(self, 'bybit_close_symbol', None)):
                        try:
                            pairs = await self.list_live_linear_positions()
                        except Exception:
                            pairs = []
                        if pairs:
                            syms_added = set()
                            for sym, side in pairs:
                                if sym in syms_added:
                                    continue
                                syms_added.add(sym)
                                rows.append(
                                    [InlineKeyboardButton(text=f"❌ Cerrar {sym}", callback_data=f"pos:bybitcls:{sym}")])
                            # Botón global de cierre
                            rows.append(
                                [InlineKeyboardButton(text="❌ Cerrar TODO (Bybit)", callback_data="pos:bybitall:cfm")])
                    # 2) Botones de Trade Card y Chart SOLO para posiciones abiertas por el bot (PM del usuario)
                    try:
                        chat_id = msg.chat.id
                    except Exception:
                        chat_id = None
                    if chat_id is not None and callable(getattr(self, 'get_open_positions', None)):
                        try:
                            pos_list = self.get_open_positions(chat_id)
                        except Exception:
                            pos_list = []
                        for p in pos_list or []:
                            try:
                                # Filtrar solo posiciones realmente abiertas
                                is_open = getattr(p, 'open', True) if hasattr(p, 'open') else bool(
                                    (p or {}).get('open', True))
                                if not is_open:
                                    continue
                                # Extraer symbol y TF (interval) desde meta
                                sym = getattr(p, 'symbol', None) or (p.get('symbol') if isinstance(p, dict) else None)
                                if not sym:
                                    continue
                                meta = getattr(p, 'meta', None) if hasattr(p, 'meta') else (
                                    p.get('meta') if isinstance(p, dict) else None)
                                tf = None
                                if isinstance(meta, dict):
                                    tf = meta.get('interval') or None
                                # Fila con botones de Card y Chart
                                label_tf = f" · {tf}" if tf else ""
                                rows.append([
                                    InlineKeyboardButton(text=f"🖼 {sym}{label_tf}",
                                                         callback_data=f"pos:card:{sym}:{tf or 'ALL'}"),
                                    InlineKeyboardButton(text=f"📈 {sym}{label_tf}",
                                                         callback_data=f"pos:chart:{sym}:{tf or 'ALL'}"),
                                ])
                            except Exception:
                                continue
                    # 3) Botón de retorno al menú
                    rows.append([InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")])
                    kb = InlineKeyboardMarkup(inline_keyboard=rows) if rows else None
                except Exception:
                    kb = None
                if kb is None:
                    kb = InlineKeyboardMarkup(
                        inline_keyboard=[[InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")]])
                return await msg.answer(text, reply_markup=kb)

            # 2) Spot con ejecución real: mostrar órdenes abiertas + holdings
            if market == 'spot' and exec_enabled and callable(getattr(self, 'get_spot_trades', None)):
                try:
                    text = await self.get_spot_trades()
                except Exception as e:
                    text = f"No se pudieron obtener órdenes/balances Spot: {html.escape(str(e))}"
                return await msg.answer(text, reply_markup=InlineKeyboardMarkup(
                    inline_keyboard=[[InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")]]))

            # 3) Fallback: usar posiciones locales del PositionManager
            if not self.get_open_positions:
                await msg.answer("No hay soporte para listar posiciones en este bot.")
                return
            try:
                positions = self.get_open_positions(msg.chat.id)
            except Exception as e:
                await msg.answer(f"Error obteniendo posiciones: {e}")
                return
            # Obtener snapshot de indicadores/precios en el momento de la solicitud
            snapshot = None
            if self.get_indicators:
                try:
                    snapshot = self.get_indicators() or None
                except Exception:
                    snapshot = None

            # Si la ejecución real NO está activa, refrescar el precio Mark vía REST por símbolo
            # para que el apartado "Trades" muestre un precio dinámico (útil para backtesting),
            # aun cuando no haya WS/ticker activo.
            try:
                if not exec_enabled and callable(getattr(self, "_get_last_price", None)) and positions:
                    # Construir mapping de TFs por símbolo presentes en las posiciones
                    tfs_by_sym: Dict[str, Set[str]] = {}
                    for _p in positions:
                        try:
                            if not (getattr(_p, 'open', True) if hasattr(_p, 'open') else (
                                    _p.get('open', True) if isinstance(_p, dict) else True)):
                                continue
                            _sym = (getattr(_p, 'symbol', None) or (_p.get('symbol') if isinstance(_p, dict) else None))
                            if not _sym:
                                continue
                            _sym = str(_sym).upper()
                            if hasattr(_p, 'meta'):
                                _meta = getattr(_p, 'meta') or {}
                            elif isinstance(_p, dict):
                                _meta = _p.get('meta') or {}
                            else:
                                _meta = {}
                            _tf = str(_meta.get('interval') or '').strip() or None
                            if _tf:
                                tfs_by_sym.setdefault(_sym, set()).add(_tf)
                            else:
                                # marcar ausencia de TF específica
                                tfs_by_sym.setdefault(_sym, set())
                        except Exception:
                            continue
                    # Asegurar snapshot dict
                    if snapshot is None:
                        snapshot = {}
                    for _sym, _tfs in tfs_by_sym.items():
                        try:
                            _price = await self._get_last_price(_sym)
                        except Exception:
                            _price = None
                        if _price is None:
                            continue
                        bucket = snapshot.setdefault(_sym, {})
                        # Si hay TFs conocidas para el símbolo, escribir en esas claves; si no, usar clave 'LAST'
                        if _tfs:
                            for _tf in _tfs:
                                slot = bucket.setdefault(_tf, {})
                                try:
                                    slot['price'] = float(_price)
                                except Exception:
                                    slot['price'] = _price
                        else:
                            slot = bucket.setdefault('LAST', {})
                            try:
                                slot['price'] = float(_price)
                            except Exception:
                                slot['price'] = _price
            except Exception:
                # Fallo silencioso: si no podemos refrescar precios, seguimos con snapshot original
                pass

            def _build_positions_kb(pos_list: List[Any]) -> Optional[InlineKeyboardMarkup]:
                """Helper para construir posiciones teclado."""
                try:
                    if not pos_list:
                        return None
                    btns = []
                    for p in pos_list:
                        try:
                            if getattr(p, 'open', False) is False:
                                continue
                        except Exception:
                            if isinstance(p, dict) and not p.get('open', True):
                                continue
                        if hasattr(p, 'meta'):
                            meta = getattr(p, 'meta') or {}
                        elif isinstance(p, dict):
                            meta = p.get('meta') or {}
                        else:
                            meta = {}
                        sym = getattr(p, 'symbol', None) or (p.get('symbol') if isinstance(p, dict) else None) or '?'
                        tf = meta.get('interval') if isinstance(meta, dict) else None
                        # Fila con botones: Card, Gráfica y (si exec habilitada) Cerrar local
                        row: List[InlineKeyboardButton] = []
                        row.append(InlineKeyboardButton(text=f"🖼 {sym}{' · ' + tf if tf else ''}",
                                                        callback_data=f"pos:card:{sym}:{tf or 'ALL'}"))
                        row.append(InlineKeyboardButton(text=f"📈 {sym}{' · ' + tf if tf else ''}",
                                                        callback_data=f"pos:chart:{sym}:{tf or 'ALL'}"))
                        if exec_enabled:
                            row.append(InlineKeyboardButton(text=f"❌ Cerrar {sym}{' · ' + tf if tf else ''}",
                                                            callback_data=f"pos:close:{sym}:{tf or 'ALL'}"))
                        btns.append(row)
                    btns.append([InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")])
                    return InlineKeyboardMarkup(inline_keyboard=btns)
                except Exception:
                    return None

            text = self.fmt_positions(positions, indicators=snapshot)
            kb = _build_positions_kb(positions)
            if kb:
                return await msg.answer(text, reply_markup=kb)
            else:
                return await msg.answer(text, reply_markup=InlineKeyboardMarkup(
                    inline_keyboard=[[InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")]]))

        @self.dp.callback_query(F.data.startswith("pos:close:"))
        async def handle_pos_close(call: CallbackQuery):
            """Realiza la operación handle pos cerrar."""
            try:
                _, _, sym, tf = call.data.split(":", 3)
            except Exception:
                await call.answer("Dato inválido", show_alert=True)
                return
            chat_id = call.message.chat.id if call.message else call.from_user.id
            # Pedir confirmación
            confirm_kb = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="✅ Confirmar cierre a MARKET", callback_data=f"pos:confirm:{sym}:{tf}"),
                 InlineKeyboardButton(text="⬅️ Cancelar", callback_data="back:main")]])
            try:
                if call.message:
                    await call.message.edit_text(f"Vas a cerrar a MARKET la posición en {sym} (TF={tf}). ¿Confirmas?",
                                                 reply_markup=confirm_kb)
            except Exception:
                pass
            await call.answer()

        @self.dp.callback_query(F.data.startswith("pos:confirm:"))
        async def handle_pos_confirm(call: CallbackQuery):
            """Realiza la operación handle pos confirm."""
            if not self.close_user_position:
                await call.answer("Cierre no disponible", show_alert=True)
                return
            try:
                _, _, sym, tf = call.data.split(":", 3)
            except Exception:
                await call.answer("Dato inválido", show_alert=True)
                return
            chat_id = call.message.chat.id if call.message else call.from_user.id
            # Obtener último precio como referencia de salida
            exit_price = None
            if hasattr(self, "_get_last_price") and callable(getattr(self, "_get_last_price")):
                try:
                    exit_price = await getattr(self, "_get_last_price")(sym)
                except Exception:
                    exit_price = None
            if exit_price is None:
                # Fallback a 0 (PM calculará PnL con 0→desaconsejado) pero mejor alertar y abortar
                await call.answer("No se pudo obtener precio actual", show_alert=True)
                return
            closed_at = int(time.time())
            try:
                ev = await self.close_user_position(chat_id, sym, tf if tf != 'ALL' else tf, float(exit_price),
                                                    int(closed_at))
            except Exception as e:
                await call.answer(f"Error cerrando: {e}", show_alert=True)
                return
            # Renderizar y enviar
            try:
                msg = self.fmt_close(ev)
            except Exception:
                msg = str(ev)
            try:
                if call.message:
                    await call.message.edit_text("Cierre ejecutado. Detalles enviados.")
            except Exception:
                pass
            # Enviar como foto con el mismo mensaje como caption (en hilo si aplica)
            try:
                meta = ev.get('meta') or {}
            except Exception:
                meta = {}
            op_id = meta.get('entry_at')
            tf_eff = meta.get('interval') or tf
            thread_key = None
            if op_id is not None:
                thread_key = f"TRADE:{sym}:{tf_eff}:{op_id}"
            if hasattr(self, 'create_and_send_close_album'):
                with contextlib.suppress(Exception):
                    await self.create_and_send_close_album(chat_id, ev, thread_key, caption=msg)
            elif hasattr(self, 'create_and_send_trade_card'):
                with contextlib.suppress(Exception):
                    await self.create_and_send_trade_card(chat_id, ev, thread_key, caption=msg)
            else:
                # Fallback: enviar texto
                if hasattr(self, 'send_to_chat_thread') and thread_key:
                    await self.send_to_chat_thread(chat_id, thread_key, msg)
                else:
                    await self.send_to_chat(chat_id, msg)
            with contextlib.suppress(Exception):
                self.record_trade(chat_id, ev)
            await call.answer("Cerrado")

        @self.dp.callback_query(F.data.startswith("pos:bybitcls:"))
        async def handle_bybit_close_symbol_prompt(call: CallbackQuery):
            """Solicita confirmación antes de cerrar todas las piernas del símbolo en Bybit (linear)."""
            try:
                _, _, sym = call.data.split(":", 2)
            except Exception:
                return await call.answer("Dato inválido", show_alert=True)
            # Teclado de confirmación
            kb = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text=f"✅ Confirmar cierre {sym} a MARKET", callback_data=f"pos:bybitcfm:{sym}")],
                [InlineKeyboardButton(text="⬅️ Cancelar", callback_data="back:main")],
            ])
            try:
                if call.message:
                    await call.message.edit_text(
                        f"Vas a cerrar todas las piernas abiertas en {sym} (Bybit — Linear) a MARKET (reduce-only). ¿Confirmas?",
                        reply_markup=kb,
                    )
            except Exception:
                pass
            await call.answer()

        @self.dp.callback_query(F.data.startswith("pos:bybitcfm:"))
        async def handle_bybit_close_symbol_confirm(call: CallbackQuery):
            """Confirma y ejecuta el cierre a MARKET en Bybit para el símbolo dado."""
            try:
                _, _, sym = call.data.split(":", 2)
            except Exception:
                return await call.answer("Dato inválido", show_alert=True)
            if not callable(getattr(self, 'bybit_close_symbol', None)):
                return await call.answer("No disponible en esta versión", show_alert=True)
            # Ejecutar y responder
            try:
                result_text = await self.bybit_close_symbol(sym)
            except Exception as e:
                result_text = f"Error: {html.escape(str(e))}"
            try:
                if call.message:
                    await call.message.edit_text(result_text, reply_markup=InlineKeyboardMarkup(
                        inline_keyboard=[[InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")]]))
            except Exception:
                with contextlib.suppress(Exception):
                    await call.message.answer(result_text)
            await call.answer()

        @self.dp.message(Command("closeall", "cerrartodo"))
        async def handle_close_all_cmd(msg: Message):
            """Comando para cerrar todas las posiciones abiertas en Bybit (Linear)."""
            if not callable(getattr(self, 'bybit_close_all', None)):
                return await msg.answer("No disponible en esta versión o ejecución deshabilitada.")
            kb = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="✅ Confirmar CERRAR TODO a MARKET", callback_data="pos:bybitall:cfm")],
                [InlineKeyboardButton(text="⬅️ Cancelar", callback_data="back:main")],
            ])
            await msg.answer(
                "Vas a cerrar TODAS las posiciones abiertas (Bybit — Linear) a MARKET (reduce-only). ¿Confirmas?",
                reply_markup=kb,
            )

        @self.dp.callback_query(F.data == "pos:bybitall:cfm")
        async def handle_close_all_confirm(call: CallbackQuery):
            if not callable(getattr(self, 'bybit_close_all', None)):
                return await call.answer("No disponible en esta versión", show_alert=True)
            try:
                text = await self.bybit_close_all()
            except Exception as e:
                text = f"Error: {html.escape(str(e))}"
            try:
                if call.message:
                    await call.message.edit_text(text, reply_markup=InlineKeyboardMarkup(
                        inline_keyboard=[[InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")]]
                    ))
            except Exception:
                with contextlib.suppress(Exception):
                    await call.message.answer(text)
            await call.answer()

        @self.dp.callback_query(F.data.startswith("pos:card:"))
        async def handle_pos_card(call: CallbackQuery):
            """Genera y envía la trade card de una posición ABIERTA seleccionada."""
            try:
                _, _, sym, tf = call.data.split(":", 3)
            except Exception:
                return await call.answer("Dato inválido", show_alert=True)
            chat_id = call.message.chat.id if call.message else call.from_user.id
            # Obtener lista de posiciones abiertas y localizar la solicitada
            if not self.get_open_positions:
                return await call.answer("No disponible.")
            try:
                positions = self.get_open_positions(chat_id) or []
            except Exception as e:
                return await call.answer(f"Error: {e}", show_alert=True)
            target = None
            interval = tf if tf else 'ALL'
            for p in positions:
                try:
                    if hasattr(p, 'open') and not getattr(p, 'open'):
                        continue
                except Exception:
                    if isinstance(p, dict) and not p.get('open', True):
                        continue
                try:
                    psym = getattr(p, 'symbol', None) or (p.get('symbol') if isinstance(p, dict) else None)
                except Exception:
                    psym = None
                meta = getattr(p, 'meta', None) if hasattr(p, 'meta') else (
                    p.get('meta') if isinstance(p, dict) else None)
                iv = (meta or {}).get('interval') if isinstance(meta, dict) else None
                if str(psym).upper() == str(sym).upper() and str(iv or 'ALL') == str(interval or 'ALL'):
                    target = p
                    break
            if not target:
                return await call.answer("Posición no encontrada", show_alert=True)
            # Precio actual
            last_price = None
            if hasattr(self, "_get_last_price") and callable(getattr(self, "_get_last_price")):
                with contextlib.suppress(Exception):
                    last_price = await getattr(self, "_get_last_price")(sym)
            if last_price is None:
                return await call.answer("No se pudo obtener precio actual", show_alert=True)
            # Construir evento fake de cierre para renderizar la card
            try:
                meta = getattr(target, 'meta', None) if hasattr(target, 'meta') else (
                    target.get('meta') if isinstance(target, dict) else {})
                entry = None
                with contextlib.suppress(Exception):
                    entry = float((meta or {}).get('entry'))
                side = getattr(target, 'side', None) if hasattr(target, 'side') else (
                    target.get('side') if isinstance(target, dict) else None)
                ev = {
                    'symbol': str(sym),
                    'type': 'CLOSE',
                    'side': side or 'long',
                    'entry': entry,
                    'exit': float(last_price),
                    'pnl': 0.0,
                    'pnl_net': 0.0,
                    'outcome': 'POS',
                    'meta': dict(meta or {}),
                }
                # Asegurar timestamps para duración
                m = ev['meta']
                now_ts = int(time.time())
                if m.get('entry_at') is None:
                    # intentar inferir de creación si existiera
                    m['entry_at'] = now_ts
                m['exit_at'] = now_ts
                if m.get('interval') is None:
                    m['interval'] = interval or 'ALL'
                # Construir thread_key (por operación si hay entry_at)
                op_id = m.get('entry_at')
                thread_key = f"TRADE:{sym}:{m.get('interval') or 'ALL'}:{op_id}" if op_id is not None else None
                # Enviar card
                await self.create_and_send_trade_card(chat_id, ev, thread_key)
                await call.answer("Tarjeta enviada ✅")
            except Exception as e:
                with contextlib.suppress(Exception):
                    await call.answer(f"Error generando tarjeta: {e}", show_alert=True)

        @self.dp.callback_query(F.data.startswith("pos:chart:"))
        async def handle_pos_chart(call: CallbackQuery):
            """Genera y envía la gráfica de velas (con TP1, TP2 y TSL) de una posición ABIERTA seleccionada."""
            try:
                _, _, sym, tf = call.data.split(":", 3)
            except Exception:
                return await call.answer("Dato inválido", show_alert=True)
            chat_id = call.message.chat.id if call.message else call.from_user.id
            if not self.get_open_positions:
                return await call.answer("No disponible.")
            try:
                positions = self.get_open_positions(chat_id) or []
            except Exception as e:
                return await call.answer(f"Error: {e}", show_alert=True)
            target = None
            interval = tf if tf else 'ALL'
            for p in positions:
                try:
                    if hasattr(p, 'open') and not getattr(p, 'open'):
                        continue
                except Exception:
                    if isinstance(p, dict) and not p.get('open', True):
                        continue
                try:
                    psym = getattr(p, 'symbol', None) or (p.get('symbol') if isinstance(p, dict) else None)
                except Exception:
                    psym = None
                meta = getattr(p, 'meta', None) if hasattr(p, 'meta') else (
                    p.get('meta') if isinstance(p, dict) else None)
                iv = (meta or {}).get('interval') if isinstance(meta, dict) else None
                if str(psym).upper() == str(sym).upper() and str(iv or 'ALL') == str(interval or 'ALL'):
                    target = p
                    break
            if not target:
                return await call.answer("Posición no encontrada", show_alert=True)
            try:
                meta = getattr(target, 'meta', None) if hasattr(target, 'meta') else (
                    target.get('meta') if isinstance(target, dict) else {})
                side = getattr(target, 'side', None) if hasattr(target, 'side') else (
                    target.get('side') if isinstance(target, dict) else None)
                # Asegurar interval y category por si faltan
                m = dict(meta or {})
                if m.get('interval') is None:
                    m['interval'] = interval or 'ALL'
                # Marcar que esta gráfica fue solicitada bajo demanda (para mostrar min/max)
                try:
                    m['_chart_on_demand'] = True
                except Exception:
                    pass
                # Construir clave de hilo
                op_id = m.get('entry_at')
                thread_key = f"TRADE:{sym}:{m.get('interval') or 'ALL'}:{op_id}" if op_id is not None else None
                ev = {
                    'symbol': str(sym),
                    'side': side or 'long',
                    'meta': m,
                }
                await self.create_and_send_candle_chart(chat_id, ev, thread_key)
                await call.answer("Gráfica enviada ✅")
            except Exception as e:
                with contextlib.suppress(Exception):
                    await call.answer(f"Error generando gráfica: {e}", show_alert=True)

        @self.dp.message(F.text == "📊 Stats")
        async def handle_stats_button(msg: Message):
            """Responde con estadísticas TP/SL por símbolo."""
            if not self.get_stats:
                await msg.answer("No hay soporte para estadísticas en este bot.")
                return
            try:
                stats = self.get_stats(msg.chat.id)
            except Exception as e:
                await msg.answer(f"Error obteniendo estadísticas: {e}")
                return
            await msg.answer(self.fmt_stats(stats))

        @self.dp.message(F.text == "🕘 Hist")
        async def handle_history(msg: Message):
            """Realiza la operación handle historial."""
            chat_id = msg.chat.id
            text, kb = self._render_history_page(chat_id, page=1, per_page=5)
            await msg.answer(text, reply_markup=kb)

        @self.dp.callback_query(F.data.startswith("hist:"))
        async def handle_history_page(call: CallbackQuery):
            """Realiza la operación handle historial page."""
            try:
                _, page_str = call.data.split(":", 1)
                page = int(page_str)
            except Exception:
                page = 1
            chat_id = call.message.chat.id if call.message else call.from_user.id
            text, kb = self._render_history_page(chat_id, page=page, per_page=5)
            try:
                if call.message:
                    await call.message.edit_text(text, reply_markup=kb)
            except Exception:
                pass
            await call.answer()

        @self.dp.message(F.text == "/stats")
        async def handle_stats_command(msg: Message):
            """Realiza la operación handle estadísticas command."""
            if not self.get_stats:
                await msg.answer("No hay soporte para estadísticas en este bot.")
                return
            try:
                stats = self.get_stats(msg.chat.id)
            except Exception as e:
                await msg.answer(f"Error obteniendo estadísticas: {e}")
                return
            await msg.answer(self.fmt_stats(stats))

        @self.dp.message(Command("trades"))
        async def handle_trades_cmd(msg: Message):
            text_raw = (msg.text or '').strip()
            parts = text_raw.split()
            arg = parts[1].lower() if len(parts) > 1 else ''
            # Acepta sinónimos comunes
            if arg in {"futures", "future", "futuros", "fut", "linear"}:
                cat = "linear"
            elif arg in {"spot"}:
                cat = "spot"
            else:
                # Si no se especifica, usar el market actual si existe, o por defecto linear
                if callable(getattr(self, 'get_current_settings', None)):
                    try:
                        cfg = await self.get_current_settings()
                        mk = (cfg or {}).get('market')
                        cat = 'linear' if str(mk).lower() == 'linear' else 'spot'
                    except Exception:
                        cat = 'linear'
                else:
                    cat = 'linear'

            getter = getattr(self, 'get_last_fills', None)
            if not callable(getter):
                await msg.answer("Este bot no tiene habilitada la consulta de trades.")
                return

            try:
                out = await getter(cat, 100)
            except Exception as e:
                out = f"Error: {html.escape(str(e))}"
            # Si el mensaje es muy largo para Telegram, enviarlo como archivo de texto
            try:
                if isinstance(out, str) and len(out) > 3500:
                    fname = f"trades_{cat}_" + time.strftime('%Y%m%d_%H%M%S', time.gmtime()) + ".txt"
                    doc = BufferedInputFile(out.encode('utf-8'), filename=fname)
                    caption = "Últimos 100 trades — " + ("Futuros" if cat == "linear" else "Spot")
                    await msg.answer_document(doc, caption=caption)
                else:
                    await msg.answer(out, disable_web_page_preview=True)
            except Exception:
                # Fallback por si falla el envío de documento
                await msg.answer(out, disable_web_page_preview=True)

        # --- Wallet UNIFIED: listar y vender a mercado (Spot) ---
        @self.dp.message(Command("wallet"))
        async def handle_wallet(msg: Message):
            async def _render_wallet():
                ov = await self._fetch_wallet_overview()
                total = float(ov.get("total") or 0.0)
                avail_tot = float(ov.get("available") or 0.0)
                # Leer settings para saber si está activo el capital ficticio
                settings = await self._fetch_current_settings()
                exec_on = bool(settings.get("execute_orders", False))
                is_fake_active = (not exec_on) and bool(settings.get("use_fake_capital_when_dry", True))
                fake_cap_cfg = float(settings.get("fake_capital_usdt", 0.0))
                lines = [
                    "💼 Wallet UNIFIED",
                    f"Total: <b>{_fmt_num(total)}</b> USDT • Disponible: <b>{_fmt_num(avail_tot)}</b> USDT",
                ]
                if is_fake_active:
                    lines.append(f"(Paper) Capital ficticio activo: <b>{_fmt_num(fake_cap_cfg)}</b> USDT")
                lines.extend([
                    "",
                    "Activos con saldo disponible:",
                ])
                items: List[Dict[str, Any]] = []
                getter = getattr(self, "get_unified_balances", None)
                if callable(getter):
                    with contextlib.suppress(Exception):
                        items = await getter()
                if not items:
                    lines.append("— Sin activos con saldo disponible —")
                else:
                    for it in items:
                        try:
                            coin = str(it.get("coin") or "").upper()
                            av = float(it.get("available") or 0.0)
                        except Exception:
                            continue
                        lines.append(f"• {coin}: <b>{_fmt_num(av)}</b>")
                rows: List[List[InlineKeyboardButton]] = []
                n = 0
                for it in items or []:
                    coin = str(it.get("coin") or "").upper()
                    if coin in {"USDT", "USD"}:
                        continue
                    try:
                        av = float(it.get("available") or 0.0)
                    except Exception:
                        av = 0.0
                    if av <= 0:
                        continue
                    qty_s = f"{av:.12g}"
                    rows.append([InlineKeyboardButton(text=f"Vender {coin} a mercado",
                                                      callback_data=f"WALLETSELL:{coin}:{qty_s}")])
                    n += 1
                    if n >= 12:
                        break
                rows.append([
                    InlineKeyboardButton(text="🔄 Refrescar", callback_data="WALLET:REFRESH"),
                    InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main"),
                ])
                kb = InlineKeyboardMarkup(inline_keyboard=rows)
                return "\n".join(lines), kb

            text, kb = await _render_wallet()
            await msg.answer(text, reply_markup=kb)

        @self.dp.callback_query(F.data == "WALLET:REFRESH")
        async def handle_wallet_refresh(call: CallbackQuery):
            async def _render_wallet():
                ov = await self._fetch_wallet_overview()
                total = float(ov.get("total") or 0.0)
                avail_tot = float(ov.get("available") or 0.0)
                # Leer settings para saber si está activo el capital ficticio
                settings = await self._fetch_current_settings()
                exec_on = bool(settings.get("execute_orders", False))
                is_fake_active = (not exec_on) and bool(settings.get("use_fake_capital_when_dry", True))
                fake_cap_cfg = float(settings.get("fake_capital_usdt", 0.0))
                lines = [
                    "💼 Wallet UNIFIED",
                    f"Total: <b>{_fmt_num(total)}</b> USDT • Disponible: <b>{_fmt_num(avail_tot)}</b> USDT",
                ]
                if is_fake_active:
                    lines.append(f"(Paper) Capital ficticio activo: <b>{_fmt_num(fake_cap_cfg)}</b> USDT")
                lines.extend([
                    "",
                    "Activos con saldo disponible:",
                ])
                items: List[Dict[str, Any]] = []
                getter = getattr(self, "get_unified_balances", None)
                if callable(getter):
                    with contextlib.suppress(Exception):
                        items = await getter()
                if not items:
                    lines.append("— Sin activos con saldo disponible —")
                else:
                    for it in items:
                        try:
                            coin = str(it.get("coin") or "").upper()
                            av = float(it.get("available") or 0.0)
                        except Exception:
                            continue
                        lines.append(f"• {coin}: <b>{_fmt_num(av)}</b>")
                rows: List[List[InlineKeyboardButton]] = []
                n = 0
                for it in items or []:
                    coin = str(it.get("coin") or "").upper()
                    if coin in {"USDT", "USD"}:
                        continue
                    try:
                        av = float(it.get("available") or 0.0)
                    except Exception:
                        av = 0.0
                    if av <= 0:
                        continue
                    qty_s = f"{av:.12g}"
                    rows.append([InlineKeyboardButton(text=f"Vender {coin} a mercado",
                                                      callback_data=f"WALLETSELL:{coin}:{qty_s}")])
                    n += 1
                    if n >= 12:
                        break
                rows.append([
                    InlineKeyboardButton(text="🔄 Refrescar", callback_data="WALLET:REFRESH"),
                    InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main"),
                ])
                kb = InlineKeyboardMarkup(inline_keyboard=rows)
                return "\n".join(lines), kb

            text, kb = await _render_wallet()
            try:
                if call.message:
                    await call.message.edit_text(text, reply_markup=kb)
            except Exception:
                pass
            await call.answer()

        @self.dp.callback_query(F.data.startswith("WALLETSELL:"))
        async def handle_wallet_sell_prompt(call: CallbackQuery):
            try:
                _, coin, qty_s = call.data.split(":", 2)
            except Exception:
                return await call.answer("Dato inválido", show_alert=True)
            coin = str(coin or "").upper()
            if coin in {"USDT", "USD"}:
                return await call.answer("No aplica para esta moneda", show_alert=True)
            sym = f"{coin}USDT"
            exec_enabled = False
            with contextlib.suppress(Exception):
                settings = await self._fetch_current_settings()
                exec_enabled = bool(settings.get("execute_orders"))
            warn = "" if exec_enabled else "\n\n⚠️ Ejecución REAL DESACTIVADA: se simulará el envío."
            kb = InlineKeyboardMarkup(inline_keyboard=[
                [
                    InlineKeyboardButton(text="✅ Confirmar venta a MARKET",
                                         callback_data=f"WALLETSELLCONFIRM:{sym}:{qty_s}"),
                    InlineKeyboardButton(text="⬅️ Volver", callback_data="WALLET:REFRESH"),
                ]
            ])
            try:
                if call.message:
                    await call.message.edit_text(
                        f"Vas a vender a mercado en SPOT <b>{qty_s} {coin}</b> en el par <b>{sym}</b>.{warn}",
                        reply_markup=kb
                    )
            except Exception:
                pass
            await call.answer()

        @self.dp.callback_query(F.data.startswith("WALLETSELLCONFIRM:"))
        async def handle_wallet_sell_confirm(call: CallbackQuery):
            if not callable(getattr(self, "spot_sell_base", None)):
                return await call.answer("Venta no disponible", show_alert=True)
            try:
                _, sym, qty_s = call.data.split(":", 2)
                qty = float(qty_s)
            except Exception:
                return await call.answer("Dato inválido", show_alert=True)
            try:
                res = await self.spot_sell_base(sym, qty)
            except Exception as e:
                try:
                    if call.message:
                        await call.message.edit_text(f"❌ Error enviando orden: {e}",
                                                     reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                                                         [InlineKeyboardButton(text="⬅️ Volver",
                                                                               callback_data="WALLET:REFRESH")]]))
                except Exception:
                    pass
                return await call.answer("Error", show_alert=True)
            ok = bool(res.get("executed"))
            if ok:
                rc = None
                rm = None
                with contextlib.suppress(Exception):
                    rc = (res.get("resp") or {}).get("retCode")
                    rm = (res.get("resp") or {}).get("retMsg")
                txt = f"✅ Venta MARKET enviada: <b>{sym}</b> qty=<b>{qty_s}</b>\nretCode={rc} retMsg={rm}"
            else:
                txt = f"❌ Venta NO ejecutada: {res.get('reason') or res.get('error') or 'desconocido'}"
            kb = InlineKeyboardMarkup(
                inline_keyboard=[[InlineKeyboardButton(text="⬅️ Volver", callback_data="WALLET:REFRESH")]])
            try:
                if call.message:
                    await call.message.edit_text(txt, reply_markup=kb)
            except Exception:
                pass
            await call.answer("Listo")

        # --- Comando para enviar una tarjeta de trade genérica ---
        @self.dp.message(Command("tradecard"))
        async def handle_tradecard(msg: Message):
            """Realiza la operación handle tradecard."""
            try:
                now = int(time.time())
                ev_demo = {
                    "symbol": "BNBUSDT",
                    "type": "CLOSE",
                    "side": "long",
                    "entry": 857.51,
                    "exit": 871.60,
                    "pnl": 0.0,
                    "pnl_net": 0.0,
                    "outcome": "POS",
                    "meta": {
                        "interval": "4h",
                        "category": "linear",
                        "leverage": 10,
                        "entry_at": now - 30 * 60,
                        "exit_at": now,
                    },
                }
                await self.create_and_send_trade_card(msg.chat.id, ev_demo, None)
            except Exception as e:
                with contextlib.suppress(Exception):
                    await msg.answer(f"No se pudo generar la imagen: {e}")

        # Alias más corto
        @self.dp.message(Command("card"))
        async def handle_card_alias(msg: Message):
            """Realiza la operación handle tarjeta alias."""
            await handle_tradecard(msg)

        # Comando para generar gráficos de velas
        @self.dp.message(Command("charts"))
        async def handle_charts(msg: Message):
            """Realiza la operación handle charts."""
            chat_id = msg.chat.id

            # Extraer argumentos (lo que va después del comando)
            text = (msg.text or "").strip()
            # Posibles formatos:
            #   /charts BTCUSDT 4h [spot|linear]
            #   /charts BTCUSDT:4h
            #   /charts
            args_str = text.split(maxsplit=1)
            args_str = args_str[1] if len(args_str) > 1 else ""

            # Helper para normalizar y validar timeframe
            def _norm_tf(tf_raw: str | None) -> str | None:
                """Helper para norm timeframe."""
                if not tf_raw:
                    return None
                tf = str(tf_raw).strip().lower()
                # permitir "1H", "4H", etc.
                tf = tf.replace(" ", "")
                # si viene como "1hour" u otras variantes, dejarlas pasar al mapa existente
                # Validar contra llaves o valores de INTERVAL_MAP
                try:
                    keys = {str(k).lower() for k in (INTERVAL_MAP or {}).keys()}
                    vals = {str(v).lower() for v in (INTERVAL_MAP or {}).values()}
                except Exception:
                    keys, vals = set(), set()
                if tf in keys or tf in vals:
                    return tf
                # Aceptar unidades comunes
                allowed = {"1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "12h", "1d", "3d", "1w", "1mo",
                           "1month"}
                if tf in allowed:
                    return tf
                return None

            if args_str:
                # Modo: un solo chart a demanda
                sym = None
                tf = None
                cat = None

                # Soportar "BTCUSDT 4h [spot|linear]" o "BTCUSDT:4h"
                parts = []
                if ":" in args_str and len(args_str.split()) == 1:
                    # "BTCUSDT:4h"
                    p1, p2 = args_str.split(":", 1)
                    parts = [p1.strip(), p2.strip()]
                else:
                    parts = [p for p in args_str.split() if p.strip()]

                if len(parts) >= 1:
                    sym = parts[0].upper()
                if len(parts) >= 2:
                    tf = _norm_tf(parts[1])
                    if tf is None:
                        await msg.answer("Timeframe no reconocido. Ej: 15m, 1h, 4h, 1d")
                        return
                if len(parts) >= 3:
                    m = str(parts[2]).lower()
                    if m in ("spot", "linear"):
                        cat = m

                # Si falta símbolo, mostrar ayuda breve
                if not sym:
                    await msg.answer("Uso: /charts SYMBOL TF [spot|linear]\nEj: /charts BTCUSDT 4h")
                    return

                # Obtener categoría (market) actual si no fue pasada
                if not cat:
                    cat = "spot"
                    if self.get_current_settings:
                        try:
                            s = await self.get_current_settings()
                            cat = str((s or {}).get("market", "spot")).lower() or "spot"
                        except Exception:
                            cat = "spot"

                # Asegurar timeframe por defecto si no fue pasado
                tf = tf or "4h"  # puedes elegir otro default ("1h", etc.)

                ev = {
                    "symbol": sym,
                    "side": "spot" if cat != "linear" else None,
                    "meta": {
                        "interval": tf,
                        "category": cat,
                        "_chart_on_demand": True,  # para mostrar min/max en la leyenda
                    },
                }
                caption = f"{sym} {tf} — {'FUTUROS' if cat == 'linear' else 'SPOT'}"
                try:
                    await self.create_and_send_candle_chart(chat_id, ev, None, caption=caption)
                except Exception as e:
                    with contextlib.suppress(Exception):
                        await msg.answer(f"No se pudo generar el gráfico: {e}")
                return

            # Sin argumentos: comportamiento actual (graficar subs del usuario)
            subs = self.subscriptions.get(chat_id, set())
            if not subs:
                return await msg.answer("No tienes planes activas. Usa 🎯 Operar para agregarlas.")

            cat = 'spot'
            if self.get_current_settings:
                try:
                    s = await self.get_current_settings()
                    cat = str((s or {}).get('market', 'spot')).lower()
                except Exception:
                    cat = 'spot'
            try:
                await msg.answer(f"📈 Generando {len(subs)} gráfico(s) de tus planes…")
            except Exception:
                pass
            for sym, tf in sorted(list(subs), key=lambda x: (x[0], x[1])):
                try:
                    ev = {
                        'symbol': sym,
                        'meta': {
                            'interval': tf,
                            'category': cat,
                        },
                        # Etiqueta de lado solo para mostrar SPOT si aplica
                        'side': 'spot' if cat != 'linear' else None,
                    }
                    caption = f"{sym} {tf} — {'FUTUROS' if cat == 'linear' else 'SPOT'}"
                    await self.create_and_send_candle_chart(chat_id, ev, None, caption=caption)
                except Exception:
                    with contextlib.suppress(Exception):
                        await msg.answer(f"No se pudo generar el gráfico para {sym} {tf}.")

        # Alias en español
        @self.dp.message(Command("graficas"))
        async def handle_graficas(msg: Message):
            """Realiza la operación handle graficas."""
            await handle_charts(msg)

        # Comando oculto de auditoría: estado de WebSockets
        @self.dp.message(Command("ws_status"))
        async def handle_ws_status_cmd(msg: Message):
            """Realiza la operación handle ws estado cmd."""
            if not self.get_ws_statuses_text:
                await msg.answer("Comando no disponible.")
                return
            try:
                text = self.get_ws_statuses_text()
            except Exception as e:
                await msg.answer(f"Error obteniendo estado WS: {e}")
                return
            # Usar envío seguro que convierte a .txt si excede 4096 caracteres
            await self._safe_send(msg.chat.id, text)

        # Alias corto
        @self.dp.message(F.text == "/ws")
        async def handle_ws_alias(msg: Message):
            """Realiza la operación handle ws alias."""
            if not self.get_ws_statuses_text:
                return
            try:
                text = self.get_ws_statuses_text()
            except Exception:
                await msg.answer("Error obteniendo estado WS.")
                return
            await self._safe_send(msg.chat.id, text)

        # Comando manual para publicar Fear & Greed ahora
        @self.dp.message(Command("fng_now"))
        async def handle_fng_now(msg: Message):
            """Realiza la operación handle fear and greed now."""
            try:
                await self._post_fng_broadcasts(only_chat_id=msg.chat.id)
            except Exception as e:
                with contextlib.suppress(Exception):
                    await msg.answer(f"No se pudo publicar F&G: {e}")

        # Comando on-demand para obtener la condición de mercado actual
        @self.dp.message(Command("cond"))
        async def handle_cond_now(msg: Message):
            """Realiza la operación handle cond now."""
            try:
                text = (msg.text or "").strip()
                # Quitar "/cond" o "/cond@Bot" del inicio
                args_part = text.split(maxsplit=1)[1] if " " in text else ""
                tokens = [t for t in args_part.replace("\n", " ").split(" ") if t]
                if len(tokens) < 2:
                    # Nuevo comportamiento: listar condiciones para planes activos del usuario
                    chat_id = msg.chat.id
                    subs = self.subscriptions.get(chat_id, set())
                    if not subs:
                        return await msg.answer("No tienes planes activas. Usa 🎯 Operar para agregarlas.")
                    try:
                        await msg.answer(f"📊 Condiciones actuales de tus planes ({len(subs)}):")
                    except Exception:
                        pass
                    # Iterar por cada suscripción activa y enviar su condición
                    for sym, tf in sorted(list(subs), key=lambda x: (x[0], x[1])):
                        try:
                            # 1) Intentar condición viva desde la estrategia (si el stream está activo)
                            cond = None
                            getter = getattr(self, 'get_last_condition', None)
                            try:
                                if callable(getter):
                                    cond = getter(sym, tf)
                            except Exception:
                                cond = None
                            if isinstance(cond, dict):
                                try:
                                    await msg.answer(self.fmt_market_condition(cond))
                                except Exception:
                                    await msg.answer(f"{sym} {tf}: No se pudo formatear la condición actual.")
                                await asyncio.sleep(0.2)
                                continue

                            # 2) Fallback: usar snapshot de indicadores si existe
                            snap = None
                            if getattr(self, 'get_indicators', None):
                                try:
                                    snap = self.get_indicators() or None
                                except Exception:
                                    snap = None
                            data = (snap or {}).get(sym, {}).get(tf, {}) if isinstance(snap, dict) else {}
                            price = data.get('price')
                            ema_f = data.get('ema_fast')
                            ema_s = data.get('ema_slow')
                            adx_v = data.get('adx')
                            lb_v = data.get('lazybear')
                            # Intentar obtener precio fresco si falta
                            if price is None and hasattr(self, '_get_last_price') and callable(
                                    getattr(self, '_get_last_price')):
                                with contextlib.suppress(Exception):
                                    price = await getattr(self, '_get_last_price')(sym)

                            if price is None and (ema_f is None or ema_s is None) and adx_v is None and lb_v is None:
                                await msg.answer(
                                    f"{sym} {tf}: Aún no hay datos para ese símbolo/TF. Suscríbete a un plan para activar el stream y vuelve a intentar en unos segundos.")
                                await asyncio.sleep(0.2)
                                continue

                            # Construir condición simplificada
                            section = "ENTRE"
                            if price is not None and (ema_f is not None) and (ema_s is not None):
                                try:
                                    if float(price) > float(ema_f) and float(price) > float(ema_s):
                                        section = "ARRIBA"
                                    elif float(price) < float(ema_f) and float(price) < float(ema_s):
                                        section = "DEBAJO"
                                    else:
                                        section = "ENTRE"
                                except Exception:
                                    section = "ENTRE"

                            # Color LazyBear simplificado por signo
                            lb_color = "Neutro"
                            try:
                                if lb_v is not None:
                                    lb_f = float(lb_v)
                                    if lb_f > 0:
                                        lb_color = "Verde claro"
                                    elif lb_f < 0:
                                        lb_color = "Rojo claro"
                            except Exception:
                                lb_color = "Neutro"

                            # Tendencia ADX no determinable sin histórico -> neutra
                            adx_trend = "≈"

                            # Diagnóstico base según sección + signo LB
                            desc = "Rango"
                            try:
                                if section == "ARRIBA":
                                    if lb_color.startswith("Verde"):
                                        desc = "Acumulación alcista → posible continuación"
                                    elif lb_color.startswith("Rojo"):
                                        desc = "Pullback en tramo alcista"
                                    else:
                                        desc = "Alcista sobre EMAs"
                                elif section == "DEBAJO":
                                    if lb_color.startswith("Rojo"):
                                        desc = "Distribución bajista → posible continuación"
                                    elif lb_color.startswith("Verde"):
                                        desc = "Rebote en tendencia bajista"
                                    else:
                                        desc = "Bajista bajo EMAs"
                                else:
                                    if lb_color.startswith("Verde"):
                                        desc = "Rango con sesgo alcista → rebotes frecuentes"
                                    elif lb_color.startswith("Rojo"):
                                        desc = "Rango con sesgo bajista → rebotes frecuentes"
                                    else:
                                        desc = "Rango"
                            except Exception:
                                desc = "Rango"

                            cond2 = {
                                "symbol": sym,
                                "interval": tf,
                                "price": price,
                                "ema_fast": ema_f,
                                "ema_slow": ema_s,
                                "adx": adx_v,
                                "lazybear": lb_v,
                                "closed_at": int(time.time()),
                                "section": section,
                                "lb_color": lb_color,
                                "adx_trend": adx_trend,
                                "description": desc,
                            }
                            try:
                                await msg.answer(self.fmt_market_condition(cond2))
                            except Exception:
                                await msg.answer(f"{sym} {tf}: No se pudo generar la condición en este momento.")
                            await asyncio.sleep(0.2)
                        except Exception as _e:
                            with contextlib.suppress(Exception):
                                await msg.answer(f"{sym} {tf}: Error obteniendo condición: {_e}")
                            await asyncio.sleep(0.2)
                    return

                sym_in, tf_in = tokens[0], tokens[1]
                sym = str(sym_in).upper()
                # Validar símbolo
                if getattr(self, 'allowed_symbols', None):
                    if sym not in self.allowed_symbols:
                        return await msg.answer(
                            f"Símbolo no permitido: {sym}. Elige uno de: {', '.join(self.allowed_symbols)}")
                # Normalizar y validar TF
                tf = str(tf_in).lower()
                try:
                    tf_allowed = [b for (a, b) in (self.tf_choices or [])]
                except Exception:
                    tf_allowed = []
                if tf_allowed and tf not in tf_allowed:
                    return await msg.answer(f"TF no permitido: {tf}. Elige uno de: {', '.join(tf_allowed)}")

                # 1) Intentar condición viva desde la estrategia (si el stream está activo)
                cond = None
                getter = getattr(self, 'get_last_condition', None)
                try:
                    if callable(getter):
                        cond = getter(sym, tf)
                except Exception:
                    cond = None
                if isinstance(cond, dict):
                    try:
                        await msg.answer(self.fmt_market_condition(cond))
                    except Exception:
                        await msg.answer("No se pudo formatear la condición actual.")
                    return

                # 2) Fallback: usar snapshot de indicadores si existe
                snap = None
                if getattr(self, 'get_indicators', None):
                    try:
                        snap = self.get_indicators() or None
                    except Exception:
                        snap = None
                data = (snap or {}).get(sym, {}).get(tf, {}) if isinstance(snap, dict) else {}
                price = data.get('price')
                ema_f = data.get('ema_fast')
                ema_s = data.get('ema_slow')
                adx_v = data.get('adx')
                lb_v = data.get('lazybear')
                # Intentar obtener precio fresco si falta
                if price is None and hasattr(self, '_get_last_price') and callable(getattr(self, '_get_last_price')):
                    with contextlib.suppress(Exception):
                        price = await getattr(self, '_get_last_price')(sym)

                if price is None and (ema_f is None or ema_s is None) and adx_v is None and lb_v is None:
                    # No hay datos de ese par/TF
                    return await msg.answer(
                        "Aún no hay datos para ese símbolo/TF. Suscríbete a un plan para activar el stream y vuelve a intentar en unos segundos.")

                # Construir condición simplificada
                # Sección basada en precio vs EMAs si ambos están disponibles
                section = "ENTRE"
                if price is not None and (ema_f is not None) and (ema_s is not None):
                    try:
                        if float(price) > float(ema_f) and float(price) > float(ema_s):
                            section = "ARRIBA"
                        elif float(price) < float(ema_f) and float(price) < float(ema_s):
                            section = "DEBAJO"
                        else:
                            section = "ENTRE"
                    except Exception:
                        section = "ENTRE"

                # Color LazyBear simplificado por signo
                lb_color = "Neutro"
                try:
                    if lb_v is not None:
                        lb_f = float(lb_v)
                        if lb_f > 0:
                            lb_color = "Verde claro"
                        elif lb_f < 0:
                            lb_color = "Rojo claro"
                except Exception:
                    lb_color = "Neutro"

                # Tendencia ADX no determinable sin histórico -> neutra
                adx_trend = "≈"

                # Diagnóstico base según sección + signo LB
                desc = "Rango"
                try:
                    if section == "ARRIBA":
                        if lb_color.startswith("Verde"):
                            desc = "Acumulación alcista → posible continuación"
                        elif lb_color.startswith("Rojo"):
                            desc = "Pullback en tramo alcista"
                        else:
                            desc = "Alcista sobre EMAs"
                    elif section == "DEBAJO":
                        if lb_color.startswith("Rojo"):
                            desc = "Distribución bajista → posible continuación"
                        elif lb_color.startswith("Verde"):
                            desc = "Rebote en tendencia bajista"
                        else:
                            desc = "Bajista bajo EMAs"
                    else:
                        if lb_color.startswith("Verde"):
                            desc = "Rango con sesgo alcista → rebotes frecuentes"
                        elif lb_color.startswith("Rojo"):
                            desc = "Rango con sesgo bajista → rebotes frecuentes"
                        else:
                            desc = "Rango"
                except Exception:
                    desc = "Rango"

                cond2 = {
                    "symbol": sym,
                    "interval": tf,
                    "price": price,
                    "ema_fast": ema_f,
                    "ema_slow": ema_s,
                    "adx": adx_v,
                    "lazybear": lb_v,
                    "closed_at": int(time.time()),
                    "section": section,
                    "lb_color": lb_color,
                    "adx_trend": adx_trend,
                    "description": desc,
                }
                try:
                    await msg.answer(self.fmt_market_condition(cond2))
                except Exception:
                    await msg.answer("No se pudo generar la condición en este momento.")
            except Exception as e:
                with contextlib.suppress(Exception):
                    await msg.answer(f"Error: {e}")

        # Comando para listar last_condition de todos los símbolos/TF activos
        @self.dp.message(Command("cond_all"))
        async def handle_cond_all(msg: Message):
            """Realiza la operación handle cond all."""
            try:
                getter = getattr(self, 'get_all_last_conditions', None)
                if not callable(getter):
                    return await msg.answer("Comando no disponible.")
                mapping = getter() or {}
                if not mapping:
                    return await msg.answer("No hay símbolos/TF activos.")
                # Orden sugerida de TFs
                tf_order = ["1m", "5m", "15m", "1h", "4h", "1d", "1w", "1M"]
                total_tfs = sum(len(v or {}) for v in mapping.values())
                with contextlib.suppress(Exception):
                    await msg.answer(
                        f"📊 last_condition de todos los símbolos/TF activos ({len(mapping)} símbolos, {total_tfs} TF):")
                for sym in sorted(mapping.keys()):
                    tfs = mapping.get(sym) or {}

                    # Ordenar tfs por prioridad
                    def _tf_key(x: str):
                        """Helper para timeframe key."""
                        try:
                            return (tf_order.index(x), x)
                        except ValueError:
                            return (999, x)

                    for tf in sorted(tfs.keys(), key=_tf_key):
                        cond = tfs.get(tf)
                        try:
                            if isinstance(cond, dict):
                                await msg.answer(self.fmt_market_condition(cond))
                            else:
                                await msg.answer(f"{sym} {tf}: aún sin datos (warmup)")
                        except Exception:
                            with contextlib.suppress(Exception):
                                await msg.answer(f"{sym} {tf}: error al formatear/enviar.")
                        await asyncio.sleep(0.2)
            except Exception as e:
                with contextlib.suppress(Exception):
                    await msg.answer(f"Error: {e}")

        @self.dp.message(F.text == "🧾 Planes")
        async def handle_list_subscriptions(msg: Message):
            """Realiza la operación handle listar subscriptions."""
            chat_id = msg.chat.id
            mkt = "spot"
            if self.get_current_settings:
                with contextlib.suppress(Exception):
                    s = await self.get_current_settings()
                    mkt = str((s or {}).get("market", "spot"))
            text, kb = self._render_subs_view(chat_id, mkt)
            await msg.answer(text, reply_markup=kb)

        # Navegación hacia atrás y cancelación de suscripciones
        @self.dp.callback_query(F.data == "back:main")
        async def handle_back_main(call: CallbackQuery):
            """Realiza la operación handle back main."""
            try:
                if call.message:
                    await call.message.edit_text("⬅️ Volviste al menú principal. Usa los botones de abajo.")
            except Exception:
                pass
            await call.answer()

        @self.dp.callback_query(F.data == "back:symbols")
        async def handle_back_symbols(call: CallbackQuery):
            """Realiza la operación handle back símbolos."""
            chat_id = call.message.chat.id if call.message else call.from_user.id
            # Limpiar símbolo pendiente para re-selección
            with contextlib.suppress(Exception):
                self._pending_symbol.pop(chat_id, None)
            try:
                if call.message:
                    await call.message.edit_text("Elige el símbolo:", reply_markup=self._build_symbols_kb(chat_id))
            except Exception:
                pass
            await call.answer()

        @self.dp.callback_query(F.data == "back:mode")
        async def handle_back_mode(call: CallbackQuery):
            """Realiza la operación handle back mode."""
            chat_id = call.message.chat.id if call.message else call.from_user.id
            # Modo actual del usuario (BOTH/BUY/SELL)
            try:
                cur_mode = str(self.user_modes.get(chat_id, "BUY")).upper()
            except Exception:
                cur_mode = "BUY"
            # Mercado actual (spot/linear)
            mkt = "spot"
            if self.get_current_settings:
                with contextlib.suppress(Exception):
                    s = await self.get_current_settings()
                    mkt = str((s or {}).get("market", "spot"))
            try:
                if call.message:
                    await call.message.edit_text(
                        f"Selecciona el modo de operación (actual: {cur_mode}).",
                        reply_markup=self._build_mode_kb(cur_mode, mkt),
                    )
            except Exception:
                pass
            await call.answer()

        @self.dp.callback_query(F.data.startswith("unsub:"))
        async def handle_unsub(call: CallbackQuery):
            """Realiza la operación handle unsub."""
            parts = call.data.split(":", 2)
            if len(parts) < 3:
                await call.answer("Formato inválido", show_alert=True)
                return
            _, sym, tf = parts
            sym = sym.upper()
            chat_id = call.message.chat.id if call.message else call.from_user.id
            subs = self.subscriptions.get(chat_id, set())
            changed = False
            if (sym, tf) in subs:
                subs.remove((sym, tf))
                changed = True
                if self.on_unsubscribe:
                    with contextlib.suppress(Exception):
                        await self.on_unsubscribe(sym, tf)
                # Cerrar posiciones activas asociadas a este plan
                try:
                    if self.close_user_position and self.get_open_positions:
                        # Determinar precio de salida actual
                        exit_price = None
                        if hasattr(self, "_get_last_price") and callable(getattr(self, "_get_last_price")):
                            with contextlib.suppress(Exception):
                                exit_price = await getattr(self, "_get_last_price")(sym)
                        if exit_price is None:
                            # Si no hay precio, intentar continuar sin cierre silencioso
                            pass
                        else:
                            positions = []
                            with contextlib.suppress(Exception):
                                positions = self.get_open_positions(chat_id) or []
                            # filtrar por símbolo y TF
                            for p in list(positions):
                                try:
                                    is_open = getattr(p, 'open', True)
                                    psym = getattr(p, 'symbol', None)
                                    pmeta = getattr(p, 'meta', {}) or {}
                                    ptf = pmeta.get('interval') if isinstance(pmeta, dict) else None
                                except Exception:
                                    is_open = bool(p.get('open', True)) if isinstance(p, dict) else True
                                    psym = p.get('symbol') if isinstance(p, dict) else None
                                    pmeta = p.get('meta') if isinstance(p, dict) else {}
                                    ptf = pmeta.get('interval') if isinstance(pmeta, dict) else None
                                if not is_open or str(psym).upper() != sym or str(ptf) != str(tf):
                                    continue
                                with contextlib.suppress(Exception):
                                    await self.close_user_position(chat_id, sym, tf, float(exit_price),
                                                                   int(time.time()))
                except Exception:
                    logging.exception("No se pudieron cerrar posiciones al cancelar plan %s %s", sym, tf)
            mkt = "spot"
            if self.get_current_settings:
                with contextlib.suppress(Exception):
                    s = await self.get_current_settings()
                    mkt = str((s or {}).get("market", "spot"))
            text, kb = self._render_subs_view(chat_id, mkt)
            try:
                if call.message:
                    await call.message.edit_text(text, reply_markup=kb)
            except Exception:
                pass
            # Enviar confirmación visible al chat
            try:
                confirm = (
                    f"❌ Se canceló el plan: <b>{sym}</b> — TF=<b>{tf}</b>"
                    if changed else f"No estabas suscrito a <b>{sym}</b> — TF=<b>{tf}</b>"
                )
                if call.message:
                    await call.message.answer(confirm)
                else:
                    with contextlib.suppress(Exception):
                        await self.bot.send_message(chat_id, confirm)
            except Exception:
                pass
            await call.answer("Plan cancelado" if changed else "No estaba suscrito", show_alert=not changed)

        @self.dp.callback_query(F.data == "unsuball")
        async def handle_unsub_all(call: CallbackQuery):
            """Realiza la operación handle unsub all."""
            chat_id = call.message.chat.id if call.message else call.from_user.id
            removed = list(self.subscriptions.pop(chat_id, set()))
            if self.on_unsubscribe:
                for sym, tf in removed:
                    with contextlib.suppress(Exception):
                        await self.on_unsubscribe(sym, tf)
            # Cerrar posiciones activas asociadas a TODOS los planes removidos
            try:
                if self.close_user_position and self.get_open_positions and removed:
                    # Obtener snapshot de posiciones abiertas
                    positions = []
                    with contextlib.suppress(Exception):
                        positions = self.get_open_positions(chat_id) or []
                    # Mapa para resolución rápida
                    removed_set = {(s.upper(), tf) for (s, tf) in removed}
                    for p in list(positions):
                        try:
                            is_open = getattr(p, 'open', True)
                            psym = getattr(p, 'symbol', None)
                            pmeta = getattr(p, 'meta', {}) or {}
                            ptf = pmeta.get('interval') if isinstance(pmeta, dict) else None
                        except Exception:
                            is_open = bool(p.get('open', True)) if isinstance(p, dict) else True
                            psym = p.get('symbol') if isinstance(p, dict) else None
                            pmeta = p.get('meta') if isinstance(p, dict) else {}
                            ptf = pmeta.get('interval') if isinstance(pmeta, dict) else None
                        if not is_open:
                            continue
                        key = (str(psym).upper(), str(ptf))
                        if key not in removed_set:
                            continue
                        # Determinar precio actual por símbolo
                        exit_price = None
                        if hasattr(self, "_get_last_price") and callable(getattr(self, "_get_last_price")):
                            with contextlib.suppress(Exception):
                                exit_price = await getattr(self, "_get_last_price")(psym)
                        if exit_price is None:
                            continue
                        with contextlib.suppress(Exception):
                            await self.close_user_position(chat_id, key[0], key[1], float(exit_price), int(time.time()))
            except Exception:
                logging.exception("No se pudieron cerrar posiciones al cancelar todos los planes")
            mkt = "spot"
            if self.get_current_settings:
                with contextlib.suppress(Exception):
                    s = await self.get_current_settings()
                    mkt = str((s or {}).get("market", "spot"))
            text, kb = self._render_subs_view(chat_id, mkt)
            try:
                if call.message:
                    await call.message.edit_text(text, reply_markup=kb)
            except Exception:
                pass
            # Enviar confirmación visible al chat sobre el resultado
            try:
                n = len(removed)
                confirm = (
                    "❎ Se cancelaron todas los planes" if n > 0 else "No tenías planes activos."
                ) if n > 1 else (
                    "❎ Se canceló 1 plan" if n == 1 else "No tenías planes activos."
                )
                if call.message:
                    await call.message.answer(confirm)
                else:
                    with contextlib.suppress(Exception):
                        await self.bot.send_message(chat_id, confirm)
            except Exception:
                pass
            await call.answer(f"Se cancelaron {len(removed)} planes")

        # ==============================
        # Catch-all logging handlers
        # ==============================
        @self.dp.message(~F.text.in_({"🔔 Alertas"}) & ~F.text.regexp(r"^-?\d+(?:[.,]\d+)?$"))
        async def handle_any_message(msg: Message):
            """Registra en logs quién envió qué mensaje (texto/caption o tipo de contenido)."""
            try:
                u = msg.from_user
                chat = msg.chat
                user_id = u.id if u else None
                username = f"@{u.username}" if u and getattr(u, 'username', None) else None
                fullname = (
                    f"{getattr(u, 'first_name', '') or ''} {getattr(u, 'last_name', '') or ''}").strip() if u else None
                who = username or fullname or (str(user_id) if user_id is not None else self._label_from_message(msg))
                chat_id = getattr(chat, 'id', None) if chat else None
                chat_type = getattr(chat, 'type', None) if chat else None
                text = getattr(msg, 'text', None)
                caption = getattr(msg, 'caption', None)
                content_type = getattr(msg, 'content_type', None)
                what = text or caption or f"<non-text:{content_type}>"
                logging.info(f"[Telegram] Msg from {who} (uid={user_id}) in chat {chat_id} [{chat_type}]: {what}")
            except Exception:
                logging.exception("Error registrando mensaje entrante")

        @self.dp.callback_query(~F.data.startswith("ALP_") & ~F.data.startswith("LQ_"))
        async def handle_any_callback_log(call: CallbackQuery):
            """Registra en logs cualquier callback (botón) y quién lo pulsó."""
            try:
                u = getattr(call, 'from_user', None)
                # Chat sólo si viene de un mensaje
                chat = getattr(call.message, 'chat', None) if getattr(call, 'message', None) else None
                chat_id = getattr(chat, 'id', None) if chat else None
                chat_type = getattr(chat, 'type', None) if chat else None
                user_id = getattr(u, 'id', None) if u else None
                username = f"@{u.username}" if u and getattr(u, 'username', None) else None
                fullname = (
                    f"{getattr(u, 'first_name', '') or ''} {getattr(u, 'last_name', '') or ''}").strip() if u else None
                who = username or fullname or (str(user_id) if user_id is not None else "unknown")
                data = getattr(call, 'data', None)
                logging.info(
                    f"[Telegram] Callback from {who} (uid={user_id}) in chat {chat_id} [{chat_type}]: data='{data}'")
            except Exception:
                logging.exception("Error registrando callback entrante")

        # ==============================
        # UI de Alertas (mínimo viable)
        # ==============================
        syms_alerts = [s for s in self.allowed_symbols if s in DEFAULT_SYMBOLS_SET]
        _pending_alert: Dict[int, Dict[str, str]] = {}

        def _build_alerts_symbols_kb() -> InlineKeyboardMarkup:
            """Helper para construir alertas símbolos teclado."""
            rows: List[List[InlineKeyboardButton]] = []
            row: List[InlineKeyboardButton] = []
            for i, s in enumerate(syms_alerts, start=1):
                row.append(InlineKeyboardButton(text=symbol_to_display(s), callback_data=f"ALP_PICK:{s}"))
                if i % 2 == 0:
                    rows.append(row)
                    row = []
            if row:
                rows.append(row)
            # Fila de acciones
            rows.append([
                InlineKeyboardButton(text="📋 Mis alertas", callback_data="ALP_LIST"),
                InlineKeyboardButton(text="❓ Cómo funciona", callback_data="ALP_HELP"),
            ])
            # Entrada a liquidaciones por símbolo
            rows.append([
                InlineKeyboardButton(text="💥 Liquidaciones", callback_data="LQ_MENU"),
                InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main"),
            ])
            return InlineKeyboardMarkup(inline_keyboard=rows)

        @self.dp.message(Command("alerts"))
        async def _alerts_menu(msg: Message):
            """Helper para alertas menu."""
            await msg.answer("Elige el par para la alerta:", reply_markup=_build_alerts_symbols_kb())

        @self.dp.message(F.text == "🔔 Alertas")
        async def _alerts_menu_btn(msg: Message):
            """Helper para alertas menu btn."""
            await _alerts_menu(msg)

        @self.dp.callback_query(F.data.startswith("ALP_PICK:"))
        async def _alerts_pick_symbol(call: CallbackQuery):
            """Helper para alertas pick símbolo."""
            try:
                sym = call.data.split(":", 1)[1]
            except Exception:
                return await call.answer("Error.")
            kb = InlineKeyboardMarkup(inline_keyboard=[
                [
                    InlineKeyboardButton(text="Por %", callback_data=f"ALP_SYM:{sym}:pct"),
                    InlineKeyboardButton(text="Por precio", callback_data=f"ALP_SYM:{sym}:abs"),
                ],
                [
                    InlineKeyboardButton(text="⬅️ Símbolos", callback_data="ALP_MENU"),
                    InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main"),
                ]
            ])
            try:
                if call.message:
                    await call.message.edit_text(
                        f"Símbolo: <b>{symbol_to_display(sym)}</b>\nSelecciona el tipo de alerta:",
                        reply_markup=kb)
            except Exception:
                pass
            await call.answer()

        @self.dp.callback_query(F.data == "ALP_MENU")
        async def _alerts_menu_back(call: CallbackQuery):
            """Helper para alertas menu back."""
            try:
                if call.message:
                    await call.message.edit_text("Elige el par para la alerta:",
                                                 reply_markup=_build_alerts_symbols_kb())
            except Exception:
                pass
            await call.answer()

        # ==============================
        # Liquidaciones por símbolo
        # ==============================
        def _build_liq_kb(cid: int) -> InlineKeyboardMarkup:
            # Obtener suscripciones actuales del chat
            """Helper para construir liq teclado."""
            liq_list = []
            getter = getattr(self, "_liq_list", None)
            try:
                if callable(getter):
                    # En callbacks no podemos esperar, pero aquí construiremos el teclado en handlers async
                    pass
            except Exception:
                pass
            rows: List[List[InlineKeyboardButton]] = []
            row: List[InlineKeyboardButton] = []
            # Mostramos los mismos símbolos soportados en alertas simples
            for i, s in enumerate(syms_alerts, start=1):
                # Sin estado aquí; se actualizará en el handler con el set real
                row.append(InlineKeyboardButton(text=symbol_to_display(s), callback_data=f"LQ_TOGGLE:{s}"))
                if i % 2 == 0:
                    rows.append(row)
                    row = []
            if row:
                rows.append(row)
            rows.append([
                InlineKeyboardButton(text="📋 Mis liquidaciones", callback_data="LQ_LIST"),
                InlineKeyboardButton(text="⬅️ Volver", callback_data="ALP_MENU"),
                InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main"),
            ])
            return InlineKeyboardMarkup(inline_keyboard=rows)

        @self.dp.callback_query(F.data == "LQ_MENU")
        async def _liq_menu(call: CallbackQuery):
            """Helper para liq menu."""
            cid = call.message.chat.id if call.message else call.from_user.id
            # Construir teclado con indicadores de estado
            getter = getattr(self, "_liq_list", None)
            subs: List[str] = []
            try:
                if callable(getter):
                    subs = await getter(cid) or []
            except Exception:
                subs = []
            subs_set = set(map(str.upper, subs))
            # Construir botones con estado
            rows: List[List[InlineKeyboardButton]] = []
            row: List[InlineKeyboardButton] = []
            for i, s in enumerate(syms_alerts, start=1):
                mark = "✅" if s.upper() in subs_set else ""  # pequeño indicador
                label = symbol_to_display(s) + (" " + mark if mark else "")
                row.append(
                    InlineKeyboardButton(text=label, callback_data=f"LQ_TOGGLE:{s}"))
                if i % 2 == 0:
                    rows.append(row)
                    row = []
            if row:
                rows.append(row)
            rows.append([
                InlineKeyboardButton(text="📋 Mis liquidaciones", callback_data="LQ_LIST"),
                InlineKeyboardButton(text="⬅️ Volver", callback_data="ALP_MENU"),
                InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main"),
            ])
            kb = InlineKeyboardMarkup(inline_keyboard=rows)
            try:
                if call.message:
                    await call.message.edit_text("Liquidaciones por símbolo — selecciona para activar/desactivar:",
                                                 reply_markup=kb)
            except Exception:
                pass
            await call.answer()

        @self.dp.callback_query(F.data.startswith("LQ_TOGGLE:"))
        async def _liq_toggle(call: CallbackQuery):
            """Helper para liq toggle."""
            try:
                sym = call.data.split(":", 1)[1]
            except Exception:
                return await call.answer("Error.")
            cid = call.message.chat.id if call.message else call.from_user.id
            # Consultar estado actual
            getter = getattr(self, "_liq_list", None)
            subs: List[str] = []
            try:
                if callable(getter):
                    subs = await getter(cid) or []
            except Exception:
                subs = []
            subs_set = set(map(str.upper, subs))
            if sym.upper() in subs_set:
                remover = getattr(self, "_liq_unsubscribe", None)
                if not remover:
                    return await call.answer("No disponible.", show_alert=True)
                try:
                    await remover(cid, sym)
                    await call.answer(f"❎ Liquidaciones desactivadas: {sym}")
                except Exception as e:
                    return await call.answer(f"Error: {e}", show_alert=True)
            else:
                adder = getattr(self, "_liq_subscribe", None)
                if not adder:
                    return await call.answer("No disponible.", show_alert=True)
                try:
                    await adder(cid, sym)
                    await call.answer(f"✅ Liquidaciones activadas: {sym}")
                except Exception as e:
                    return await call.answer(f"Error: {e}", show_alert=True)
            # Refrescar menú
            with contextlib.suppress(Exception):
                await _liq_menu(call)

        @self.dp.callback_query(F.data == "LQ_LIST")
        async def _liq_list(call: CallbackQuery):
            """Helper para liq listar."""
            cid = call.message.chat.id if call.message else call.from_user.id
            getter = getattr(self, "_liq_list", None)
            if not getter:
                return await call.answer("No disponible.", show_alert=True)
            try:
                subs = await getter(cid)
                if not subs:
                    txt = "No tienes liquidaciones activas."
                else:
                    txt = "\n".join(["<b>Liquidaciones activas</b>:", ""] + [f"• {s}" for s in subs])
                if call.message:
                    await call.message.edit_text(txt, reply_markup=InlineKeyboardMarkup(
                        inline_keyboard=[[InlineKeyboardButton(text="⬅️ Atrás", callback_data="LQ_MENU")],
                                         [InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")]]))
            except Exception as e:
                with contextlib.suppress(Exception):
                    await call.answer(f"Error: {e}", show_alert=True)

        @self.dp.callback_query(F.data == "ALP_HELP")
        async def _alerts_help(call: CallbackQuery):
            """Helper para alertas help."""
            help_text = "\n".join([
                "<b>Cómo funcionan las alertas</b>",
                "",
                "<b>Alerta por porcentaje (%)</b>",
                "• Se ancla al primer precio recibido tras crearla y mide el movimiento relativo a ese ancla.",
                "• Reancla tras avisarte.",
                "• Cooldown de ~45s entre avisos de la misma regla.",
                "",
                "<b>Ejemplo (%):</b>\n",
                "Creas una alerta de 0.8% en BTCUSDT cuando BTC está en 60,000:",
                "• Primer aviso si sube a ≈ 60,480 (+0.8%) o baja a ≈ 59,520 (−0.8%).",
                "• Tras avisarte a 60,480, el ancla pasa a 60,480 y el siguiente aviso será alrededor de 60,964 o 59,996, etc.",
                "• Cada nuevo 0.8% desde el último aviso.",
                "",
                "<b>Alerta por precio (precio)</b>",
                "• Te avisará cuando el último precio cruce el nivel configurado (⬆️ o ⬇️).",
                "• Cooldown = 5 minutos entre avisos.",
                "• Re-avisará si luego vuelve a cruzar en el sentido contrario (respetando el cooldown).",
                "",
                "<b>Ejemplo (precio):</b>\n",
                "Creas alerta en BTCUSDT a 60,000.",
                "• Te avisará cuando el precio cruce ⬆️ 60,000 (por ejemplo de 59,950 a 60,005).",
                "• Si más tarde cruza ⬇️ 60,000 (por ejemplo de 60,020 a 59,995), te volverá a avisar (siempre y cuando ya hayan transcurrido los 5 minutos de cooldown, esto es para evitar muchas alertas a la vez en momentos de volatidad).",
                "• Si la creas exactamente cuando está en 60,000, esperará al siguiente cruce (no dispara por estar 'igual').",
                "",
                "Nota: ambas usan el ‘last price’ de Bybit.",
            ])
            kb = InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="⬅️ Símbolos", callback_data="ALP_MENU")],
                [InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")],
            ])
            try:
                if call.message:
                    await call.message.edit_text(help_text, reply_markup=kb)
            except Exception:
                pass
            await call.answer()

        @self.dp.callback_query(F.data == "ALP_LIST")
        async def _alerts_list_cb(call: CallbackQuery):
            """Helper para alertas listar cb."""
            cid = call.message.chat.id if call.message else call.from_user.id
            lister = getattr(self, "_alerts_list", None)
            if not lister:
                return await call.answer("No disponible.", show_alert=True)
            try:
                rules = await lister(cid)
                if not rules:
                    kb_empty = InlineKeyboardMarkup(inline_keyboard=[
                        [InlineKeyboardButton(text="⬅️ Símbolos", callback_data="ALP_MENU")],
                        [InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")],
                    ])
                    if call.message:
                        await call.message.edit_text("No tienes alertas.", reply_markup=kb_empty)
                    return await call.answer()
                lines = []
                buttons = []
                get_lp = getattr(self, "_get_last_price", None)

                def _fmt(v):
                    """Helper para formatear."""
                    try:
                        fv = float(v)
                        if fv >= 1:
                            return f"{fv:.2f}"
                        return (f"{fv:.6f}").rstrip("0").rstrip(".")
                    except Exception:
                        return str(v)

                for r in rules:
                    dir_ = {"both": "↕️", "up": "⬆️", "down": "⬇️"}.get(getattr(r, 'direction', 'both'), "↕️")
                    if getattr(r, 'kind', '') == "percent":
                        anchor = getattr(r, 'anchor_price', None)
                        step = None
                        try:
                            step = float(getattr(r, 'value', 0.0)) / 100.0
                        except Exception:
                            step = None
                        if anchor is None:
                            cur = None
                            try:
                                if callable(get_lp):
                                    cur = await get_lp(r.symbol)
                            except Exception:
                                cur = None
                            anchor = cur
                        extra = ""
                        if anchor and step:
                            next_k = int(getattr(r, 'steps_hit', 0)) + 1
                            ups = downs = ""
                            if getattr(r, 'direction', 'both') in ('both', 'up'):
                                up_level = anchor * (1 + step * next_k)
                                ups = f"↑{_fmt(up_level)}"
                            if getattr(r, 'direction', 'both') in ('both', 'down'):
                                down_level = anchor * (1 - step * next_k)
                                downs = f"↓{_fmt(down_level)}"
                            if ups and downs:
                                extra = f"\nAncla≈{_fmt(anchor)}\nAlerta: {ups}, {downs}\n"
                            elif ups:
                                extra = f"\nAncla≈{_fmt(anchor)}\nAlerta: {ups}\n"
                            elif downs:
                                extra = f"\nAncla≈{_fmt(anchor)}\nAlerta: {downs}\n"
                        else:
                            extra = " (ancla pendiente)"
                        lines.append(f"• [{r.id}] {r.symbol} {dir_} {r.value}%{extra}")
                    else:
                        lines.append(f"• [{r.id}] {r.symbol} {dir_} {r.value}\n")
                    buttons.append([InlineKeyboardButton(text=f"❌ {r.id}", callback_data=f"ALP_DEL:{r.id}")])
                buttons.append([InlineKeyboardButton(text="⬅️ Símbolos", callback_data="ALP_MENU")])
                buttons.append([InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")])
                kb = InlineKeyboardMarkup(inline_keyboard=buttons)
                if call.message:
                    await call.message.edit_text("<b>Tus alertas:</b>\n\n" + "\n".join(lines), reply_markup=kb)
                await call.answer()
            except Exception as e:
                with contextlib.suppress(Exception):
                    await call.answer(f"Error: {e}", show_alert=True)

        @self.dp.message(Command("alerts_add_pct"))
        async def _alerts_add_pct_cmd(msg: Message):
            """Helper para alertas add porcentaje cmd."""
            if not syms_alerts:
                return await msg.answer("No hay símbolos soportados para alertas.")
            buttons = [InlineKeyboardButton(text=symbol_to_display(s), callback_data=f"ALP_SYM:{s}:pct") for s in
                       syms_alerts]
            kb = InlineKeyboardMarkup(inline_keyboard=[buttons[i:i + 3] for i in range(0, len(buttons), 3)])
            await msg.answer("Elige símbolo para alerta por %:", reply_markup=kb)

        @self.dp.message(Command("alerts_add_abs"))
        async def _alerts_add_abs_cmd(msg: Message):
            """Helper para alertas add abs cmd."""
            if not syms_alerts:
                return await msg.answer("No hay símbolos soportados para alertas.")
            buttons = [InlineKeyboardButton(text=s, callback_data=f"ALP_SYM:{s}:abs") for s in syms_alerts]
            kb = InlineKeyboardMarkup(inline_keyboard=[buttons[i:i + 3] for i in range(0, len(buttons), 3)])
            await msg.answer("Elige símbolo para alerta por precio:", reply_markup=kb)

        @self.dp.callback_query(F.data.startswith("ALP_SYM:"))
        async def _alerts_symbol_pick(call: CallbackQuery):
            """Helper para alertas símbolo pick."""
            try:
                _, sym, mode = call.data.split(":", 2)
            except Exception:
                return await call.answer("Error.")
            cid = call.message.chat.id if call.message else call.from_user.id
            _pending_alert[cid] = {"mode": mode, "symbol": sym}
            if mode == "pct":
                await call.message.answer(
                    "\n".join([
                        f"Símbolo {sym}\n",
                        "<b>Ver «Como funciona» en caso de dudas</b>\n",
                        "Envía el porcentaje deseado (sin el simbolo de %):",
                    ])
                )
            else:
                get_lp = getattr(self, "_get_last_price", None)
                cur = None
                try:
                    if callable(get_lp):
                        cur = await get_lp(sym)
                except Exception:
                    cur = None
                cur_s = f"{cur}" if (cur is not None) else "desconocido"
                await call.message.answer(
                    "\n".join([
                        f"Símbolo {sym}\n",
                        "<b>Ver «Como funciona» en caso de dudas</b>\n",
                        f"Precio actual: ${cur_s}",
                        "Envía el precio ancla:",
                    ])
                )
            await call.answer()

        @self.dp.message(F.text.regexp(r"^-?\d+(?:[.,]\d+)?$"))
        async def _alerts_value_input(msg: Message):
            """Helper para alertas value input."""
            cid = msg.chat.id
            st = _pending_alert.get(cid)
            if not st:
                return
            raw = (msg.text or "").strip().replace(",", ".")
            try:
                val = float(raw)
            except Exception:
                await msg.answer("Formato inválido. Envía un número (ej: 4 o 0.8).")
                return
            sym = st["symbol"]
            mode = st["mode"]
            add_pct_cb = getattr(self, "_alerts_add_pct", None)
            add_abs_cb = getattr(self, "_alerts_add_abs", None)
            if mode == "pct":
                if val <= 0 or val > 100:
                    await msg.answer("❌ El porcentaje debe estar entre 0 y 100. Envía otro valor:")
                    return
                if add_pct_cb:
                    try:
                        rule = await add_pct_cb(cid, sym, val)
                        # Mostrar contexto de ancla y próximos niveles similares a "Mis alertas"
                        get_lp = getattr(self, "_get_last_price", None)
                        anchor = None
                        try:
                            if callable(get_lp):
                                anchor = await get_lp(sym)
                        except Exception:
                            anchor = None

                        def _fmt(v):
                            """Helper para formatear."""
                            try:
                                fv = float(v)
                                if fv >= 1:
                                    return f"{fv:.2f}"
                                return (f"{fv:.6f}").rstrip("0").rstrip(".")
                            except Exception:
                                return str(v)

                        details = ""
                        if anchor and val > 0:
                            step = float(val) / 100.0
                            next_k = 1
                            dir_ = getattr(rule, 'direction', 'both')
                            ups = downs = ""
                            if dir_ in ('both', 'up'):
                                up_level = anchor * (1 + step * next_k)
                                ups = f"↑{_fmt(up_level)}"
                            if dir_ in ('both', 'down'):
                                down_level = anchor * (1 - step * next_k)
                                downs = f"↓{_fmt(down_level)}"
                            if ups and downs:
                                details = f"\nAncla≈{_fmt(anchor)}\nAlerta: {ups}, {downs}"
                            elif ups:
                                details = f"\nAncla≈{_fmt(anchor)}\nAlerta: {ups}"
                            elif downs:
                                details = f"\nAncla≈{_fmt(anchor)}\nAlerta: {downs}"
                        else:
                            details = "Ancla pendiente (se fijará con el próximo precio)."
                        text = "\n".join([
                            f"✅ Alerta por % creada: <b>{sym}</b> {val}% (id={rule.id})",
                            details,
                        ])
                        await msg.answer(text)
                        _pending_alert.pop(cid, None)
                    except Exception as e:
                        await msg.answer(f"Error creando alerta por %: {e}\nEnvía otro valor:")
                else:
                    await msg.answer("No disponible.")
            else:
                if val <= 0:
                    await msg.answer("❌ El precio debe ser mayor que 0. Envía otro valor:")
                    return
                if add_abs_cb:
                    try:
                        rule = await add_abs_cb(cid, sym, val)
                        # Obtener precio actual (si disponible) para contexto
                        cur = None
                        get_lp = getattr(self, "_get_last_price", None)
                        try:
                            if callable(get_lp):
                                cur = await get_lp(sym)
                        except Exception:
                            cur = None
                        cur_s = f"{cur}" if (cur is not None) else "desconocido"
                        direction_text = "⬆️ o ⬇️"
                        text = "\n".join([
                            f"✅ Alerta por precio creada: <b>{sym}</b> (id={rule.id})",
                            f"Ancla: <b>{val}</b>",
                            f"\nSe ejecutará al cruce {direction_text} del nivel {val}.",
                            f"Precio actual: {cur_s}",
                        ])
                        await msg.answer(text)
                        _pending_alert.pop(cid, None)
                    except Exception as e:
                        await msg.answer(f"Error creando alerta por precio: {e}\nEnvía otro valor:")
                else:
                    await msg.answer("No disponible.")

        @self.dp.message(Command("alerts_list"))
        async def _alerts_list_cmd(msg: Message):
            """Helper para alertas listar cmd."""
            cid = msg.chat.id
            lister = getattr(self, "_alerts_list", None)
            if not lister:
                return await msg.answer("No disponible.")
            try:
                rules = await lister(cid)
                if not rules:
                    return await msg.answer("No tienes alertas.")
                lines = []
                get_lp = getattr(self, "_get_last_price", None)

                def _fmt(v):
                    """Helper para formatear."""
                    try:
                        fv = float(v)
                        if fv >= 1:
                            return f"{fv:.2f}"
                        return (f"{fv:.6f}").rstrip("0").rstrip(".")
                    except Exception:
                        return str(v)

                for r in rules:
                    dir_ = {"both": "↕️", "up": "⬆️", "down": "⬇️"}.get(getattr(r, 'direction', 'both'), "↕️")
                    if getattr(r, 'kind', '') == "percent":
                        anchor = getattr(r, 'anchor_price', None)
                        step = None
                        try:
                            step = float(getattr(r, 'value', 0.0)) / 100.0
                        except Exception:
                            step = None
                        if anchor is None:
                            cur = None
                            try:
                                if callable(get_lp):
                                    cur = await get_lp(r.symbol)
                            except Exception:
                                cur = None
                            anchor = cur
                        extra = ""
                        if anchor and step:
                            next_k = int(getattr(r, 'steps_hit', 0)) + 1
                            ups = downs = ""
                            if getattr(r, 'direction', 'both') in ('both', 'up'):
                                up_level = anchor * (1 + step * next_k)
                                ups = f"↑{_fmt(up_level)}"
                            if getattr(r, 'direction', 'both') in ('both', 'down'):
                                down_level = anchor * (1 - step * next_k)
                                downs = f"↓{_fmt(down_level)}"
                            if ups and downs:
                                extra = f" (\nAncla≈{_fmt(anchor)}\nAlerta: {ups}, {downs})\n"
                            elif ups:
                                extra = f" (\nAncla≈{_fmt(anchor)}\nAlerta: {ups})\n"
                            elif downs:
                                extra = f" (\nAncla≈{_fmt(anchor)}\nAlerta: {downs})\n"
                        else:
                            extra = " (ancla pendiente)"
                        lines.append(f"• [{r.id}] {r.symbol} {dir_} {r.value}%{extra}")
                    else:
                        lines.append(f"• [{r.id}] {r.symbol} {dir_} {r.value}\n")
                buttons = [[InlineKeyboardButton(text=f"❌ {r.id}", callback_data=f"ALP_DEL:{r.id}")] for r in
                           rules[:50]]
                kb = InlineKeyboardMarkup(inline_keyboard=buttons) if buttons else None
                await msg.answer("<b>Tus alertas:</b>\n\n" + "\n".join(lines), reply_markup=kb)
            except Exception as e:
                await msg.answer(f"Error listando alertas: {e}")

        @self.dp.callback_query(F.data.startswith("ALP_DEL:"))
        async def _alerts_delete(call: CallbackQuery):
            """Helper para alertas delete."""
            try:
                rid = call.data.split(":", 1)[1]
            except Exception:
                return await call.answer("Error.")
            deleter = getattr(self, "_alerts_delete", None)
            if not deleter:
                return await call.answer("No disponible.")
            cid = call.message.chat.id if call.message else call.from_user.id
            ok = await deleter(cid, rid)
            if ok:
                # Enviar confirmación visible en el chat además del toast del callback
                if call.message:
                    with contextlib.suppress(Exception):
                        await call.message.answer(f"✅ Alerta eliminada (id={rid})")
                await call.answer("Eliminada.")
            else:
                await call.answer("No encontrada.")

        # tareas en segundo plano: logger, sender y polling
        self._subs_log_task = asyncio.create_task(self._subscriptions_logger_loop())
        # iniciar sender loop
        if self._sender_task is None or self._sender_task.done():
            self._sender_task = asyncio.create_task(self._sender_loop())
        # iniciar scheduler Fear & Greed
        if self._fng_task is None or self._fng_task.done():
            self._fng_task = asyncio.create_task(self._fng_scheduler_loop())
        self._polling_task = asyncio.create_task(self.dp.start_polling(self.bot))

    async def _safe_send_once(self, chat_id: int, text: str, kwargs: Dict[str, Any]):
        """Helper para safe enviar once."""
        return await self.bot.send_message(chat_id, text, **kwargs)

    async def _safe_send(self, chat_id: int, text: str, kwargs: Optional[Dict[str, Any]] = None):
        """Helper para safe enviar."""
        if kwargs is None:
            kwargs = {"disable_web_page_preview": True}
        attempts = 0
        # Leer clave de hilo especial (si viene desde _enqueue)
        try:
            thread_key = kwargs.pop("_thread_key", None)
        except Exception:
            thread_key = None
        while True:
            attempts += 1
            # rate limit por chat
            now = time.monotonic()
            last = self._per_chat_last_send.get(chat_id, 0.0)
            wait_chat = self._per_chat_spacing - (now - last)
            if wait_chat > 0:
                await asyncio.sleep(wait_chat)
            # pequeño espaciamiento global
            await asyncio.sleep(self._global_min_spacing)
            try:
                # Si hay hilo, inyectar reply_to_message_id al último del hilo salvo que ya esté definido
                send_kwargs = dict(kwargs or {})
                if thread_key:
                    try:
                        last_id = self._last_msg_by_chat_thread.get(chat_id, {}).get(thread_key)
                    except Exception:
                        last_id = None
                    if last_id is not None and "reply_to_message_id" not in send_kwargs:
                        send_kwargs["reply_to_message_id"] = last_id
                # Fallback: si el mensaje excede el límite de Telegram, enviarlo como .txt
                try:
                    text_str = str(text or "")
                except Exception:
                    text_str = ""
                if len(text_str) > 4096:
                    # Preparar documento en memoria
                    base_name = thread_key or "mensaje"
                    safe_base = re.sub(r"[^A-Za-z0-9_.-]", "_", base_name)
                    if not safe_base:
                        safe_base = "mensaje"
                    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
                    filename = f"{safe_base}_{timestamp}.txt"
                    try:
                        payload = text_str.encode("utf-8")
                    except Exception:
                        payload = text_str.encode("utf-8", errors="replace")
                    document = BufferedInputFile(payload, filename=filename)
                    # Construir kwargs válidos para documento (sin parse_mode ni opciones de link preview)
                    doc_kwargs = {k: v for k, v in send_kwargs.items() if
                                  k not in ("parse_mode", "disable_web_page_preview", "link_preview_options")}
                    caption = "El mensaje excedía el límite de 4096 caracteres y se adjunta como archivo de texto."
                    msg = await self.bot.send_document(chat_id, document=document, caption=caption, **doc_kwargs)
                else:
                    msg = await self._safe_send_once(chat_id, text, send_kwargs)
                self._per_chat_last_send[chat_id] = time.monotonic()
                # Guardar nuevo último message_id para el hilo
                if thread_key and msg is not None:
                    try:
                        mid = getattr(msg, "message_id", None)
                        if isinstance(mid, int):
                            self._last_msg_by_chat_thread.setdefault(chat_id, {})[thread_key] = mid
                    except Exception:
                        pass
                return
            except TelegramRetryAfter as e:
                ra = float(getattr(e, "retry_after", 1.0))
                logging.warning(f"[Telegram] FloodWait para chat {chat_id}: retry_after={ra}s")
                await asyncio.sleep(ra + 0.1)
            except TelegramForbiddenError:
                # usuario bloqueó al bot u otros permisos
                self.chat_ids.discard(chat_id)
                with contextlib.suppress(Exception):
                    self.subscriptions.pop(chat_id, None)
                logging.warning(f"[Telegram] Chat {chat_id} removido (forbidden/bot blocked)")
                return
            except TelegramNetworkError as e:
                if attempts <= 3:
                    backoff = 0.5 * attempts
                    logging.warning(
                        f"[Telegram] Network error (attempt {attempts}) chat {chat_id}: {e}. Retry in {backoff}s")
                    await asyncio.sleep(backoff)
                    continue
                logging.warning(f"[Telegram] Network error dando por fallido chat {chat_id}: {e}")
                return
            except TelegramBadRequest as e:
                # Mejor diagnóstico y reintento sin formato HTML si es error de entidades
                err = str(e)
                # Log con vista previa del texto (truncado) y modo de parseo
                try:
                    pmode = kwargs.get("parse_mode") if isinstance(kwargs, dict) else None
                except Exception:
                    pmode = None
                preview = (text or "")
                preview = preview.replace("\n", "\\n")
                if len(preview) > 240:
                    preview = preview[:240] + "…"
                logging.warning(
                    f"[Telegram] BadRequest enviando a {chat_id} (parse_mode={pmode or 'HTML(default)'}): {err}. Preview='{preview}'")
                low = err.lower()
                # Si el mensaje es demasiado largo, enviarlo como archivo de texto
                if ("message is too long" in low) or ("too long" in low):
                    try:
                        text_str = str(text or "")
                    except Exception:
                        text_str = ""
                    base_name = thread_key or "mensaje"
                    safe_base = re.sub(r"[^A-Za-z0-9_.-]", "_", base_name)
                    if not safe_base:
                        safe_base = "mensaje"
                    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
                    filename = f"{safe_base}_{timestamp}.txt"
                    try:
                        payload = text_str.encode("utf-8")
                    except Exception:
                        payload = text_str.encode("utf-8", errors="replace")
                    document = BufferedInputFile(payload, filename=filename)
                    retry_kwargs_doc = dict(kwargs or {})
                    # aplicar reply_to si corresponde
                    if thread_key:
                        with contextlib.suppress(Exception):
                            last_id = self._last_msg_by_chat_thread.get(chat_id, {}).get(thread_key)
                            if last_id is not None and "reply_to_message_id" not in retry_kwargs_doc:
                                retry_kwargs_doc["reply_to_message_id"] = last_id
                    # asegurar que parse_mode y link preview no se pasen para documentos
                    retry_kwargs_doc.pop("parse_mode", None)
                    retry_kwargs_doc.pop("disable_web_page_preview", None)
                    retry_kwargs_doc.pop("link_preview_options", None)
                    caption = "El mensaje excedía el límite de 4096 caracteres y se adjunta como archivo de texto."
                    try:
                        msg_doc = await self.bot.send_document(chat_id, document=document, caption=caption,
                                                               **retry_kwargs_doc)
                        self._per_chat_last_send[chat_id] = time.monotonic()
                        if thread_key and msg_doc is not None:
                            with contextlib.suppress(Exception):
                                mid_doc = getattr(msg_doc, "message_id", None)
                                if isinstance(mid_doc, int):
                                    self._last_msg_by_chat_thread.setdefault(chat_id, {})[thread_key] = mid_doc
                        return
                    except Exception as e_doc:
                        logging.warning(f"[Telegram] Fallback a documento falló para {chat_id}: {e_doc}")
                        return
                if "can't parse entities" in low or "can\'t parse entities" in low or "parse entities" in low:
                    # Reintentar una vez sin parse_mode (texto plano)
                    try:
                        retry_kwargs = dict(kwargs or {})
                        retry_kwargs["parse_mode"] = None
                        retry_kwargs.setdefault("disable_web_page_preview", True)
                        # Respetar reply_to en fallback
                        if thread_key:
                            try:
                                last_id = self._last_msg_by_chat_thread.get(chat_id, {}).get(thread_key)
                            except Exception:
                                last_id = None
                            if last_id is not None and "reply_to_message_id" not in retry_kwargs:
                                retry_kwargs["reply_to_message_id"] = last_id
                        msg2 = await self._safe_send_once(chat_id, text, retry_kwargs)
                        self._per_chat_last_send[chat_id] = time.monotonic()
                        # Actualizar hilo con el nuevo message_id
                        if thread_key and msg2 is not None:
                            try:
                                mid2 = getattr(msg2, "message_id", None)
                                if isinstance(mid2, int):
                                    self._last_msg_by_chat_thread.setdefault(chat_id, {})[thread_key] = mid2
                            except Exception:
                                pass
                        logging.warning(
                            f"[Telegram] Reenvío sin formato exitoso a {chat_id} tras BadRequest de entidades")
                        return
                    except Exception as e2:
                        logging.warning(f"[Telegram] Fallback sin formato falló para {chat_id}: {e2}")
                        return
                # Si el problema es que el mensaje a responder no existe, reintentar sin reply_to
                if ("reply message not found" in low) or ("message to reply not found" in low) or (
                        "reply to message" in low and "not found" in low) or ("message_id_invalid" in low):
                    try:
                        retry_kwargs2 = dict(kwargs or {})
                        # quitar reply explícito si venía desde el caller
                        retry_kwargs2.pop("reply_to_message_id", None)
                        # enviar SIN auto-reply threading (bypass): llamar _safe_send_once directamente
                        msg3 = await self._safe_send_once(chat_id, text, retry_kwargs2)
                        self._per_chat_last_send[chat_id] = time.monotonic()
                        # Actualizar el id del hilo al nuevo mensaje para futuras respuestas
                        if thread_key and msg3 is not None:
                            with contextlib.suppress(Exception):
                                mid3 = getattr(msg3, "message_id", None)
                                if isinstance(mid3, int):
                                    self._last_msg_by_chat_thread.setdefault(chat_id, {})[thread_key] = mid3
                        logging.warning(f"[Telegram] Reply target faltante. Enviado como mensaje nuevo a {chat_id}.")
                        return
                    except Exception as e3:
                        logging.warning(f"[Telegram] Fallback sin reply falló para {chat_id}: {e3}")
                        return
                return
            except Exception:
                logging.exception(f"[Telegram] Error inesperado enviando a {chat_id}")
                return

    async def _sender_loop(self):
        """Helper para sender loop."""
        while True:
            chat_id, text, kwargs = await self._out_q.get()
            try:
                await self._safe_send(chat_id, text, kwargs)
            finally:
                self._out_q.task_done()

    async def _enqueue(self, chat_id: int, text: str, kwargs: Optional[Dict[str, Any]] = None):
        # Evitar bloqueo total si la cola está llena; hacer put con espera corta
        """Helper para enqueue."""
        try:
            kw = dict(kwargs or {})
            # Asegurar comportamiento consistente
            if "disable_web_page_preview" not in kw:
                kw["disable_web_page_preview"] = True
            # Autodetección simple: si el texto parece contener operadores con '<' o '>' que no son HTML,
            # forzar modo texto plano para evitar errores de parseo de entidades de Telegram.
            if "parse_mode" not in kw:
                t = str(text or "")
                risky = False
                if ("<" in t) or (">" in t):
                    # Patrones típicos de comparaciones/operadores que rompen HTML
                    if (" < " in t) or (" > " in t) or ("<=" in t) or (">=" in t) or t.strip().endswith(
                            "<") or t.strip().startswith(">"):
                        risky = True
                if risky:
                    kw["parse_mode"] = None
            await self._out_q.put((chat_id, text, kw))
        except Exception:
            # fallback
            await self._out_q.put((chat_id, text, kwargs or {"disable_web_page_preview": True}))

    async def _flush_buf(self, chat_id: int):
        """Helper para flush buf."""
        await asyncio.sleep(self._buf_window)
        lines = self._buf.pop(chat_id, None) or []
        if not lines:
            return
        # Coalescer mensajes de "Condición de mercado" eliminando encabezado/aviso repetidos
        if len(lines) > 1:
            try:
                from bot.config import MARKET_CONDITION_DISCLAIMER_HTML as _DISC
            except Exception:
                _DISC = None
            header = "📊 <b>Condición de mercado</b>"
            cleaned_blocks: List[str] = []
            for raw in lines:
                t = str(raw or "").strip()
                # Quitar encabezado (primera línea) si está presente
                if t.startswith(header):
                    nl = t.find("\n")
                    t = t[nl + 1:] if nl != -1 else ""
                # Quitar aviso/disclaimer si está presente (y espacios previos)
                if _DISC:
                    idx = t.rfind(_DISC)
                    if idx != -1:
                        t = t[:idx]
                        t = t.rstrip()
                t = t.strip()
                if t:
                    cleaned_blocks.append(t)
            if cleaned_blocks:
                sep = "\n----------------------------------\n"
                body = sep.join(cleaned_blocks)
                text = header + "\n\n" + body
                if _DISC:
                    text += "\n\n" + _DISC
            else:
                text = "\n\n".join(lines)
        else:
            text = "\n\n".join(lines)
        await self._enqueue(chat_id, text)

    async def _send_coalesced(self, chat_id: int, text: str):
        """Helper para enviar coalesced."""
        bucket = self._buf.setdefault(chat_id, [])
        bucket.append(text)
        task = self._buf_task.get(chat_id)
        if task and not task.done():
            return
        self._buf_task[chat_id] = asyncio.create_task(self._flush_buf(chat_id))

    def _is_coalescable(self, text: str) -> bool:
        # Coalescer sólo "Condición de mercado"
        """Helper para is coalescable."""
        try:
            return text.strip().startswith("📊 <b>Condición de mercado</b>")
        except Exception:
            return False

    async def send_text(self, text: str):
        """Envía un texto a todos los chats suscritos.

        Args:
            text: Contenido a enviar (puede incluir HTML si el bot lo permite).
        """
        if not self.bot or not self.chat_ids:
            return
        # Evita broadcast global de "Condición de mercado"
        try:
            t = str(text or "").strip()
            if t.startswith("📊 <b>Condición de mercado</b>"):
                return
        except Exception:
            pass
        for cid in list(self.chat_ids):
            # broadcast: no coalescamos
            await self._enqueue(cid, text)

    async def send_for(self, symbol: str, interval: str, text: str):
        """Envía un texto sólo a los usuarios suscritos a (symbol, interval).

        Args:
            symbol: Símbolo, se normaliza a mayúsculas.
            interval: Timeframe interno (por ej. "15m", "1h", "4h", "1d", "1w", "1M").
            text: Mensaje a enviar.
        """
        if not self.bot:
            return
        sym = (symbol or "").upper()
        iv = interval
        target_ids = [uid for uid, subs in self.subscriptions.items() if (sym, iv) in subs]
        if not target_ids:
            return
        coalesce = self._is_coalescable(text)
        if coalesce:
            # Filtrar por preferencia del usuario para mercado ON/OFF (default=False)
            target_ids = [cid for cid in target_ids if bool(self.user_market_updates_enabled.get(cid, False))]
        for cid in target_ids:
            if coalesce:
                await self._send_coalesced(cid, text)
            else:
                await self._enqueue(cid, text)

    async def send_to_chat(self, chat_id: int, text: str):
        """Envía un mensaje a un chat específico usando la cola y rate limiting."""
        await self._enqueue(chat_id, text)

    async def send_to_chat_thread(self, chat_id: int, thread_key: str, text: str):
        """Envía un mensaje a un chat usando reply threading por clave (SYM+TF, etc.)."""
        await self._enqueue(chat_id, text, {"_thread_key": str(thread_key) if thread_key is not None else ""})

    # ---- Envío de fotos (imágenes) ----
    async def _safe_send_photo(self, chat_id: int, photo_path: str, kwargs: Optional[Dict[str, Any]] = None):
        """Helper para safe enviar photo."""
        if not self.bot:
            return
        attempts = 0
        if kwargs is None:
            kwargs = {}
        # extraer clave de hilo
        try:
            thread_key = kwargs.pop("_thread_key", None)
        except Exception:
            thread_key = None
        while True:
            attempts += 1
            # rate limit por chat (reutilizar spacing de textos)
            now = time.monotonic()
            last = self._per_chat_last_send.get(chat_id, 0.0)
            wait_chat = self._per_chat_spacing - (now - last)
            if wait_chat > 0:
                await asyncio.sleep(wait_chat)
            await asyncio.sleep(self._global_min_spacing)
            try:
                send_kwargs = dict(kwargs or {})
                if thread_key:
                    try:
                        last_id = self._last_msg_by_chat_thread.get(chat_id, {}).get(thread_key)
                    except Exception:
                        last_id = None
                    if last_id is not None and "reply_to_message_id" not in send_kwargs:
                        send_kwargs["reply_to_message_id"] = last_id
                # Si hay caption y no se especificó parse_mode, usar HTML por defecto
                try:
                    if send_kwargs.get("caption") and ("parse_mode" not in send_kwargs):
                        send_kwargs["parse_mode"] = "HTML"
                except Exception:
                    pass
                msg = await self.bot.send_photo(chat_id, FSInputFile(photo_path), **send_kwargs)
                self._per_chat_last_send[chat_id] = time.monotonic()
                if thread_key and msg is not None:
                    with contextlib.suppress(Exception):
                        mid = getattr(msg, "message_id", None)
                        if isinstance(mid, int):
                            self._last_msg_by_chat_thread.setdefault(chat_id, {})[thread_key] = mid
                return
            except TelegramRetryAfter as e:
                ra = float(getattr(e, "retry_after", 1.0))
                logging.warning(f"[Telegram] FloodWait (photo) chat {chat_id}: retry_after={ra}s")
                await asyncio.sleep(ra + 0.1)
            except TelegramBadRequest as e:
                err = str(e)
                low = err.lower()
                # Si falla por entidades, reintentar una vez sin formato
                if ("can't parse entities" in low) or ("can\'t parse entities" in low) or ("parse entities" in low):
                    try:
                        retry_kwargs = dict(kwargs or {})
                        # resolver reply_to nuevamente
                        if thread_key:
                            try:
                                last_id = self._last_msg_by_chat_thread.get(chat_id, {}).get(thread_key)
                            except Exception:
                                last_id = None
                            if last_id is not None and "reply_to_message_id" not in retry_kwargs:
                                retry_kwargs["reply_to_message_id"] = last_id
                        retry_kwargs["parse_mode"] = None
                        msg2 = await self.bot.send_photo(chat_id, FSInputFile(photo_path), **retry_kwargs)
                        self._per_chat_last_send[chat_id] = time.monotonic()
                        if thread_key and msg2 is not None:
                            with contextlib.suppress(Exception):
                                mid2 = getattr(msg2, "message_id", None)
                                if isinstance(mid2, int):
                                    self._last_msg_by_chat_thread.setdefault(chat_id, {})[thread_key] = mid2
                        return
                    except Exception:
                        logging.exception("[Telegram] Fallback foto sin formato falló para %s", chat_id)
                        return
                # Reply objetivo no existe → reenviar sin reply_to
                if ("reply message not found" in low) or ("message to reply not found" in low) or (
                        "reply to message" in low and "not found" in low) or ("message_id_invalid" in low):
                    try:
                        retry_kwargs2 = dict(kwargs or {})
                        retry_kwargs2.pop("reply_to_message_id", None)
                        msg3 = await self.bot.send_photo(chat_id, FSInputFile(photo_path), **retry_kwargs2)
                        self._per_chat_last_send[chat_id] = time.monotonic()
                        if thread_key and msg3 is not None:
                            with contextlib.suppress(Exception):
                                mid3 = getattr(msg3, "message_id", None)
                                if isinstance(mid3, int):
                                    self._last_msg_by_chat_thread.setdefault(chat_id, {})[thread_key] = mid3
                        logging.warning("[Telegram] Reply target faltante (foto). Enviada como nueva.")
                        return
                    except Exception:
                        logging.exception("[Telegram] Fallback foto sin reply falló para %s", chat_id)
                        return
                logging.exception("[Telegram] BadRequest enviando foto a %s: %s", chat_id, err)
                return
            except (TelegramForbiddenError, TelegramNetworkError):
                # registrar y salir para no bloquear; fotos no críticas
                logging.exception("[Telegram] Error enviando foto a %s", chat_id)
                return
            except Exception:
                logging.exception("[Telegram] Error inesperado enviando foto a %s", chat_id)
                return

    async def send_photo_to_chat(self, chat_id: int, photo_path: str, caption: Optional[str] = None):
        """Realiza la operación enviar photo to chat."""
        kw: Dict[str, Any] = {}
        if caption:
            kw["caption"] = caption
        await self._safe_send_photo(chat_id, photo_path, kw)

    async def send_photo_to_chat_thread(self, chat_id: int, thread_key: str, photo_path: str,
                                        caption: Optional[str] = None):
        """Realiza la operación enviar photo to chat hilo."""
        kw: Dict[str, Any] = {"_thread_key": str(thread_key) if thread_key is not None else ""}
        if caption:
            kw["caption"] = caption
        await self._safe_send_photo(chat_id, photo_path, kw)

    async def _safe_send_media_group(self, chat_id: int, media: List[InputMediaPhoto],
                                     kwargs: Optional[Dict[str, Any]] = None):
        """Helper para safe enviar media group."""
        if not self.bot:
            return
        attempts = 0
        if kwargs is None:
            kwargs = {}
        # extraer clave de hilo
        try:
            thread_key = kwargs.pop("_thread_key", None)
        except Exception:
            thread_key = None
        while True:
            attempts += 1
            now = time.monotonic()
            last = self._per_chat_last_send.get(chat_id, 0.0)
            wait_chat = self._per_chat_spacing - (now - last)
            if wait_chat > 0:
                await asyncio.sleep(wait_chat)
            await asyncio.sleep(self._global_min_spacing)
            try:
                send_kwargs = dict(kwargs or {})
                if thread_key:
                    try:
                        last_id = self._last_msg_by_chat_thread.get(chat_id, {}).get(thread_key)
                    except Exception:
                        last_id = None
                    if last_id is not None and "reply_to_message_id" not in send_kwargs:
                        send_kwargs["reply_to_message_id"] = last_id
                msgs = await self.bot.send_media_group(chat_id, media, **send_kwargs)
                self._per_chat_last_send[chat_id] = time.monotonic()
                if thread_key and msgs:
                    with contextlib.suppress(Exception):
                        # Guardar el id del PRIMER elemento del álbum como ancla del hilo,
                        # para que las futuras respuestas apunten a la primera imagen, no a la última.
                        mid = getattr(msgs[0], "message_id", None)
                        if isinstance(mid, int):
                            self._last_msg_by_chat_thread.setdefault(chat_id, {})[thread_key] = mid
                return
            except TelegramRetryAfter as e:
                ra = float(getattr(e, "retry_after", 1.0))
                logging.warning(f"[Telegram] FloodWait (album) chat {chat_id}: retry_after={ra}s")
                await asyncio.sleep(ra + 0.1)
            except TelegramBadRequest as e:
                err = str(e)
                low = err.lower()
                # Si falla por entities/HTML, volver a intentar sin parse_mode
                if ("can't parse entities" in low) or ("can\'t parse entities" in low) or ("parse entities" in low):
                    try:
                        retry_kwargs = dict(kwargs or {})
                        if thread_key:
                            try:
                                last_id = self._last_msg_by_chat_thread.get(chat_id, {}).get(thread_key)
                            except Exception:
                                last_id = None
                            if last_id is not None and "reply_to_message_id" not in retry_kwargs:
                                retry_kwargs["reply_to_message_id"] = last_id
                        retry_kwargs["parse_mode"] = None
                        await self.bot.send_media_group(chat_id, media, **retry_kwargs)
                        self._per_chat_last_send[chat_id] = time.monotonic()
                        return
                    except Exception:
                        logging.exception("[Telegram] Fallback album sin formato falló para %s", chat_id)
                        return
                # Reply objetivo no existe → reenviar sin reply_to
                if ("reply message not found" in low) or ("message to reply not found" in low) or (
                        "reply to message" in low and "not found" in low) or ("message_id_invalid" in low):
                    try:
                        retry_kwargs2 = dict(kwargs or {})
                        retry_kwargs2.pop("reply_to_message_id", None)
                        await self.bot.send_media_group(chat_id, media, **retry_kwargs2)
                        self._per_chat_last_send[chat_id] = time.monotonic()
                        logging.warning("[Telegram] Reply target faltante (album). Enviado como nuevo.")
                        return
                    except Exception:
                        logging.exception("[Telegram] Fallback album sin reply falló para %s", chat_id)
                        return
                logging.exception("[Telegram] BadRequest enviando album a %s: %s", chat_id, err)
                return
            except (TelegramForbiddenError, TelegramNetworkError):
                logging.exception("[Telegram] Error enviando album a %s", chat_id)
                return
            except Exception:
                logging.exception("[Telegram] Error inesperado enviando album a %s", chat_id)
                return

    async def create_and_send_trade_card(self, chat_id: int, ev: Dict[str, Any], thread_key: Optional[str] = None,
                                         caption: Optional[str] = None):
        """Realiza la operación create and enviar trade tarjeta."""
        try:
            sym = ev.get('symbol') or "?"
            side_raw = str(ev.get('side') or '').lower()
            side_disp = 'Long' if side_raw == 'long' else (
                'Short' if side_raw == 'short' else str(ev.get('side') or ''))
            meta = ev.get('meta') or {}
            entry = float(ev.get('entry')) if ev.get('entry') is not None else None
            _exit_or_price = ev.get('exit') if ev.get('exit') is not None else ev.get('price')
            exitp = float(_exit_or_price) if _exit_or_price is not None else None
            lev = None
            try:
                lv = (meta or {}).get('leverage')
                lev = float(lv) if lv is not None else None
            except Exception:
                lev = None
            # detectar categoría del mercado (linear=futuros, spot otherwise)
            cat = None
            try:
                cat = str((meta or {}).get('category') or (ev.get('order') or {}).get('category') or '').lower()
            except Exception:
                cat = None
            # Si es SPOT, queremos que la tarjeta muestre "SPOT" (sin apalancamiento)
            if cat and cat != 'linear':
                side_disp = 'SPOT'
            tf = (meta or {}).get('interval') or 'ALL'
            # ROI (%)
            roi = 0.0
            try:
                if entry and exitp and entry > 0 and exitp > 0:
                    if side_raw == 'short':
                        roi = (entry - exitp) / entry * 100.0
                    else:
                        roi = (exitp - entry) / entry * 100.0
            except Exception:
                roi = 0.0
            # Ajustar ROI por leverage si es futuros (linear)
            try:
                if cat == 'linear':
                    l = float(lev) if lev is not None else 1.0
                    if l < 1:
                        l = 1.0
                    roi = roi * l
            except Exception:
                pass
            # Duración
            dur_text = None
            try:
                ent_t = (meta or {}).get('entry_at')
                ext_t = (meta or {}).get('exit_at') or ev.get('closed_at')
                # Fallback a ahora si no hay salida (p. ej., TP parcial)
                if ent_t and not ext_t:
                    ext_t = int(time.time())
                if ent_t and ext_t:
                    et = int(ent_t)
                    xt = int(ext_t)
                    if et > 10_000_000_000:
                        et //= 1000
                    if xt > 10_000_000_000:
                        xt //= 1000
                    sec = max(0, xt - et)
                    # Formato español: "30 minutos" o "HH:MM horas"
                    m, s = divmod(sec, 60)
                    h, m = divmod(m, 60)
                    d, h = divmod(h, 24)
                    if d > 0:
                        dur_text = f"{d}d {h:02d}:{m:02d} horas"
                    elif h > 0:
                        dur_text = f"{h:02d}:{m:02d} horas"
                    else:
                        dur_text = f"{m} minutos"
            except Exception:
                dur_text = None
            # Salida de archivo único por tiempo
            out_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
            ts = int(time.time())
            safe_sym = str(sym).replace("/", "_").replace(":", "_")
            outfile = os.path.join(out_dir, f"trade_card_{safe_sym}_{ts}.png")
            # Definir mensaje del card con motivo si aplica
            try:
                reason_key = str((ev.get('reason') or '')).upper()
                reason_h = {
                    'TRAIL_STOP': 'Trailing stop',
                    'OPPOSITE_CONDITION': 'Condición contraria',
                    'CLOSE_CONDITION': 'Condición de cierre',
                }.get(reason_key)
                if not reason_h:
                    side_ev = str(ev.get('side') or '').lower()
                    if side_ev == 'long':
                        if bool(ev.get('cond_short')):
                            reason_h = 'Condición contraria'
                        elif bool(ev.get('close_long')):
                            reason_h = 'Condición de cierre'
                    elif side_ev == 'short':
                        if bool(ev.get('cond_long')):
                            reason_h = 'Condición contraria'
                        elif bool(ev.get('close_short')):
                            reason_h = 'Condición de cierre'
                card_msg = f"Cierre: {reason_h}" if reason_h else "Trade 100% automatizado."
            except Exception:
                card_msg = "Trade 100% automatizado."
            # Generar
            path = generate_trade_card_with_icons(
                symbol=str(sym),
                side=side_disp or "",
                leverage=float(lev) if lev is not None else 1.0,
                roi_pct=float(roi),
                entry_price=float(entry) if entry is not None else 0.0,
                current_price=float(exitp) if exitp is not None else 0.0,
                timeframe=str(tf),
                bot_msg=card_msg,
                outfile=outfile,
                duration_text=dur_text,
            )
            # Enviar foto
            if thread_key:
                await self.send_photo_to_chat_thread(chat_id, thread_key, path, caption=caption)
            else:
                await self.send_photo_to_chat(chat_id, path, caption=caption)
            # opcionalmente, limpiar archivo
            with contextlib.suppress(Exception):
                os.remove(path)
        except Exception:
            logging.exception("No se pudo crear/enviar trade card")

    async def create_and_send_candle_chart(self, chat_id: int, ev: Dict[str, Any], thread_key: Optional[str] = None,
                                           caption: Optional[str] = None):
        """Realiza la operación create and enviar candle gráfico."""
        try:
            t_ev = str((ev or {}).get('type') or '').upper()
            if t_ev in ('TP_PARTIAL', 'TRAIL_STOP'):
                # Para TP/Trailing, enviar álbum (gráfica + card) en un solo mensaje
                if hasattr(self, 'create_and_send_close_album'):
                    await self.create_and_send_close_album(chat_id, ev, thread_key, caption=caption)
                    return
            sym = ev.get('symbol') or "?"
            meta = ev.get('meta') or {}
            tf = (meta or {}).get('interval') or ev.get('interval') or 'ALL'
            # categoría de mercado
            cat = None
            try:
                cat = str((meta or {}).get('category') or (ev.get('order') or {}).get('category') or '').lower()
            except Exception:
                cat = None
            if not cat:
                cat = 'spot'
            # timestamps de entrada/salida
            entry_ts = (meta or {}).get('entry_at')
            if entry_ts is not None:
                try:
                    et = int(entry_ts)
                    if et < 10_000_000_000:
                        et *= 1000
                except Exception:
                    et = None
            else:
                et = None
            entry_price = ev.get('entry')
            if entry_price is None:
                entry_price = (meta or {}).get('entry')
            try:
                entry_price = float(entry_price) if entry_price is not None else None
            except Exception:
                entry_price = None
            if entry_price is None:
                try:
                    entry_price = float(ev.get('price')) if ev.get('type') in ('BUY', 'SELL') else None
                except Exception:
                    entry_price = None

            exit_ts = (meta or {}).get('exit_at') or ev.get('closed_at')
            if exit_ts is not None:
                try:
                    xt = int(exit_ts)
                    if xt < 10_000_000_000:
                        xt *= 1000
                except Exception:
                    xt = None
            else:
                xt = None
            exit_price = ev.get('exit') or ev.get('price')

            side_raw = str(ev.get('side') or '').lower()
            if not side_raw and ev.get('type') in ('BUY', 'SELL'):
                side_raw = 'long' if ev.get('type') == 'BUY' else 'short'
            if cat and cat != 'linear':
                side_for_label = 'spot'
            else:
                side_for_label = side_raw or None

            entry_tuple = (et, float(entry_price)) if (et and entry_price) else None
            exit_tuple = (int(xt), float(exit_price)) if (xt and exit_price) else None

            # Traer velas de forma asíncrona para evitar bloqueos de event loop
            candles = None
            try:
                tf_api = INTERVAL_MAP.get(str(tf), str(tf))
            except Exception:
                tf_api = str(tf)
            try:
                candles = await fetch_ohlcv(cat, str(sym), str(tf_api), limit=200)
            except Exception:
                candles = None

            # Si el evento es de APERTURA, NO dibujar salida (evitar etiquetas superpuestas)
            ev_type = str(ev.get('type') or '').upper()
            if ev_type in ('BUY', 'SELL'):
                exit_tuple = None

            if not candles:
                # Responder de forma amable y no bloquear el flujo
                try:
                    await self.send_to_chat(chat_id, f"No se encontraron velas para {sym} {tf}. Revisa mercado/TF.")
                except Exception:
                    pass
                return

            # Calcular niveles TP1/TP2/Trailing cuando haya precio de entrada
            tp1_price = tp2_price = trail_price = None
            try:
                ent = float(entry_price) if entry_price is not None else None
                if ent is not None and ent > 0:
                    side_l_s = str(side_raw or '').lower()
                    m = meta or {}
                    # leer configuración desde meta; si falta, intentar settings globales
                    s_settings = None
                    if hasattr(self, 'get_current_settings') and callable(self.get_current_settings):
                        try:
                            s_settings = await self.get_current_settings()
                        except Exception:
                            s_settings = None

                    def _get_pct(key: str, dflt: float) -> float:
                        """Helper para obtener porcentaje."""
                        try:
                            if key in m and m[key] is not None:
                                return float(m[key])
                            if isinstance(s_settings, dict):
                                v = s_settings.get(key)
                                if v is not None:
                                    return float(v)
                        except Exception:
                            pass
                        return dflt

                    tp1_pct = _get_pct('tp1_pct', 0.02)
                    tp2_pct = _get_pct('tp2_pct', 0.05)
                    trailing_type = str(m.get('trailing_type', 'percent')).lower()
                    trail_pct = _get_pct('trail_pct', 0.015)
                    chand_k = float(m.get('chandelier_k', 3.0)) if m.get('chandelier_k') is not None else 3.0
                    atr_entry = m.get('atr') if m.get('atr') is not None else m.get('atr_entry')
                    try:
                        atr_entry = float(atr_entry) if atr_entry is not None else None
                    except Exception:
                        atr_entry = None

                    if side_l_s == 'short':
                        tp1_price = ent * (1.0 - tp1_pct)
                        tp2_price = ent * (1.0 - tp2_pct)
                        if trailing_type == 'percent':
                            trail_price = ent * (1.0 + trail_pct)
                        else:
                            trail_price = (ent + chand_k * atr_entry) if atr_entry is not None else None
                    else:  # long (incluye spot)
                        tp1_price = ent * (1.0 + tp1_pct)
                        tp2_price = ent * (1.0 + tp2_pct)
                        if trailing_type == 'percent':
                            trail_price = ent * (1.0 - trail_pct)
                        else:
                            trail_price = (ent - chand_k * atr_entry) if atr_entry is not None else None
            except Exception:
                tp1_price = tp2_price = trail_price = None

            # Si meta ya tiene un trail_stop (p. ej., inicial desde EMA55), preferirlo para graficar
            try:
                tr_meta = (meta or {}).get('trail_stop')
                if tr_meta is not None:
                    trail_price = float(tr_meta)
            except Exception:
                pass

            # Si es un update de trailing, usar el nivel dinámico del evento y etiqueta especial
            trail_label = None
            try:
                t_ev2 = str((ev or {}).get('type') or '').upper()
                if t_ev2 == 'TRAIL_UPDATE':
                    trv = ev.get('trail')
                    if trv is not None:
                        trail_price = float(trv)
                        trail_label = 'Nuevo trailing!'
            except Exception:
                pass

            # Determinar si hay que mostrar min/max en la leyenda
            show_minmax = (str((ev or {}).get('type') or '').upper() == 'CLOSE') or bool(
                (meta or {}).get('_chart_on_demand'))
            path = generate_candle_chart(
                symbol=str(sym),
                interval=str(tf),
                category=str(cat or 'spot'),
                limit=50,
                entry=entry_tuple,
                exit=exit_tuple,
                side=side_for_label,
                candles=candles,
                tp1=tp1_price,
                tp2=tp2_price,
                trail=trail_price,
                trail_label=trail_label,
                show_minmax=show_minmax,
            )
            if thread_key:
                await self.send_photo_to_chat_thread(chat_id, thread_key, path, caption=caption)
            else:
                await self.send_photo_to_chat(chat_id, path, caption=caption)
            with contextlib.suppress(Exception):
                os.remove(path)
        except Exception:
            logging.exception("No se pudo crear/enviar candle chart")

    async def create_and_send_close_album(self, chat_id: int, ev: Dict[str, Any], thread_key: Optional[str] = None,
                                          caption: Optional[str] = None):
        """Genera la gráfica de velas y la trade card y las envía juntas como un álbum con una sola descripción.
        - La caption (mensaje de cierre) se adjunta solo al primer elemento del álbum.
        - Usa reply threading si se proporciona thread_key.
        - Limpia archivos temporales al finalizar.
        """
        chart_path = None
        card_path = None
        try:
            # 1) Construir gráfica (reutiliza la lógica de create_and_send_candle_chart, pero solo obtiene la ruta)
            sym = ev.get('symbol') or "?"
            meta = ev.get('meta') or {}
            tf = (meta or {}).get('interval') or ev.get('interval') or 'ALL'
            cat = None
            try:
                cat = str((meta or {}).get('category') or (ev.get('order') or {}).get('category') or '').lower()
            except Exception:
                cat = None
            if not cat:
                cat = 'spot'
            entry_ts = (meta or {}).get('entry_at')
            if entry_ts is not None:
                try:
                    et = int(entry_ts)
                    if et < 10_000_000_000:
                        et *= 1000
                except Exception:
                    et = None
            else:
                et = None
            entry_price = ev.get('entry') if ev.get('entry') is not None else (meta or {}).get('entry')
            try:
                entry_price = float(entry_price) if entry_price is not None else None
            except Exception:
                entry_price = None
            exit_ts = (meta or {}).get('exit_at') or ev.get('closed_at')
            if exit_ts is not None:
                try:
                    xt = int(exit_ts)
                    if xt < 10_000_000_000:
                        xt *= 1000
                except Exception:
                    xt = None
            else:
                xt = None
            exit_price = ev.get('exit') or ev.get('price')
            side_raw = str(ev.get('side') or '').lower()
            if not side_raw and ev.get('type') in ('BUY', 'SELL'):
                side_raw = 'long' if ev.get('type') == 'BUY' else 'short'
            side_for_label = 'spot' if (cat and cat != 'linear') else (side_raw or None)
            entry_tuple = (et, float(entry_price)) if (et and entry_price) else None
            exit_tuple = (int(xt), float(exit_price)) if (xt and exit_price) else None
            # Traer velas
            candles = None
            try:
                tf_api = INTERVAL_MAP.get(str(tf), str(tf))
            except Exception:
                tf_api = str(tf)
            try:
                candles = await fetch_ohlcv(cat, str(sym), str(tf_api), limit=200)
            except Exception:
                candles = None
            if candles:
                # Calcular niveles TP/Trailing si aplica
                tp1_price = tp2_price = trail_price = None
                try:
                    ent = float(entry_price) if entry_price is not None else None
                    if ent is not None and ent > 0:
                        side_l_s = str(side_raw or '').lower()
                        m = meta or {}
                        s_settings = None
                        if hasattr(self, 'get_current_settings') and callable(self.get_current_settings):
                            try:
                                s_settings = await self.get_current_settings()
                            except Exception:
                                s_settings = None

                        def _get_pct(key: str, dflt: float) -> float:
                            """Helper para obtener porcentaje."""
                            try:
                                if key in m and m[key] is not None:
                                    return float(m[key])
                                if isinstance(s_settings, dict):
                                    v = s_settings.get(key)
                                    if v is not None:
                                        return float(v)
                            except Exception:
                                pass
                            return dflt

                        tp1_pct = _get_pct('tp1_pct', 0.02)
                        tp2_pct = _get_pct('tp2_pct', 0.05)
                        trailing_type = str(m.get('trailing_type', 'percent')).lower()
                        trail_pct = _get_pct('trail_pct', 0.015)
                        chand_k = float(m.get('chandelier_k', 3.0)) if m.get('chandelier_k') is not None else 3.0
                        atr_entry = m.get('atr') if m.get('atr') is not None else m.get('atr_entry')
                        try:
                            atr_entry = float(atr_entry) if atr_entry is not None else None
                        except Exception:
                            atr_entry = None
                        if side_l_s == 'short':
                            tp1_price = ent * (1.0 - tp1_pct)
                            tp2_price = ent * (1.0 - tp2_pct)
                            if trailing_type == 'percent':
                                trail_price = ent * (1.0 + trail_pct)
                            else:
                                trail_price = (ent + chand_k * atr_entry) if atr_entry is not None else None
                        else:
                            tp1_price = ent * (1.0 + tp1_pct)
                            tp2_price = ent * (1.0 + tp2_pct)
                            if trailing_type == 'percent':
                                trail_price = ent * (1.0 - trail_pct)
                            else:
                                trail_price = (ent - chand_k * atr_entry) if atr_entry is not None else None
                except Exception:
                    tp1_price = tp2_price = trail_price = None

                # Override con el trailing real guardado en meta para graficar
                try:
                    trm = (meta or {}).get('trail_stop')
                    if trm is not None:
                        trail_price = float(trm)
                except Exception:
                    pass

                # Etiqueta si el motivo del cierre fue trailing stop
                trail_label = None
                try:
                    reason_key = str((ev.get('reason') or '')).upper()
                    if reason_key == 'TRAIL_STOP':
                        trail_label = 'TSL final'
                except Exception:
                    pass

                chart_path = generate_candle_chart(
                    symbol=str(sym),
                    interval=str(tf),
                    category=str(cat or 'spot'),
                    limit=50,
                    entry=entry_tuple,
                    exit=exit_tuple,
                    side=side_for_label,
                    candles=candles,
                    tp1=tp1_price,
                    tp2=tp2_price,
                    trail=trail_price,
                    trail_label=trail_label,
                    show_minmax=True,
                )
            # 2) Construir trade card
            try:
                sym2 = sym
                side_raw2 = side_raw
                side_disp = 'Long' if side_raw2 == 'long' else (
                    'Short' if side_raw2 == 'short' else str(ev.get('side') or ''))
                lev = None
                try:
                    lv = (meta or {}).get('leverage')
                    lev = float(lv) if lv is not None else None
                except Exception:
                    lev = None
                cat2 = str(cat)
                if cat2 and cat2 != 'linear':
                    side_disp = 'SPOT'
                tf2 = tf
                # ROI
                roi = 0.0
                try:
                    entp = float(entry_price) if entry_price is not None else None
                    # Usar exit si existe; si no, usar price (TP parcial/updates)
                    _exit_or_price = ev.get('exit') if ev.get('exit') is not None else ev.get('price')
                    extp = float(_exit_or_price) if _exit_or_price is not None else None
                    if entp and extp and entp > 0 and extp > 0:
                        if side_raw2 == 'short':
                            roi = (entp - extp) / entp * 100.0
                        else:
                            roi = (extp - entp) / entp * 100.0
                except Exception:
                    roi = 0.0
                try:
                    if cat2 == 'linear':
                        l = float(lev) if lev is not None else 1.0
                        if l < 1:
                            l = 1.0
                        roi = roi * l
                except Exception:
                    pass
                # Duración
                dur_text = None
                try:
                    ent_t = (meta or {}).get('entry_at')
                    ext_t = (meta or {}).get('exit_at') or ev.get('closed_at')
                    # Fallback a ahora si no hay salida (p. ej., TP parcial)
                    if ent_t and not ext_t:
                        ext_t = int(time.time())
                    if ent_t and ext_t:
                        et = int(ent_t)
                        xt = int(ext_t)
                        if et > 10_000_000_000:
                            et //= 1000
                        if xt > 10_000_000_000:
                            xt //= 1000
                        sec = max(0, xt - et)
                        m, s = divmod(sec, 60)
                        h, m = divmod(m, 60)
                        d, h = divmod(h, 24)
                        if d > 0:
                            dur_text = f"{d}d {h:02d}:{m:02d} horas"
                        elif h > 0:
                            dur_text = f"{h:02d}:{m:02d} horas"
                        else:
                            dur_text = f"{m} minutos"
                except Exception:
                    dur_text = None
                out_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
                ts = int(time.time())
                safe_sym = str(sym2).replace("/", "_").replace(":", "_")
                card_path = os.path.join(out_dir, f"trade_card_{safe_sym}_{ts}.png")
                # Definir mensaje del card con motivo si aplica
                try:
                    reason_key = str((ev.get('reason') or '')).upper()
                    reason_h = {
                        'TRAIL_STOP': 'Trailing stop',
                        'OPPOSITE_CONDITION': 'Condición contraria',
                        'CLOSE_CONDITION': 'Condición de cierre',
                    }.get(reason_key)
                    if not reason_h:
                        side_ev = str(ev.get('side') or '').lower()
                        if side_ev == 'long':
                            if bool(ev.get('cond_short')):
                                reason_h = 'Condición contraria'
                            elif bool(ev.get('close_long')):
                                reason_h = 'Condición de cierre'
                        elif side_ev == 'short':
                            if bool(ev.get('cond_long')):
                                reason_h = 'Condición contraria'
                            elif bool(ev.get('close_short')):
                                reason_h = 'Condición de cierre'
                    card_msg = f"Cierre: {reason_h}" if reason_h else "Trade 100% automatizado."
                except Exception:
                    card_msg = "Trade 100% automatizado."
                card_path = generate_trade_card_with_icons(
                    symbol=str(sym2),
                    side=side_disp or "",
                    leverage=float(lev) if lev is not None else 1.0,
                    roi_pct=float(roi),
                    entry_price=float(entry_price) if entry_price is not None else 0.0,
                    current_price=float((ev.get('exit') if ev.get('exit') is not None else (
                        ev.get('price') if ev.get('price') is not None else 0.0))),
                    timeframe=str(tf2),
                    bot_msg=card_msg,
                    outfile=card_path,
                    duration_text=dur_text,
                )
            except Exception:
                pass
            # 3) Enviar como álbum
            media: List[InputMediaPhoto] = []
            if chart_path and os.path.exists(chart_path):
                media.append(InputMediaPhoto(media=FSInputFile(chart_path), caption=caption))
            if card_path and os.path.exists(card_path):
                # segunda sin caption
                media.append(InputMediaPhoto(media=FSInputFile(card_path)))
            if not media:
                # Fallback: enviar solo texto si nada se generó
                if thread_key:
                    await self.send_to_chat_thread(chat_id, thread_key, caption or "")
                else:
                    await self.send_to_chat(chat_id, caption or "")
                return
            # Si solo hay una imagen, enviarla como foto única respetando caption
            if len(media) == 1:
                if thread_key:
                    await self._safe_send_photo(chat_id, chart_path or card_path,
                                                {"_thread_key": str(thread_key), "caption": caption or None})
                else:
                    await self._safe_send_photo(chat_id, chart_path or card_path, {"caption": caption or None})
            else:
                kw: Dict[str, Any] = {}
                if thread_key:
                    kw["_thread_key"] = str(thread_key)
                await self._safe_send_media_group(chat_id, media, kw)
        finally:
            # limpiar archivos
            with contextlib.suppress(Exception):
                if chart_path and os.path.exists(chart_path):
                    os.remove(chart_path)
            with contextlib.suppress(Exception):
                if card_path and os.path.exists(card_path):
                    os.remove(card_path)

    # ==============================
    # Fear & Greed helpers/scheduler
    # ==============================
    @staticmethod
    def _spanish_rating(r: str) -> str:
        """Helper para spanish rating."""
        try:
            m = {
                "extreme fear": "😱 Miedo extremo",
                "fear": "😟 Miedo",
                "neutral": "😐 Neutral",
                "greed": "😏 Codicia",
                "extreme greed": "🤩 Codicia extrema",
            }
            return m.get(str(r or '').lower(), str(r))
        except Exception:
            return str(r)

    @staticmethod
    def _fmt_hms(seconds: int) -> str:
        """Helper para formatear hms."""
        try:
            sec = max(0, int(seconds))
            h = sec // 3600
            m = (sec % 3600) // 60
            s = sec % 60
            parts = []
            if h:
                parts.append(f"{h}h")
            if m:
                parts.append(f"{m}m")
            if not parts:
                parts.append(f"{s}s")
            return " ".join(parts)
        except Exception:
            return "?"

    def _compute_duration_text(self, ev: Dict[str, Any]) -> Optional[str]:
        """Calcula el mismo texto de duración que usan las trade cards (entry_at → exit_at/closed_at o ahora)."""
        try:
            meta = ev.get('meta') or {}
            ent_t = (meta or {}).get('entry_at')
            ext_t = (meta or {}).get('exit_at') or ev.get('closed_at')
            # Fallback a ahora si no hay salida (p. ej., TP parcial)
            if ent_t and not ext_t:
                ext_t = int(time.time())
            if ent_t and ext_t:
                et = int(ent_t)
                xt = int(ext_t)
                if et > 10_000_000_000:
                    et //= 1000
                if xt > 10_000_000_000:
                    xt //= 1000
                sec = max(0, xt - et)
                m, s = divmod(sec, 60)
                h, m = divmod(m, 60)
                d, h = divmod(h, 24)
                if d > 0:
                    return f"{d}d {h:02d}:{m:02d} horas"
                elif h > 0:
                    return f"{h:02d}:{m:02d} horas"
                else:
                    return f"{m} minutos"
        except Exception:
            pass
        return None

    async def _fetch_json(self, url: str) -> Optional[Dict[str, Any]]:
        """Helper para fetch json."""
        timeout = aiohttp.ClientTimeout(total=15)
        try:
            async with aiohttp.ClientSession(timeout=timeout) as sess:
                async with sess.get(url, headers={"User-Agent": "Mozilla/5.0 (compatible; BotCrypto/1.0)"}) as resp:
                    if resp.status != 200:
                        return None
                    return await resp.json(content_type=None)
        except Exception:
            logging.exception(f"HTTP error fetching {url}")
            return None

    async def _fetch_cnn_fng(self, date_utc: datetime) -> Optional[Dict[str, Any]]:
        """Helper para fetch cnn fear and greed."""
        day = date_utc.strftime('%Y-%m-%d')
        url = f"https://production.dataviz.cnn.io/index/fearandgreed/graphdata/{day}"
        data = await self._fetch_json(url)
        if data:
            return data
        # fallback al día previo (por si aún no publica)
        prev = (date_utc - timedelta(days=1))
        url2 = f"https://production.dataviz.cnn.io/index/fearandgreed/graphdata/{prev.strftime('%Y-%m-%d')}"
        return await self._fetch_json(url2)

    def _fmt_cnn_fng(self, data: Dict[str, Any]) -> str:
        """Helper para formatear cnn fear and greed."""
        fa = data.get("fear_and_greed") or {}
        score = fa.get("score")
        rating = self._spanish_rating(fa.get("rating"))
        ts = fa.get("timestamp")
        pc = fa.get("previous_close")
        w = fa.get("previous_1_week")
        m = fa.get("previous_1_month")
        y = fa.get("previous_1_year")

        def num(x):
            """Realiza la operación num."""
            try:
                return f"{float(x):.1f}"
            except Exception:
                return str(x)

        def num0(x):
            """Realiza la operación num0."""
            try:
                return f"{float(x):.0f}"
            except Exception:
                return str(x)

        def comp(name: str, key: str) -> str:
            """Realiza la operación comp."""
            sec = data.get(key) or {}
            sc = sec.get("score")
            rt = self._spanish_rating(sec.get("rating"))
            return f"• {name}: {num(sc)} {rt}"

        # Encabezado
        lines = [
            "🗞️ Fear & Greed Index — Mercado Tradicional",
            f"",
            f"📊 Hoy: <b>{num0(score)}</b> {rating}",
            "",
        ]
        # Comparativos
        prevs = []
        if pc is not None:
            prevs.append(f"• Cierre previo: {num(pc)}")
        if w is not None:
            prevs.append(f"• Hace 1 semana: {num(w)}")
        if m is not None:
            prevs.append(f"• Hace 1 mes: {num(m)}")
        if y is not None:
            prevs.append(f"• Hace 1 año: {num(y)}")
        if prevs:
            lines.append("Comparativos:")
            lines.extend(prevs)
            lines.append("")
        # Componentes
        lines.append("🔎 Componentes:")
        comp_map = [
            ("Momento S&P 500", "market_momentum_sp500"),
            ("Momento S&P 125d", "market_momentum_sp125"),
            ("Fuerza de precio", "stock_price_strength"),
            ("Amplitud de mercado", "stock_price_breadth"),
            ("Put/Call", "put_call_options"),
            ("Volatilidad VIX", "market_volatility_vix"),
            ("VIX 50d", "market_volatility_vix_50"),
            ("Bonos basura", "junk_bond_demand"),
            ("Refugio seguro", "safe_haven_demand"),
        ]
        added = False
        for title, key in comp_map:
            sec = data.get(key)
            if isinstance(sec, dict) and sec.get("score") is not None:
                lines.append(comp(title, key))
                added = True
        if not added:
            lines.append("(Sin desagregar componentes disponibles)")
        # Fuente y fecha
        try:
            dt_line = None
            if ts:
                try:
                    dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
                    if not dt.tzinfo:
                        dt = dt.replace(tzinfo=timezone.utc)
                    dt = dt.astimezone(timezone.utc)
                    dt_line = f"📅 {dt.strftime('%Y-%m-%d %H:%M UTC')}"
                except Exception:
                    pass
            lines.append("")
            lines.append("🕒 Fuente: <a href=\"https://edition.cnn.com/markets/fear-and-greed\">CNN</a>")
            if dt_line:
                lines.append(dt_line)
            lines.append("----------------------")
        except Exception:
            pass
        return "\n".join(lines)

    async def _fetch_crypto_fng(self) -> Optional[Dict[str, Any]]:
        """Helper para fetch crypto fear and greed."""
        url = "https://api.alternative.me/fng/?limit=31"
        return await self._fetch_json(url)

    def _fmt_crypto_fng(self, data: Dict[str, Any]) -> str:
        """Helper para formatear crypto fear and greed."""
        try:
            arr = data.get("data") or []
            d0 = arr[0] if arr else None
        except Exception:
            arr = []
            d0 = None
        val = d0.get("value") if isinstance(d0, dict) else None
        rating = d0.get("value_classification") if isinstance(d0, dict) else None
        eta = d0.get("time_until_update") if isinstance(d0, dict) else None

        def num(x):
            """Realiza la operación num."""
            try:
                return f"{float(x):.0f}"
            except Exception:
                return str(x)

        def _val_at(i: int):
            """Helper para val at."""
            try:
                it = arr[i]
                return it.get("value") if isinstance(it, dict) else None
            except Exception:
                return None

        rating_es = self._spanish_rating(rating)
        eta_s = None
        next_line = None
        if eta is not None:
            try:
                eta_i = int(eta)
                eta_s = self._fmt_hms(eta_i)
                next_dt = datetime.now(timezone.utc) + timedelta(seconds=eta_i)
                next_line = f"📅 {next_dt.strftime('%Y-%m-%d %H:%M UTC')}"
            except Exception:
                eta_s = None
                next_line = None
        # Encabezado
        lines = [
            "₿ Fear & Greed Index — Cripto",
            "",
            f"📊 Hoy: <b>{num(val)}</b> {rating_es}",
            "",
        ]
        # Comparativos a partir de la serie (nueva primero)
        prevs = []
        v_prev = _val_at(1)
        v_week = _val_at(7)
        v_month = _val_at(30)
        if v_prev is not None:
            prevs.append(f"• Cierre previo: {num(v_prev)}")
        if v_week is not None:
            prevs.append(f"• Hace 1 semana: {num(v_week)}")
        if v_month is not None:
            prevs.append(f"• Hace 1 mes: {num(v_month)}")
        if prevs:
            lines.append("Comparativos:")
            lines.extend(prevs)
            lines.append("")
        # Próxima actualización y fecha
        if eta_s:
            lines.append(f"⏳ Próxima actualización: ~{eta_s}")
            if next_line:
                lines.append(next_line)
            lines.append("")
        # Fuente
        lines.append("🕒 Fuente: <a href=\"https://alternative.me/crypto/fear-and-greed-index/\">alternative.me</a>")
        lines.append("----------------------")
        return "\n".join(lines)

    def _strip_html(self, s: str) -> str:
        """Helper para strip html."""
        try:
            t = s or ""
            # Normalizar saltos de línea HTML
            t = re.sub(r"<br\s*/?>", "\n", t, flags=re.IGNORECASE)
            # Quitar etiquetas comunes manteniendo el texto
            t = re.sub(r"</?(?:b|i|u|em|strong|code|pre|span)[^>]*>", "", t, flags=re.IGNORECASE)
            # Quitar enlaces dejando sólo el texto visible
            t = re.sub(r"</?a[^>]*>", "", t, flags=re.IGNORECASE)
            # Eliminar cualquier otra etiqueta restante
            t = re.sub(r"<[^>]+>", "", t)
            # Des-escapar entidades HTML
            t = html.unescape(t)
            # Colapsar espacios y líneas múltiples
            t = re.sub(r"\s+\n", "\n", t)
            t = re.sub(r"\n{3,}", "\n\n", t)
            return t.strip()
        except Exception:
            return s

    def _build_fng_prompt(self, trad_block_html: str, crypto_block_html: str) -> str:
        """Helper para construir fear and greed prompt."""
        trad = self._strip_html(trad_block_html)
        crypto = self._strip_html(crypto_block_html)
        parts = [
            "Actúa como **super analista de sentimiento de mercado**. Te daré bloques con el Fear & Greed:",
            "1) **Mercado Tradicional (CNN)**",
            "2) **Cripto (alternative.me)**",
            "",
            "Tareas para cada bloque recibido:",
            "- Usa un **lenguaje simple y claro**, entendible para cualquier persona (evita jerga).",
            "- Resume el **sentimiento actual en UNA frase clara** (nivel + sesgo).",
            "- Señala **2–4 señales dominantes** de los componentes (momentum, breadth/fuerza, put/call, VIX/volatilidad, bonos basura, refugio seguro, etc).",
            "- Destaca **divergencias** si las hay (ej: acciones en codicia vs crédito en miedo).",
            "- Cierra con **UNA línea de conclusión** que indique sesgo (alcista/neutral/bajista) y grado de convicción, sin dar consejos de inversión.",
            "",
            "Estilo y formato:",
            "- **Español**, profesional, conciso (80–120 palabras por bloque; no extremadamente largo).",
            "- Usa **viñetas y emojis sobrios** solo para el estado (😱 Miedo extremo / 😟 Miedo / 😐 Neutral / 😏 Codicia / 🤩 Codicia extrema).",
            "- Si falta algún componente, omítelo sin mencionarlo.",
            "- **No repitas datos literalmente: interpreta.**"
            "- No escribas enlaces ni fuentes",
            "- Dale buen espaciado para que se lea bien en Telegram.",
            "",
            "Ejemplo de formato esperado:",
            "",
            "📈 <b>Tradicional — Interpretación</b>",
            "",
            "📊 <b>Resumen:</b> 52 😐 Neutral",
            "",
            "Sesgo mixto: el impulso refleja miedo, mientras fuerza, amplitud y put/call apuntan a codicia.",
            "",
            "🔎 <b>Señales clave:</b>",
            "{{ Aquí va tu INTERPRETACIÓN de las señales, no quiero que solo las repitas sino que las interpretes }}",
            "",
            "⚖️ <b>Divergencias:</b> impulso débil contrasta con codicia en amplitud/fuerza y fuerte miedo en crédito → fragilidad subyacente.",
            "",
            "✅ <b>Conclusión:</b> Sesgo 😐 Neutral | Convicción baja",
            "",
            "📊 <b>Posible movimiento:</b> {{ Aquí pones hacia dónde es más probable que se moverá el mercado tradicional según el análisis anterior }}",
            "",
            "------------------------------",
            "",
            "<b>₿ Cripto — Interpretación</b>",
            "",
            "📊 Resumen: <b>53 😏 Codicia</b>",
            "",
            "Sesgo alcista moderado: por encima de neutral, aunque lejos del máximo mensual.",
            "",
            "🔎 <b>Señales clave:</b>",
            "• Momentum corto plazo → ✅ positivo (49 → 55)",
            "• Perspectiva intermedia → 😏 Codicia moderada (<64 hace un mes)",
            "",
            "⚖️ Divergencias: cripto mantiene apetito por el riesgo, mientras el mercado tradicional luce más cauteloso.",
            "",
            "✅ <b>Conclusión:</b> Sesgo 😏 Alcista | Convicción baja-moderada",
            "",
            "📊 <b>Posible movimiento:</b> {{ Aquí pones hacia dónde es más probable que se moverá el mercado cripto según el análisis anterior }}",
            "",
            "------------------------------",
            "",
            "🌐 <b>Interpretación General</b>"
            "",
            "{{ Aquí debes dar una visión conjunta entre ambos mercados, destacando si coinciden en el sentimiento o si hay divergencias importantes }}",
            "",
            "ENTRADA:",
            "— Tradicional:",
            trad,
            "",
            "— Cripto:",
            crypto,
            "",
            "SALIDA:",
            "Un análisis formateado apto para Telegram (no markdown) siguiendo el ejemplo anterior, en **lenguaje simple, claro**."
        ]
        return "\n".join(parts)

    async def _request_fng_analysis(self, trad_block_html: str, crypto_block_html: str) -> Optional[str]:
        """Helper para request fear and greed analysis."""
        try:
            api_key = os.environ.get("OPENAI_API_KEY")
            if not api_key:
                logging.info("OPENAI_API_KEY no configurada: se omite análisis FNG.")
                return None
            prompt = self._build_fng_prompt(trad_block_html, crypto_block_html)

            def _call_sync(p: str) -> Optional[str]:
                """Helper para call sync."""
                try:
                    mod = __import__("openai")  # import dinámico para evitar errores estáticos
                    OpenAI = getattr(mod, "OpenAI", None)
                    if OpenAI is None:
                        return None
                    client = OpenAI(api_key=api_key)
                    resp = client.responses.create(
                        model="gpt-5-2025-08-07",
                        input=p,
                    )
                    text = getattr(resp, "output_text", None)
                    if text:
                        return text.strip()
                    try:
                        return resp.output[0].content[0].text.strip()
                    except Exception:
                        return None
                except Exception:
                    logging.exception("Error llamando OpenAI para análisis FNG")
                    return None

            return await asyncio.to_thread(_call_sync, prompt)
        except Exception:
            logging.exception("Fallo interno preparando análisis FNG")
            return None

    def _split_fng_analysis_sections(self, analysis_text: str) -> Tuple[Optional[str], Optional[str], Optional[str]]:
        """
        Intenta dividir el texto combinado de análisis en tres secciones:
        (tradicional, cripto, general), usando la línea de separadores
        ------------------------------ como guía. Devuelve None en
        aquellas secciones que no puedan determinarse.
        """
        try:
            if not analysis_text:
                return None, None, None
            text = analysis_text.strip()
            # Primero, intentar división por separadores de guiones completos en líneas
            import re as _re
            parts = _re.split(r"^\s*-{10,}\s*$", text, flags=_re.MULTILINE)
            parts = [p.strip() for p in parts if p and p.strip()]
            trad = crypto = general = None
            if len(parts) >= 3:
                trad, crypto, general = parts[0], parts[1], parts[2]
            else:
                # Fallback por encabezados
                # Buscar bloques que comienzan con títulos esperados
                # Dividir por encabezados conocidos en español
                headers = [
                    r"^[^\n]*Tradicional[^\n]*$",
                    r"^[^\n]*Cripto[^\n]*$",
                    r"^[^\n]*Interpretación General[^\n]*$",
                ]
                indices = []
                for h in headers:
                    m = _re.search(h, text, flags=_re.IGNORECASE | _re.MULTILINE)
                    if m:
                        indices.append((m.start(), h))
                indices.sort(key=lambda x: x[0])
                if indices:
                    # Extraer segmentos entre índices encontrados
                    segs = []
                    for i, (start, h) in enumerate(indices):
                        end = indices[i + 1][0] if i + 1 < len(indices) else len(text)
                        segs.append(text[start:end].strip())
                    if len(segs) >= 1:
                        trad = segs[0]
                    if len(segs) >= 2:
                        crypto = segs[1]
                    if len(segs) >= 3:
                        general = segs[2]
            return trad, crypto, general
        except Exception:
            logging.exception("Error dividiendo secciones de análisis FNG")
            return None, None, None

    def _build_single_fng_prompt(self, block_html: str, market_label: str) -> str:
        """Helper para construir single fear and greed prompt."""
        block = self._strip_html(block_html)
        parts = [
            f"Analiza y resume el índice Fear & Greed del mercado {market_label} en español, para adjuntar al final de un mensaje de Telegram.",
            "Requisitos:",
            "- Lenguaje simple, claro y conciso (40–90 palabras).",
            "- No repitas datos literalmente: interpreta.",
            "- Incluye: 1) Resumen del sentimiento (nivel + sesgo con emoji sobrio), 2) 2–3 señales o factores dominantes interpretados, 3) Conclusión en UNA línea (sesgo y convicción).",
            "- Sin enlaces, sin fuentes, sin formato complejo.",
            "- No uses etiquetas HTML.",
            "\nENTRADA:",
            block,
            "\nSALIDA:",
            "Un párrafo breve y bien espaciado para Telegram.",
        ]
        return "\n".join(parts)

    async def _request_single_fng_analysis(self, block_html: str, market_label: str) -> Optional[str]:
        """Helper para request single fear and greed analysis."""
        try:
            api_key = os.environ.get("OPENAI_API_KEY")
            if not api_key:
                logging.info("OPENAI_API_KEY no configurada: se omite análisis FNG de %s.", market_label)
                return None
            prompt = self._build_single_fng_prompt(block_html, market_label)

            def _call_sync(p: str) -> Optional[str]:
                """Helper para call sync."""
                try:
                    mod = __import__("openai")
                    OpenAI = getattr(mod, "OpenAI", None)
                    if OpenAI is None:
                        return None
                    client = OpenAI(api_key=api_key)
                    resp = client.responses.create(
                        model="gpt-5-2025-08-07",
                        input=p,
                    )
                    text = getattr(resp, "output_text", None)
                    if text:
                        return text.strip()
                    try:
                        return resp.output[0].content[0].text.strip()
                    except Exception:
                        return None
                except Exception:
                    logging.exception("Error llamando OpenAI para análisis FNG de %s", market_label)
                    return None

            return await asyncio.to_thread(_call_sync, prompt)
        except Exception:
            logging.exception("Fallo interno preparando análisis FNG de %s", market_label)
            return None

    async def _send_and_pin_to_thread(self, chat_id: int, thread_key: str, text: str, pin: bool = True):
        """Helper para enviar and pin to hilo."""
        if not self.bot:
            return
        # reply al último del hilo (si existe)
        try:
            reply_id = self._last_msg_by_chat_thread.get(chat_id, {}).get(thread_key)
        except Exception:
            reply_id = None

        # Preparar kwargs con autodetección de riesgos de parseo (como en _enqueue)
        base_kwargs = {"disable_web_page_preview": True}
        if reply_id is not None:
            base_kwargs["reply_to_message_id"] = reply_id

        try:
            text_str = str(text or "")
        except Exception:
            text_str = ""

        # Si el texto contiene comparadores o patrones problemáticos para HTML, forzar texto plano
        try:
            risky = False
            if ("<" in text_str) or (">" in text_str):
                if (" < " in text_str) or (" > " in text_str) or ("<=" in text_str) or (
                        ">=" in text_str) or text_str.strip().endswith(
                    "<") or text_str.strip().startswith(">"):
                    risky = True
                else:
                    # Ej.: "<64 hace un mes" provocado por el análisis IA
                    import re as _re  # usar alias local para evitar sombras
                    if _re.search(r"<\d", text_str):
                        risky = True
            if risky:
                base_kwargs["parse_mode"] = None
        except Exception:
            pass

        max_len = 4096
        if len(text_str) > max_len:
            doc_kwargs: Dict[str, Any] = {"parse_mode": None}
            if reply_id is not None:
                doc_kwargs["reply_to_message_id"] = reply_id
            base_name = thread_key or "mensaje"
            safe_base = re.sub(r"[^A-Za-z0-9_.-]", "_", base_name)
            if not safe_base:
                safe_base = "mensaje"
            timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
            filename = f"{safe_base}_{timestamp}.txt"
            try:
                payload = text_str.encode("utf-8")
            except Exception:
                payload = text_str.encode("utf-8", errors="replace")
            document = BufferedInputFile(payload, filename=filename)
            caption = "El mensaje excedía el límite de 4096 caracteres y se adjunta como archivo de texto."
            try:
                msg = await self.bot.send_document(chat_id, document=document, caption=caption, **doc_kwargs)
            except Exception:
                logging.exception("No se pudo enviar documento con mensaje largo a chat %s", chat_id)
                return
            if msg is None:
                return
            mid = getattr(msg, "message_id", None)
            if isinstance(mid, int):
                try:
                    self._last_msg_by_chat_thread.setdefault(chat_id, {})[thread_key] = mid
                except Exception:
                    pass
                if pin:
                    with contextlib.suppress(Exception):
                        await self.bot.pin_chat_message(chat_id, mid, disable_notification=True)
            return

        try:
            msg = await self.bot.send_message(chat_id, text_str, **base_kwargs)
        except TelegramBadRequest as e:
            err = str(e)
            if "parse entities" in err.lower() or "can't parse entities" in err.lower():
                try:
                    base_kwargs["parse_mode"] = None
                    msg = await self.bot.send_message(chat_id, text_str, **base_kwargs)
                except Exception:
                    logging.exception(
                        "No se pudo enviar mensaje a chat %s (fallback sin formato)",
                        chat_id,
                    )
                    return
            else:
                logging.exception("No se pudo enviar mensaje a chat %s", chat_id)
                return
        except Exception:
            logging.exception("No se pudo enviar mensaje a chat %s", chat_id)
            return

        if msg is None:
            return

        mid = getattr(msg, "message_id", None)
        if isinstance(mid, int):
            try:
                self._last_msg_by_chat_thread.setdefault(chat_id, {})[thread_key] = mid
            except Exception:
                pass
            if pin:
                with contextlib.suppress(Exception):
                    await self.bot.pin_chat_message(chat_id, mid, disable_notification=True)

    def _next_0500_utc(self, now: Optional[datetime] = None) -> datetime:
        """Helper para next 0500 utc."""
        now = now or datetime.now(timezone.utc)
        target = now.replace(hour=5, minute=0, second=0, microsecond=0)
        if now >= target:
            target = target + timedelta(days=1)
        return target

    async def _post_fng_broadcasts(self, only_chat_id: Optional[int] = None):
        # fetch data primero para reutilizar resultados
        """Helper para post fear and greed broadcasts."""
        cnn = await self._fetch_cnn_fng(datetime.now(timezone.utc))
        crypto = await self._fetch_crypto_fng()
        if not cnn and not crypto:
            logging.warning("No se pudo obtener FNG (cnn y crypto).")
            return
        text_stock = self._fmt_cnn_fng(cnn) if cnn else "No disponible (CNN)."
        text_crypto = self._fmt_crypto_fng(crypto) if crypto else "No disponible (Cripto)."
        if only_chat_id is not None:
            targets = [only_chat_id]
        else:
            targets = list(self.chat_ids)
        # Generar el análisis en UNA sola petición a OpenAI y dividirlo en secciones
        general_msg = None
        try:
            combined = await self._request_fng_analysis(text_stock, text_crypto)
            if combined:
                trad_sec, crypto_sec, general_sec = self._split_fng_analysis_sections(combined)
                if trad_sec:
                    text_stock = f"{text_stock}\n\n🤖 Análisis IA:\n{trad_sec.strip()}"
                if crypto_sec:
                    text_crypto = f"{text_crypto}\n\n🤖 Análisis IA:\n{crypto_sec.strip()}"
                if general_sec:
                    general_msg = "🤖 Interpretación General (IA)\n\n" + general_sec.strip()
        except Exception:
            logging.exception("No se pudo generar/parsear análisis IA combinado de FNG")

        for cid in targets:
            await self._send_and_pin_to_thread(cid, self._FNG_STOCK_THREAD, text_stock, pin=False)
            await self._send_and_pin_to_thread(cid, self._FNG_CRYPTO_THREAD, text_crypto, pin=False)
            if general_msg:
                await self._send_and_pin_to_thread(cid, self._FNG_ANALYSIS_THREAD, general_msg, pin=True)

    async def _fng_scheduler_loop(self):
        """Helper para fear and greed scheduler loop."""
        while True:
            try:
                now = datetime.now(timezone.utc)
                nxt = self._next_0500_utc(now)
                sleep_s = max(1, int((nxt - now).total_seconds()))
                await asyncio.sleep(sleep_s)
                # publicar una vez por día
                await self._post_fng_broadcasts()
                # pequeña espera para evitar publicar dos veces si el reloj reingresa en el mismo minuto
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                break
            except Exception:
                logging.exception("Error en fng_scheduler_loop")
                await asyncio.sleep(5)

    def record_trade(self, chat_id: int, ev: Dict[str, Any], max_store: int = 200) -> None:
        """Guarda un evento de cierre en el historial del chat."""
        try:
            lst = self.trade_history.setdefault(chat_id, [])
            lst.append(ev)
            if len(lst) > int(max_store):
                # mantener sólo los más recientes
                del lst[:-int(max_store)]
        except Exception:
            pass

    async def stop(self, broadcast_text: Optional[str] = None):
        """Detiene el bot de Telegram, cancelando polling y tareas internas.

        Args:
            broadcast_text: Texto opcional a enviar a todos antes de detenerse.
        """
        try:
            if broadcast_text:
                with contextlib.suppress(Exception):
                    await self.send_text(broadcast_text)
                    # breve pausa para dar tiempo a que el API entregue los mensajes
                    await asyncio.sleep(0.3)
        except Exception:
            logging.exception("Error enviando mensaje de apagado")
        # Cancelar tareas internas
        for t in (self._subs_log_task, self._polling_task, self._sender_task, self._fng_task):
            if t:
                t.cancel()
                with contextlib.suppress(Exception):
                    await t
        # Cerrar sesión del bot
        if self.bot:
            with contextlib.suppress(Exception):
                session = getattr(self.bot, 'session', None)
                if session and hasattr(session, 'close'):
                    await session.close()

    @staticmethod
    def fmt_signal(sig: dict) -> str:
        """Formatea una señal de trading para Telegram (HTML).

        - Integra el bloque de "Setup inicial" (TPs/Trailing) arriba de "Auditoría" si sig.open_setup está presente.
        - Si incluye 'order', agrega un bloque de "Ejecución" al final.
        """
        adx_trend = sig.get('adx_trend')
        if adx_trend == '+':
            adx_paren = ' ↗'
        elif adx_trend == '-':
            adx_paren = ' ↘'
        elif adx_trend == '≈':
            adx_paren = ' ➖'
        else:
            adx_paren = ''

        lb_color = sig.get('lb_color')
        lb_line = f"LB = {sig.get('lazybear')}" + (f" ({lb_color})" if lb_color else "")
        signal = sig.get('type', 'SIGNAL')

        # Cabecera BUY/SELL con mapeo a LONG/SHORT si es Futuros (linear)
        sym = sig.get('symbol')
        tf = sig.get('interval')
        price = sig.get('price')
        disp = symbol_to_display(sym)
        # Detectar mercado (preferir meta/open_setup/order)
        cat = ''
        try:
            cat = str(sig.get('category') or (sig.get('meta') or {}).get('category') or '').lower()
        except Exception:
            cat = ''
        if not cat:
            try:
                cat = str((((sig.get('open_setup') or {}).get('meta') or {}).get('category')) or '').lower()
            except Exception:
                cat = ''
        if not cat:
            try:
                cat = str((sig.get('order') or {}).get('category') or '').lower()
            except Exception:
                cat = ''
        is_futures = (cat == 'linear')
        sig_up = str(signal).upper()
        is_buy = (sig_up == 'BUY')
        base_label = 'BUY' if is_buy else 'SELL'
        emoji = '🟢' if is_buy else '🔴'
        side_label = ('LONG' if is_buy else 'SHORT') if is_futures else base_label
        head = (
            f"📣 {side_label} — {disp} {emoji}\n"
            f"⏱ TF: {tf}\n"
            f"💵 Precio: {price}"
        )

        # Sección de Setup (si viene adjunta por la App)
        setup_block = None
        try:
            open_setup = sig.get('open_setup')
            if isinstance(open_setup, dict):
                setup_block = TelegramNotifier.fmt_open_setup(open_setup)
        except Exception:
            setup_block = None

        # Sección Auditoría
        audit = (
            f"\n🔍 <b>Auditoría</b>\n"
            f"ADX = {sig.get('adx')}{adx_paren}\n{lb_line}\n"
            f"EMAf = {sig.get('ema_fast')}\n"
            f"EMAs = {sig.get('ema_slow')}"
        )

        parts = [head]
        if setup_block:
            parts.append(setup_block)
        parts.append(audit)

        # Bloque de ejecución (si hay detalles de orden)
        od = sig.get('order')
        if isinstance(od, dict):
            lines = ["\n⚙️ <b>Ejecución</b>"]
            executed = od.get('executed')
            action = od.get('action') or 'N/A'
            side = od.get('side') or sig.get('type')
            qty = od.get('qty')
            price = od.get('price')
            lev = od.get('leverage')
            margin = od.get('margin')
            reason = od.get('reason')
            lines.append(f"• Estado: {'ENVIADA' if executed else 'NO ENVIADA'} ({action})")
            if side:
                lines.append(f"• Lado: {side}")
            if qty is not None:
                try:
                    lines.append(f"• Cantidad: {float(qty):.8f}")
                except Exception:
                    lines.append(f"• Cantidad: {qty}")
            if price is not None:
                try:
                    lines.append(f"• Precio orden: {float(price)}")
                except Exception:
                    lines.append(f"• Precio orden: {price}")
            if lev is not None:
                lines.append(f"• Leverage: x{lev}")
            if margin is not None:
                lines.append(f"• Margen: {"AISLADO" if str(margin).upper() == 'ISOLATED' else "CRUZADO"}")
            # Tipo de ejecución maker/taker si está disponible
            try:
                liq = od.get('liquidity')
            except Exception:
                liq = None
            if liq:
                try:
                    lines.append(f"• Tipo: {str(liq).upper()}")
                except Exception:
                    lines.append(f"• Tipo: {liq}")
            if (not executed) and reason:
                lines.append(f"• Motivo: {reason}")
            parts.append("\n".join(lines))

        return "\n".join([p for p in parts if p])

    @staticmethod
    def fmt_market_condition(cond: dict) -> str:
        """Formatea la condición de mercado para Telegram (HTML)."""
        from bot.config import MARKET_CONDITION_DISCLAIMER_HTML
        section = cond.get('section')
        if section == 'ARRIBA':
            state_line = 'ARRIBA de EMA10 y EMA55'
        elif section == 'DEBAJO':
            state_line = 'DEBAJO de EMA10 y EMA55'
        else:
            state_line = 'ENTRE EMAs (precio entre EMA10 y EMA55)'
        lb_color = cond.get('lb_color')
        adx_trend = cond.get('adx_trend')
        desc = cond.get('description')

        base = (
            f"📊 <b>Condición de mercado</b>\n"
            f"• {cond.get('symbol')}\n"
            f"• TF={cond.get('interval')}\n"
            f"• Precio: <b>{cond.get('price')}</b>\n\n"
            f"• Estado: <b>{state_line}</b>\n\n"
            f"• LazyBear: {lb_color}\n"
            f"• ADX: {cond.get('adx')} ({adx_trend})\n"
            f"• EMAf: {cond.get('ema_fast')}\n"
            f"• EMAs: {cond.get('ema_slow')}\n"
            f"• Diagnóstico: {desc}"
        )
        # Bloque opcional de espera (razones)
        waiting = cond.get('waiting_reasons') or []
        waiting_block = ''
        try:
            if isinstance(waiting, (list, tuple)) and waiting:
                items = "\n".join(f"• {html.escape(str(r))}" for r in waiting)
                waiting_block = f"\n\n⏳ <b>Esperando</b>\n{items}"
        except Exception:
            waiting_block = ''
        return base + waiting_block + f"\n\n{MARKET_CONDITION_DISCLAIMER_HTML}"

    @staticmethod
    def fmt_liquidation(ev: Dict[str, Any]) -> str:
        """Formatea un evento de liquidación (Bybit v5 allLiquidation) a HTML profesional.

        Soporta distintos alias de campos para resiliencia.
        """

        def _num(x):
            """Helper para num."""
            try:
                xf = float(x)
                if xf >= 1:
                    return f"{xf:,.2f}"
                return f"{xf:.6f}".rstrip("0").rstrip(".")
            except Exception:
                return str(x)

        sym = ev.get("s") or "?"
        side_raw = str(ev.get("S") or "").upper()
        side_h = "LONGs 🟢" if side_raw == "BUY" else (
            "SHORTs 🔴" if side_raw == "SELL" else (side_raw or ""))
        try:
            price = float(ev.get("p"))
        except Exception:
            price = None
        try:
            value = float(ev.get("v"))
        except Exception:
            value = None
        usdt_value = (value * price) if (value is not None and price is not None) else None

        # Solo notificar si el notional en USDT supera 1,000,000
        try:
            if usdt_value is None or float(usdt_value) <= 1_000_000:
                return ""
        except Exception:
            # Si no podemos evaluar, ser conservadores y no enviar
            return ""

        lines = [
            "💀<b>¡LIQUIDACIÓN!</b>💀\n",
            f"• <b>{sym}</b>\n",
            f"🩸 Víctimas: <b>{side_h}</b>",
        ]
        if value is not None:
            lines.append(f"• Cantidad: <b>{_num(value)}</b> {sym.replace('USDT', '')}")
        if price is not None:
            lines.append(f"• Precio: <b>{_num(price)}</b>")
        if usdt_value is not None:
            lines.append(f"\n💸 Sangría total: <b>{_num(usdt_value)} USDT</b>")
        return "\n".join(lines)

    def fmt_tp_sl(self, ev: dict) -> str:
        """Formatea un evento de TP/SL/Trailing para Telegram (HTML)."""
        t = str(ev.get('type') or '').upper()
        sym = ev.get('symbol')
        side = ev.get('side')
        price = ev.get('price')
        if t == 'TP_PARTIAL':
            label = ev.get('label') or 'TP'
            qty = ev.get('qty')
            qrem = ev.get('qty_remain')
            meta = ev.get('meta') or {}

            def _to_float(x):
                """Helper para to float."""
                try:
                    return float(x)
                except Exception:
                    return None

            def _num(x):
                """Helper para num."""
                try:
                    xf = float(x)
                    if abs(xf) >= 1:
                        return f"{xf:,.2f}"
                    return f"{xf:.6f}".rstrip("0").rstrip(".")
                except Exception:
                    return str(x)

            price_f = _to_float(ev.get('price'))
            entry_f = _to_float((meta or {}).get('entry'))
            qty_f = _to_float(qty)
            qrem_f = _to_float(qrem)
            qinit_f = _to_float((meta or {}).get('qty_init'))

            # Calcular % ejecutado
            pct_exec = None
            denom = None
            if qty_f is not None and qrem_f is not None and (qty_f + qrem_f) > 0:
                denom = qty_f + qrem_f
            elif qinit_f is not None and qinit_f > 0 and qty_f is not None:
                denom = qinit_f
            if denom:
                try:
                    pct_exec = max(0.0, min(100.0, (qty_f or 0.0) / denom * 100.0))
                except Exception:
                    pct_exec = None

            lines = [
                f"🎯 TP Parcial ({label}) — <b>{sym}</b>\n",
                f"• Precio: <b>{price}</b>",
            ]
            dur_text = self._compute_duration_text(ev)
            if dur_text:
                lines.append(f"• Duración: <b>{dur_text}</b>")
            if qty is not None:
                lines.append(f"• Cantidad ejecutada: <b>{_fmt_num(qty)}</b>")
            if qrem is not None:
                lines.append(f"• Remanente: <b>{_fmt_num(qrem)}</b>")
            if pct_exec is not None:
                lines.append(f"• Ejecutado: <b>{pct_exec:.2f}%</b>")

            # Tipo de ejecución maker/taker si está disponible
            try:
                order = ev.get('order') or {}
                liq = order.get('liquidity')
            except Exception:
                liq = None
            if liq:
                try:
                    lines.append(f"• Tipo: <b>{str(liq).upper()}</b>")
                except Exception:
                    lines.append(f"• Tipo: <b>{liq}</b>")

            # Añadir Trailing Stop actual si está disponible en meta
            try:
                trail_cur = (meta or {}).get('trail_stop')
                if trail_cur is not None:
                    try:
                        tsl_val = float(trail_cur)
                        lines.append(f"• TSL actual: <b>{_fmt_num(tsl_val)}</b>")
                    except Exception:
                        lines.append(f"• TSL actual: <b>{trail_cur}</b>")
            except Exception:
                pass

            # Calcular PnL (bruto y neto si corresponde)
            pnl_bruto = None
            pnl_neto = None
            if entry_f is not None and price_f is not None and (qty_f is not None):
                try:
                    if str(side).lower() == 'long':
                        pnl_bruto = (price_f - entry_f) * qty_f
                    else:
                        pnl_bruto = (entry_f - price_f) * qty_f
                except Exception:
                    pnl_bruto = None
                # Solo aplicar tarifas si hay evidencia de ejecución real en el exchange
                order = ev.get('order') or {}
                executed_real = bool(order.get('executed'))
                fee_rate = _to_float((meta or {}).get('fee_rate'))
                if executed_real and fee_rate and fee_rate > 0:
                    try:
                        fee_open = (entry_f * (qty_f or 0.0)) * fee_rate
                        fee_close = (price_f * (qty_f or 0.0)) * fee_rate
                        fees_total = fee_open + fee_close
                        if pnl_bruto is not None:
                            pnl_neto = pnl_bruto - fees_total
                    except Exception:
                        pnl_neto = None

            if pnl_bruto is not None and pnl_neto is not None:
                lines.append(f"• PnL bruto: <b>{_num(pnl_bruto)}</b>")
                lines.append(f"• PnL neto: <b>{_num(pnl_neto)}</b>")
            elif pnl_bruto is not None:
                lines.append(f"• PnL: <b>{_num(pnl_bruto)}</b>")

            # Comisión real de cierre (si la hay)
            try:
                order = ev.get('order') or {}
                if order.get('fee_close') is not None:
                    try:
                        fee_c = float(order.get('fee_close'))
                        lines.append(f"• Comisión cierre: <b>{_num(fee_c)}</b> USDT")
                    except Exception:
                        lines.append(f"• Comisión cierre: <b>{order.get('fee_close')}</b> USDT")
            except Exception:
                pass

            # Mostrar cambios en capital ficticio si están disponibles
            try:
                pd = (meta or {}).get('paper_delta')
                pb = (meta or {}).get('paper_balance')
                if pd is not None:
                    try:
                        pdv = float(pd)
                        sign = '+' if pdv >= 0 else ''
                        lines.append(f"• Δ: <b>{sign}{_num(pdv)}</b> USDT")
                    except Exception:
                        lines.append(f"• Δ: <b>{pd}</b> USDT")
                if pb is not None:
                    try:
                        lines.append(f"• Capital: <b>{_num(float(pb))}</b> USDT")
                    except Exception:
                        lines.append(f"• Capital: <b>{pb}</b> USDT")
            except Exception:
                pass

            return "\n".join(lines)
        if t == 'TRAIL_STOP':
            qty = ev.get('qty')
            market = ev.get('market')
            lines = [
                f"🏁 Trailing Stop — <b>{sym}</b> ({side})",
                f"• Precio salida: <b>{price}</b>",
            ]
            dur_text = self._compute_duration_text(ev)
            if dur_text:
                lines.append(f"• Duración: <b>{dur_text}</b>")
            if qty is not None:
                lines.append(f"• Cantidad: <b>{qty}</b>")
            if market:
                lines.append(f"• Mercado: <b>{market.upper()}</b>")
            # Tipo maker/taker si disponible en la orden adjunta
            try:
                order = ev.get('order') or {}
                liq = order.get('liquidity')
            except Exception:
                liq = None
            if liq:
                try:
                    lines.append(f"• Tipo: <b>{str(liq).upper()}</b>")
                except Exception:
                    lines.append(f"• Tipo: <b>{liq}</b>")
            # Mostrar cambios en capital ficticio si están disponibles
            try:
                meta2 = ev.get('meta') or {}
                pd = meta2.get('paper_delta')
                pb = meta2.get('paper_balance')
                if pd is not None:
                    try:
                        pdv = float(pd)
                        sign = '+' if pdv >= 0 else ''
                        lines.append(f"• Δ: <b>{sign}{_fmt_num(pdv)}</b> USDT")
                    except Exception:
                        lines.append(f"• Δ: <b>{pd}</b> USDT")
                if pb is not None:
                    try:
                        lines.append(f"• Capital: <b>{_fmt_num(float(pb))}</b> USDT")
                    except Exception:
                        lines.append(f"• Capital: <b>{pb}</b> USDT")
            except Exception:
                pass
            return "\n".join(lines)
        if t == 'TRAIL_UPDATE':
            market = ev.get('market')
            trail = ev.get('trail')
            prev_trail = ev.get('prev_trail')
            lines = [
                f"🔄 ¡Nuevo trailing! — <b>{sym}</b> ({side})",
            ]
            if trail is not None:
                try:
                    lines.append(f"• Trailing actualizado: <b>{_fmt_num(float(trail))}</b>")
                except Exception:
                    lines.append(f"• Trailing actualizado: <b>{trail}</b>")
            if prev_trail is not None:
                try:
                    lines.append(f"• Anterior: <b>{_fmt_num(float(prev_trail))}</b>")
                except Exception:
                    lines.append(f"• Anterior: <b>{prev_trail}</b>")
            if price is not None:
                lines.append(f"• Precio actual: <b>{price}</b>")
            if market:
                lines.append(f"• Mercado: <b>{market.upper()}</b>")
            return "\n".join(lines)
        # Fallback genérico (compatibilidad)
        icon = "🎯 TP" if t == "TP_HIT" else ("🛑 SL" if t == "SL" else "ℹ️")
        return (
            f"{icon} — <b>{sym}</b> ({side})\n"
            f"• Precio: {price}\n"
        )

    @staticmethod
    def fmt_open(ev: dict) -> str:
        """Formatea la apertura de una posición (sin TP/SL) (HTML)."""
        meta = ev.get('meta') or {}
        interval = meta.get('interval') if isinstance(meta, dict) else None
        iv_s = f" TF={interval}" if interval else ""
        # tick-aware price formatting
        try:
            tsv = (meta or {}).get('tick_size')
            tick = float(tsv) if tsv is not None else None
        except Exception:
            tick = None
        try:
            pval = float(ev.get('price'))
            pdisp = round_to_tick(pval, tick, 'nearest') if tick else pval
            ptxt = _fmt_num(pdisp)
        except Exception:
            ptxt = str(ev.get('price'))
        lines = [
            f"✅ <b>OPEN</b> — <b>{ev.get('symbol')}</b> ({ev.get('side')}){iv_s}",
            f"• Entrada: <b>{ptxt}</b>",
        ]
        # Auditoría de indicadores en apertura (si están disponibles)
        try:
            lines.append("\n🔍 <b>Auditoría</b>")
            # ADX con tendencia
            adx = ev.get('adx')
            if adx is not None:
                trend = ev.get('adx_trend')
                paren = adx_trend_arrow(trend)
                try:
                    adx_s = f"{float(adx):.2f}"
                except Exception:
                    adx_s = str(adx)
                lines.append(f"• ADX={adx_s}{paren}")
            # LazyBear + color
            lb = ev.get('lazybear')
            if lb is not None:
                try:
                    lb_s = f"{float(lb):.4f}"
                except Exception:
                    lb_s = str(lb)
                lb_color = ev.get('lb_color')
                if lb_color:
                    lines.append(f"• LB={lb_s} ({lb_color})")
                else:
                    lines.append(f"• LB={lb_s}")
            # EMAs
            emaf = ev.get('ema_fast')
            emas = ev.get('ema_slow')
            if (emaf is not None) or (emas is not None):
                try:
                    ef = f"{float(emaf):.2f}" if emaf is not None else '?'
                    es = f"{float(emas):.2f}" if emas is not None else '?'
                except Exception:
                    ef = str(emaf)
                    es = str(emas)
                lines.append(f"• EMAf/EMAs: {ef}/{es}")
        except Exception:
            pass
        return "\n".join(lines)

    @staticmethod
    def fmt_open_setup(ev: dict) -> str:
        """Formatea el setup inicial de TPs parciales y Trailing al abrir una posición (HTML).

        En Futuros (linear), muestra los porcentajes multiplicados por el leverage para expresar el PnL% apalancado.
        Los precios objetivo se calculan sobre el % base (no apalancado).
        """
        meta = ev.get('meta') or {}
        side = str(ev.get('side') or '').lower()
        try:
            entry = float(meta.get('entry') if meta.get('entry') is not None else ev.get('price'))
        except Exception:
            try:
                entry = float(ev.get('price'))
            except Exception:
                entry = None
        interval = meta.get('interval') if isinstance(meta, dict) else None
        # Tick size para redondeo en presentación
        tick = None
        try:
            tsv = (meta or {}).get('tick_size')
            tick = float(tsv) if tsv is not None else None
        except Exception:
            tick = None
        # Params
        tp1_pct = float(meta.get('tp1_pct', 0.02))
        tp2_pct = float(meta.get('tp2_pct', 0.05))
        tp1_frac = float(meta.get('tp1_frac', 0.5))
        tp2_frac = float(meta.get('tp2_frac', 0.25))
        trailing_type = str(meta.get('trailing_type', 'percent')).lower()
        trail_pct = float(meta.get('trail_pct', 0.015))
        chand_k = float(meta.get('chandelier_k', 3.0))
        atr_entry = meta.get('atr') or meta.get('atr_entry')
        try:
            atr_entry = float(atr_entry) if atr_entry is not None else None
        except Exception:
            atr_entry = None
        # Leverage para presentación
        lev_mult = 1.0
        try:
            cat = str((meta or {}).get('category') or '').lower()
            if cat == 'linear':
                lv = (meta or {}).get('leverage')
                if lv is not None:
                    lev_mult = max(1.0, float(lv))
        except Exception:
            lev_mult = 1.0
        disp_tp1_pct = tp1_pct * lev_mult
        disp_tp2_pct = tp2_pct * lev_mult
        disp_trail_pct = trail_pct * lev_mult

        # Compute prices (no apalancado)
        if entry and entry > 0:
            if side == 'short':
                tp1_price = entry * (1.0 - tp1_pct)
                tp2_price = entry * (1.0 - tp2_pct)
                trail_price = entry * (1.0 + trail_pct) if trailing_type == 'percent' else (
                    (entry + chand_k * atr_entry) if (atr_entry is not None) else None)
            else:  # long default
                tp1_price = entry * (1.0 + tp1_pct)
                tp2_price = entry * (1.0 + tp2_pct)
                trail_price = entry * (1.0 - trail_pct) if trailing_type == 'percent' else (
                    (entry - chand_k * atr_entry) if (atr_entry is not None) else None)
        else:
            tp1_price = tp2_price = trail_price = None

        # Preferir SIEMPRE el nivel real del trailing si está disponible (como en la gráfica)
        real_trail = None
        # 1) Nivel enviado explícitamente en el evento (por ejemplo, TRAIL_UPDATE)
        try:
            tr_ev = ev.get('trail')
            if tr_ev is not None:
                real_trail = float(tr_ev)
        except Exception:
            real_trail = None
        # 2) Meta de la posición (p. ej., inicial desde EMA55 o actualizado por el motor)
        if real_trail is None:
            try:
                trm = meta.get('trail_stop')
                if trm is not None:
                    real_trail = float(trm)
            except Exception:
                real_trail = None
        # 3) Si no hay trail en meta, aproximar el real pre-TP1 desde EMA55 de entrada
        if real_trail is None:
            try:
                ema55_entry = meta.get('ema55_entry')
                ema55_entry = float(ema55_entry) if ema55_entry is not None else None
            except Exception:
                ema55_entry = None
            if ema55_entry is not None:
                if side == 'short':
                    real_trail = float(ema55_entry) * (1.0 + 0.015)
                else:
                    real_trail = float(ema55_entry) * (1.0 - 0.015)
        # 4) Fallback: usar el teórico si no hay real
        trail_price_disp = real_trail if real_trail is not None else trail_price

        # Preparar valores redondeados al tick para presentación
        def fmtp(v):
            """Realiza la operación fmtp."""
            if v is None:
                return '—'
            try:
                vd = round_to_tick(float(v), tick, 'nearest') if tick else float(v)
                return _fmt_num(vd)
            except Exception:
                return _fmt_num(v)

        entry_txt = fmtp(entry) if entry is not None else '—'
        tp1_txt = fmtp(tp1_price) if tp1_price is not None else '—'
        tp2_txt = fmtp(tp2_price) if tp2_price is not None else '—'
        trail_txt = fmtp(trail_price_disp) if trail_price_disp is not None else '—'

        # Build lines (nuevo formato)
        sgn = '-' if side == 'short' else '+'
        lines = [
            "\n🧩 Setup inicial",
        ]
        if entry is not None:
            lines.append(f"• Entrada: {entry_txt}")
        # Tamaño y notional si se conoce
        try:
            qty0 = (meta or {}).get('qty_init')
            if qty0 is None:
                qty0 = (meta or {}).get('qty')
            if qty0 is not None:
                qf = float(qty0)
                if qf > 0:
                    lines.append(f"• Tamaño: <b>{_fmt_num(qf)}</b>")
                    # try:
                    #     notional = (entry or 0.0) * qf if entry is not None else None
                    #     if notional is not None and notional > 0:
                    #         lines.append(f"• Notional aprox.: <b>{_fmt_num(notional)}</b> USDT")
                    # except Exception:
                    #     pass
        except Exception:
            pass
        # Margen inicial si está disponible (Futuros)
        # try:
        #     m0 = (meta or {}).get('margin_initial_usdt')
        #     if m0 is not None:
        #         lines.append(f"• Margen inicial aprox.: <b>{_fmt_num(float(m0))}</b> USDT")
        # except Exception:
        #     pass
        lines.append(
            f"• 🎯 TP1: al {sgn}{disp_tp1_pct * 100:.2f}% el {tp1_frac * 100:.0f}% → {tp1_txt}")
        lines.append(
            f"• 🎯 TP2: al {sgn}{disp_tp2_pct * 100:.2f}% el {tp2_frac * 100:.0f}% → {tp2_txt}")
        if trailing_type == 'percent':
            lines.append(
                f"• 🏹 Trailing: Stop inicial {trail_txt}")
        else:
            if atr_entry is not None:
                lines.append(
                    f"• 🏹 Trailing: chandelier k={chand_k:.2f}, ATR={_fmt_num(atr_entry)} → Stop inicial {trail_txt}")
            else:
                lines.append(
                    f"• 🏹 Trailing: chandelier k={chand_k:.2f} → ATR no disponible en la entrada (stop dinámico al avanzar)")
        # Market label
        mkt = str(meta.get('category') or 'LINEAR').upper()
        mdisp = 'FUTUROS' if mkt == 'LINEAR' else mkt
        lines.append(f"• 🌐 Mercado: {mdisp}")
        return "\n".join(lines)

    @staticmethod
    def fmt_positions(positions: List[Any], indicators: Optional[Dict[str, Dict[str, Any]]] = None) -> str:
        """Formatea posiciones abiertas en un layout alineado (monoespaciado) para Telegram.

        - Soporta objetos o diccionarios con: symbol, side, meta, open.
        - Si `indicators` se provee, se usa para aproximar el precio "Mark" actual por símbolo/TF.
        - Para futuros (category=='linear') la ROE incluye apalancamiento.
        """
        if not positions:
            return "📊 Posiciones abiertas\n—"

        def _get(obj, name, default=None):
            """Helper para obtener."""
            if hasattr(obj, name):
                return getattr(obj, name)
            if isinstance(obj, dict):
                return obj.get(name, default)
            return default

        def _current_price(sym: str, tf: Optional[str]) -> Optional[float]:
            """Helper para current price."""
            try:
                if not indicators:
                    return None
                bucket = indicators.get(sym)
                if not isinstance(bucket, dict):
                    return None
                if tf and isinstance(bucket.get(tf), dict):
                    val = bucket[tf].get("price")
                    return float(val) if val is not None else None
                for _, vals in bucket.items():
                    if isinstance(vals, dict) and (vals.get("price") is not None):
                        return float(vals.get("price"))
            except Exception:
                return None
            return None

        def _pct_change(entry: Any, cur: Any, side: Any) -> Optional[float]:
            """Helper para porcentaje change."""
            try:
                e = float(entry)
                c = float(cur)
                if e <= 0 or c <= 0:
                    return None
                s = str(side).lower()
                if s in ("short", "sell"):
                    return (e - c) / e * 100.0
                return (c - e) / e * 100.0
            except Exception:
                return None

        def _fmt_price_fut(x: Any) -> str:
            """Helper para formatear price fut."""
            try:
                return f"{float(x):.4f}"
            except Exception:
                return "—"

        def _fmt_price_spot(x: Any) -> str:
            """Helper para formatear price spot."""
            try:
                v = float(x)
                return f"{v:,.2f}".replace(",", "_").replace("_", " ")
            except Exception:
                return "—"

        def _fmt_qty(x: Any) -> str:
            """Helper para formatear qty."""
            try:
                # Usar helper para una cantidad legible
                return _fmt_num(float(x))
            except Exception:
                return "—"

        def _pad_rows(rows: List[tuple[str, str]]) -> List[str]:
            # Alinea 'Label  :  Value' dejándolo bonito en monoespaciado
            """Helper para pad rows."""
            label_w = max((len(k) for k, _ in rows), default=0)
            # longitud objetivo de valores para alinear a la derecha (opcional)
            val_w = max((len(v) for _, v in rows), default=0)
            out = []
            for k, v in rows:
                out.append(f"{k.ljust(label_w)} : {v.rjust(val_w)}")
            return out

        lines = ["📊 Posiciones abiertas", ""]
        for p in positions:
            if not _get(p, "open", True):
                continue
            sym = str(_get(p, "symbol", "?")).upper()
            side_raw = str(_get(p, "side", "?")).lower()
            side_disp = "Long" if side_raw.startswith("long") or side_raw.startswith("buy") else (
                "Short" if side_raw.startswith("short") or side_raw.startswith("sell") else side_raw.title())
            meta = _get(p, "meta", {}) or {}
            interval = meta.get("interval") if isinstance(meta, dict) else None
            entry = meta.get("entry") if isinstance(meta, dict) else None
            qty = meta.get("qty") if isinstance(meta, dict) else None
            lev = meta.get("leverage") if isinstance(meta, dict) else None
            cat = str((meta or {}).get("category", "")).lower()

            # Precio actual (Mark) e ROI
            cur = _current_price(sym, str(interval) if interval else None)
            roe = None
            if entry is not None and cur is not None:
                base = _pct_change(entry, cur, side_raw)
                if base is not None:
                    if cat == "linear":
                        try:
                            lm = float(lev) if lev is not None else 1.0
                            if lm < 1:
                                lm = 1.0
                        except Exception:
                            lm = 1.0
                        base *= lm
                    roe = base

            # uPnL aproximado
            upnl = None
            try:
                if entry is not None and cur is not None and qty is not None:
                    e = float(entry)
                    c = float(cur)
                    q = float(qty)
                    if str(side_raw).lower().startswith('short'):
                        upnl = (e - c) * q
                    else:
                        upnl = (c - e) * q
            except Exception:
                upnl = None

            # Armar filas dependiendo del mercado
            if cat == "linear":
                rows = [
                    ("Tamaño", _fmt_qty(qty)),
                    ("Leverage", f"x{int(float(lev))}" if lev not in (None, "", 0, "0") else "x1"),
                    ("Entrada", _fmt_price_fut(entry)),
                    ("Mark", _fmt_price_fut(cur) if cur is not None else "—"),
                    ("uPnL", (f"{upnl:+.4f}" if isinstance(upnl, (int, float)) and upnl is not None else "—")),
                    ("ROE", (f"{roe:+.2f}%" if isinstance(roe, (int, float)) and roe is not None else "—")),
                ]
            else:
                # Spot
                rows = [
                    ("Tamaño", _fmt_qty(qty)),
                    ("Precio", _fmt_price_spot(entry)),
                    ("Mark", _fmt_price_spot(cur) if cur is not None else "—"),
                    ("uPnL", (f"{upnl:+.2f}" if isinstance(upnl, (int, float)) and upnl is not None else "—")),
                    ("ROE", (f"{roe:+.2f}%" if isinstance(roe, (int, float)) and roe is not None else "—")),
                ]

            body = "\n".join(_pad_rows(rows))
            header = f"{sym} ({'Spot' if cat == 'spot' else side_disp})"
            sep = "────────────────────────────"
            lines.append(f"<pre>{header}\n{sep}\n{body}</pre>")
        return "\n\n".join(lines)

    @staticmethod
    def fmt_stats(stats: Dict[str, Dict[str, int]]) -> str:
        """Formatea estadísticas por símbolo, TF y lado (BUY/LONG vs SELL/SHORT).

        Soporta múltiples formatos de entrada; se normaliza a:
        {symbol: {tf: {side: {pos,neg,even}}}}
        - Si no hay TF: se usa TF="ALL".
        - Si no hay lado: se usa side="ALL" (compatibilidad).
        """
        if not stats:
            return (
                "📊 Aún no hay estadísticas.\n"
                "Cuando el bot complete una operación, aquí aparecerán tus estadísticas."
            )

        # --- Normalización a {sym: {tf: {side: {pos,neg,even}}}} ---
        nested: Dict[str, Dict[str, Dict[str, Dict[str, int]]]] = {}
        for sym, v in stats.items():
            if not isinstance(v, dict):
                continue
            # Caso plano: {pos,neg,even}
            if all(k in v for k in ("pos", "neg", "even")):
                nested.setdefault(sym, {}).setdefault("ALL", {})["ALL"] = {
                    "pos": int(v.get("pos", 0)),
                    "neg": int(v.get("neg", 0)),
                    "even": int(v.get("even", 0)),
                }
                continue
            # Caso por TF
            tf_bucket = nested.setdefault(sym, {})
            for tf, vv in v.items():
                if not isinstance(vv, dict):
                    continue
                tf = str(tf)
                # Puede ser {pos,neg,even} o {side: {pos,neg,even}}
                if all(k in vv for k in ("pos", "neg", "even")):
                    tf_bucket.setdefault(tf, {})["ALL"] = {
                        "pos": int(vv.get("pos", 0)),
                        "neg": int(vv.get("neg", 0)),
                        "even": int(vv.get("even", 0)),
                        "pnl": float(vv.get("pnl", 0.0)),
                    }
                else:
                    side_bucket = tf_bucket.setdefault(tf, {})
                    for side, vals in vv.items():
                        if not isinstance(vals, dict):
                            continue
                        side_bucket[str(side)] = {
                            "pos": int(vals.get("pos", 0)),
                            "neg": int(vals.get("neg", 0)),
                            "even": int(vals.get("even", 0)),
                            "pnl": float(vals.get("pnl", 0.0)),
                        }

        if not nested:
            return (
                "📊 Aún no hay estadísticas procesables.\n"
                "(Revisa el proveedor de get_stats: debe devolver conteos por Analizar/lado.)"
            )

        # --- Construcción de tablas por símbolo ---
        lines: List[str] = ["📊 <b>Estadísticas (por símbolo, TF y lado)</b>"]
        grand_pos = grand_neg = grand_even = 0
        grand_pnl = 0.0
        best_entry: Optional[Tuple[str, str, str, int, float]] = None  # (sym, tf, side, tot, wr)
        worst_entry: Optional[Tuple[str, str, str, int, float]] = None

        for sym in sorted(nested.keys()):
            tfs = nested[sym]
            if not tfs:
                continue
            # Armamos filas por TF y lado
            rows: List[Tuple[str, str, int, int, int, int, float]] = []
            for tf in sorted(tfs.keys(), key=lambda x: (x == "ALL", x)):
                sides = tfs[tf] or {}
                for side in sorted(sides.keys(), key=lambda s: (s == "ALL", s)):
                    d = sides[side]
                    pos = int(d.get("pos", 0))
                    neg = int(d.get("neg", 0))
                    even = int(d.get("even", 0))
                    tot = pos + neg + even
                    wr = (pos / tot * 100.0) if tot > 0 else 0.0
                    rows.append((tf, side, pos, neg, even, tot, wr))
                    if tot > 0:
                        entry = (sym, tf, side, tot, wr)
                        if best_entry is None or wr > best_entry[4]:
                            best_entry = entry
                        if worst_entry is None or wr < worst_entry[4]:
                            worst_entry = entry

            # Totales por símbolo (sumando todos los TF/side)
            sym_pos = sum(r[2] for r in rows)
            sym_neg = sum(r[3] for r in rows)
            sym_even = sum(r[4] for r in rows)
            sym_tot = sum(r[5] for r in rows)
            sym_wr = (sym_pos / sym_tot * 100.0) if sym_tot > 0 else 0.0
            grand_pos += sym_pos
            grand_neg += sym_neg
            grand_even += sym_even

            # Tabla monoespaciada TF+Side
            tf_w = max(len("TF"), max(len(r[0]) for r in rows) if rows else 2)
            side_w = max(len("Side"), max(len(str(r[1])) for r in rows) if rows else 4)
            pos_w = max(len("Pos"), max(len(str(r[2])) for r in rows) if rows else 3)
            neg_w = max(len("Neg"), max(len(str(r[3])) for r in rows) if rows else 3)
            eve_w = max(len("Even"), max(len(str(r[4])) for r in rows) if rows else 4)
            tot_w = max(len("Tot"), max(len(str(r[5])) for r in rows) if rows else 3)
            wr_w = max(len("WR"), 6)

            header = f"{'TF':<{tf_w}}  {'Side':<{side_w}}  {'Pos':>{pos_w}}  {'Neg':>{neg_w}}  {'Even':>{eve_w}}  {'Tot':>{tot_w}}  {'WR':>{wr_w}}"
            body = [
                f"{tf:<{tf_w}}  {(str(side).upper()):<{side_w}}  {pos:>{pos_w}}  {neg:>{neg_w}}  {even:>{eve_w}}  {tot:>{tot_w}}  {wr:>{wr_w - 1}.1f}%"
                for (tf, side, pos, neg, even, tot, wr) in rows
            ]
            table = "<pre>" + "\n".join([header] + body) + "</pre>"

            lines.append(f"\n<b>{sym}</b> — Total = {sym_tot}, WR = {sym_wr:.1f}%")
            lines.append(table)
            # PnL por TF para este símbolo
            try:
                tf_pnls_lines = []
                sym_pnl = 0.0
                for tf in sorted(tfs.keys(), key=lambda x: (x == "ALL", x)):
                    sides = tfs.get(tf) or {}
                    tf_pnl = 0.0
                    if isinstance(sides, dict):
                        for side, d in sides.items():
                            if isinstance(d, dict):
                                tf_pnl += float(d.get("pnl", 0.0))
                    if tf != "ALL":
                        tf_pnls_lines.append(f"  {tf}: {tf_pnl:.4f}")
                    sym_pnl += tf_pnl if tf != "ALL" else 0.0
                if tf_pnls_lines:
                    lines.append("💰 PnL por TF:")
                    lines.extend(tf_pnls_lines)
                # Agregar PnL del símbolo y acumular global
                lines.append(f"Σ PnL {sym}: <b>{sym_pnl:.4f}</b>")
                grand_pnl += sym_pnl
            except Exception:
                pass

        # Totales globales
        grand_total = grand_pos + grand_neg + grand_even
        overall_wr = (grand_pos / grand_total * 100.0) if grand_total > 0 else 0.0
        lines.append(
            f"\n— <b>Totales</b>:\n🟢 {grand_pos}\n🔴 {grand_neg}\n➖ {grand_even}\n"
            f"\nTotal operaciones = {grand_total}\nWR = {overall_wr:.1f}%\n💎 PnL total global: <b>{grand_pnl:.2f} USDT</b>\n"
        )

        # Mejores/peores combinaciones (símbolo+TF+lado)
        # Solo mostramos "Mejor" si hay al menos una victoria (WR > 0.0).
        if best_entry and best_entry[4] > 0.0:
            lines.append(
                f"🏆 Mejor: <b>{best_entry[0]}</b> ({best_entry[1]} · {best_entry[2]})\nTotal = {best_entry[3]}\nWR = {best_entry[4]:.1f}%"
            )
        # Mostramos "Peor" siempre que exista; si no hay "Mejor" (p. ej., WR=0 en todas), también se mostrará aquí.
        if worst_entry and (
                not best_entry or (worst_entry[0], worst_entry[1], worst_entry[2]) != (best_entry[0], best_entry[1],
                                                                                       best_entry[2])):
            lines.append(
                f"⚠️ Peor: <b>{worst_entry[0]}</b> ({worst_entry[1]} · {worst_entry[2]})\nTotal = {worst_entry[3]}\nWR = {worst_entry[4]:.1f}%"
            )

        # Disclaimer
        lines.append("\n🔎 <i>Nota:</i> compara TFs y lados para el mismo par; los rendimientos pueden variar.")

        return "\n".join(lines)

    def fmt_close(self, ev: dict) -> str:
        """Formatea el cierre de una posición (HTML).

        Añade, si está disponible, un bloque de "Ejecución" similar al de apertura,
        mostrando estado, lado, cantidad, precio de cierre/orden, apalancamiento y margen.
        """
        meta = ev.get('meta') or {}
        interval = meta.get('interval') if isinstance(meta, dict) else None
        outcome = ev.get('outcome')
        icon = {
            "POS": "✅",
            "NEG": "❌",
            "EVEN": "➖",
        }.get(str(outcome).upper(), "ℹ️")

        # Encabezado base con info principal
        # Incluimos PnL bruto y, si está disponible, PnL neto y tarifas
        fees_total = None
        pnl_net = None
        try:
            v = ev.get('fees')
            if v is None and isinstance(meta, dict):
                v = meta.get('fees_total')
            if v is not None:
                fees_total = float(v)
        except Exception:
            fees_total = None
        try:
            pn = ev.get('pnl_net')
            if pn is not None:
                pnl_net = float(pn)
        except Exception:
            pnl_net = None

        # Encabezado según mercado
        try:
            category = str((meta or {}).get('category') or '').lower()
        except Exception:
            category = ''
        is_futures = (category == 'linear')
        side_raw = str(ev.get('side') or '').upper()
        side_disp = side_raw if is_futures and side_raw in ('LONG', 'SHORT') else 'SPOT'
        lines = [
            f"{icon} CLOSE — {ev.get('symbol')} ({side_disp})"
        ]
        # Motivo de cierre (si está disponible), antes del TF
        try:
            reason_key = str((ev.get('reason') or '')).upper()
            reason_h = {
                'TRAIL_STOP': 'Trailing stop',
                'OPPOSITE_CONDITION': 'Condición contraria',
                'CLOSE_CONDITION': 'Condición de cierre',
            }.get(reason_key)
            # Fallback: inferir si no viene
            if not reason_h:
                side_ev = str(ev.get('side') or '').lower()
                if side_ev == 'long':
                    if bool(ev.get('cond_short')):
                        reason_h = 'Condición contraria'
                    elif bool(ev.get('close_long')):
                        reason_h = 'Condición de cierre'
                elif side_ev == 'short':
                    if bool(ev.get('cond_long')):
                        reason_h = 'Condición contraria'
                    elif bool(ev.get('close_short')):
                        reason_h = 'Condición de cierre'
            if reason_h:
                lines.append(f"🔖 Motivo: {reason_h}")
        except Exception:
            pass
        if interval:
            lines.append(f"⏱ TF: {interval}")
        # Duración (mismo formato que la trade card)
        try:
            dur_text = self._compute_duration_text(ev)
            if dur_text:
                lines.append(f"• Duración: <b>{dur_text}</b>")
        except Exception:
            pass
        # Cuerpo principal
        entry_v = ev.get('entry')
        exit_v = ev.get('exit')
        pnl_v = ev.get('pnl')
        gross_pnl, pnl_net_calc = self._compute_accumulated_pnl(ev)
        pnl_disp_val = gross_pnl if gross_pnl is not None else self._safe_float(pnl_v)
        if pnl_disp_val is not None:
            pnl_disp = _fmt_num(pnl_disp_val)
        elif pnl_v is not None:
            pnl_disp = str(pnl_v)
        else:
            pnl_disp = "?"
        lines.append(f"\n💰 Entrada: {entry_v} → Salida: {exit_v}")
        lines.append(f"📊 PnL (bruto): {pnl_disp}")
        # Resultado humano con icono
        try:
            out_up = str(outcome).upper()
            human_out = {'POS': 'Positivo', 'NEG': 'Negativo', 'EVEN': 'Neutro'}.get(out_up, str(outcome))
            out_icon = '🟢' if out_up == 'POS' else ('🔴' if out_up == 'NEG' else '⚪️')
            lines.append(f"{out_icon} Trade: {human_out}")
        except Exception:
            pass
        # Tarifas: desglosar si están disponibles (omitidas si modo offline)
        is_offline = bool(ev.get('offline') or (isinstance(meta, dict) and meta.get('offline')))
        fees_open = None
        fees_close = None
        if not is_offline:
            try:
                if isinstance(meta, dict):
                    if meta.get('fees_open') is not None:
                        fees_open = float(meta.get('fees_open'))
                    if meta.get('fees_close') is not None:
                        fees_close = float(meta.get('fees_close'))
            except Exception:
                pass
            if (fees_open is not None) or (fees_close is not None) or (fees_total is not None):
                fo = f"{fees_open:.6f}" if fees_open is not None else "?"
                fc = f"{fees_close:.6f}" if fees_close is not None else "?"
                ft = f"{fees_total:.6f}" if fees_total is not None else "?"
                lines.append("\n💸 Tarifas:")
                lines.append(f"   • Apertura: {fo} USDT")
                lines.append(f"   • Cierre: {fc} USDT")
                lines.append(f"   • Total: {ft} USDT")
        # Funding (si existe)
        funding = None
        try:
            fv = ev.get('funding')
            if fv is None and isinstance(meta, dict):
                fv = meta.get('funding_usdt')
            if fv is not None:
                funding = float(fv)
        except Exception:
            funding = None
        if pnl_net_calc is not None:
            pnl_net = pnl_net_calc
        if (funding is not None) and (funding > 0):
            # Mostrar sólo si es > 0 como se solicitó
            lines.append(f"\n🏦 Funding: +{funding:.6f} USDT (pagado)")
        if pnl_net is not None:
            if (funding is not None) and (funding > 0):
                lines.append(f"\n📈 PnL neto (después de tarifas y funding): {pnl_net:.6f} USDT")
            else:
                lines.append(f"\n📈 PnL neto (después de tarifas): {pnl_net:.6f} USDT")
        # Cambios en capital ficticio si están disponibles
        try:
            pd = (meta or {}).get('paper_delta')
            pb = (meta or {}).get('paper_balance')
            if pd is not None:
                try:
                    pdv = float(pd)
                    sign = '+' if pdv >= 0 else ''
                    lines.append(f"• Δ: <b>{sign}{_fmt_num(pdv)}</b> USDT")
                except Exception:
                    lines.append(f"• Δ: <b>{pd}</b> USDT")
            if pb is not None:
                try:
                    lines.append(f"• Capital: <b>{_fmt_num(float(pb))}</b> USDT")
                except Exception:
                    lines.append(f"• Capital: <b>{pb}</b> USDT")
        except Exception:
            pass
        # Rendimiento neto ponderado (por cantidades). En futuros mostrar ROE (multiplicado por leverage).
        gross_pct, net_pct = self._compute_realized_return_pct(ev)
        meta_obj = (ev.get('meta') or {})
        # Preferir ROE directo usando margen inicial si está disponible
        try:
            margin0 = float(meta_obj.get('margin_initial_usdt')) if meta_obj.get(
                'margin_initial_usdt') is not None else None
        except Exception:
            margin0 = None
        roe_from_margin = None
        if margin0 and margin0 > 0:
            try:
                # Reutilizamos PnL neto acumulado calculado antes
                pnl_net_calc = None
                try:
                    # localizar variable calculada arriba en este contexto
                    pnl_net_calc = pnl_net
                except Exception:
                    pnl_net_calc = None
                if pnl_net_calc is None:
                    try:
                        _, pnl_net_calc = self._compute_accumulated_pnl(ev)
                    except Exception:
                        pnl_net_calc = None
                if pnl_net_calc is not None:
                    roe_from_margin = (float(pnl_net_calc) / float(margin0)) * 100.0
            except Exception:
                roe_from_margin = None
        if roe_from_margin is not None:
            lines.append(f"📏 % ponderado: {roe_from_margin:+.2f}% neto (ROE)")
        elif net_pct is not None:
            try:
                category = str(meta_obj.get('category') or '').lower()
            except Exception:
                category = ''
            lev = self._get_leverage(ev)
            if category == 'linear' and lev and lev > 1:
                roe_pct = net_pct * lev
                lines.append(f"📏 % ponderado: {roe_pct:+.2f}% neto (ROE)")
            else:
                lines.append(f"📏 % ponderado: {net_pct:+.2f}% neto")
        # A partir de aquí, la Auditoría permanece igual

        # Bloque de auditoría: flags de cierre y snapshot de indicadores
        try:
            side_ev = str(ev.get('side') or '').lower()
            # Flags de cierre/condición según el lado de la posición
            if side_ev == 'long':
                cl = ev.get('close_long')
                cs = ev.get('cond_short')
                lines.append("\n🔍 <b>Auditoría</b>")
                lines.append(f"• Flags: close_long={bool(cl)} · cond_short={bool(cs)}")
            elif side_ev == 'short':
                cs = ev.get('close_short')
                cl = ev.get('cond_long')
                lines.append("\n🔍 <b>Auditoría</b>")
                lines.append(f"• Flags: close_short={bool(cs)} · cond_long={bool(cl)}")
            # Indicadores si están disponibles
            adx = ev.get('adx')
            if adx is not None:
                trend = ev.get('adx_trend')
                paren = adx_trend_arrow(trend)
                try:
                    adx_s = f"{float(adx):.2f}"
                except Exception:
                    adx_s = str(adx)
                lines.append(f"• ADX={adx_s}{paren}")
            lb = ev.get('lazybear')
            if lb is not None:
                try:
                    lb_s = f"{float(lb):.4f}"
                except Exception:
                    lb_s = str(lb)
                lb_color = ev.get('lb_color')
                if lb_color:
                    lines.append(f"• LB={lb_s} ({lb_color})")
                else:
                    lines.append(f"• LB={lb_s}")
            emaf = ev.get('ema_fast')
            emas = ev.get('ema_slow')
            if (emaf is not None) or (emas is not None):
                try:
                    ef = f"{float(emaf):.2f}" if emaf is not None else '?'
                    es = f"{float(emas):.2f}" if emas is not None else '?'
                except Exception:
                    ef = str(emaf)
                    es = str(emas)
                lines.append(f"• EMAf/EMAs: {ef}/{es}")
        except Exception:
            pass

        # Intentar obtener detalles de ejecución desde ev['order'] o equivalentes
        od = None
        try:
            if isinstance(ev.get('order'), dict):
                od = ev.get('order')
            elif isinstance(ev.get('order_close'), dict):
                od = ev.get('order_close')
            elif isinstance(meta, dict) and isinstance(meta.get('order_close'), dict):
                od = meta.get('order_close')
        except Exception:
            od = None

        # Construir bloque de ejecución
        exec_lines = ["\n⚙️ <b>Ejecución</b>"]
        action = 'CLOSE'
        side = ev.get('side')
        reason = None

        if isinstance(od, dict):
            executed = od.get('executed')
            action = od.get('action') or action
            qty = od.get('qty')
            price = od.get('price')
            lev = od.get('leverage')
            margin = od.get('margin')
            reason = od.get('reason')
        else:
            # Fallbacks desde el propio evento/meta
            # No asumir ejecución real si no hay detalles de orden
            executed = None
            # Preferir cantidad del evento si está disponible
            qty = ev.get('qty') or ev.get('qty_closed') or (meta or {}).get('qty_closed') or (meta or {}).get('qty')
            price = ev.get('exit')
            lev = (meta or {}).get('leverage') or (meta or {}).get('lev')
            margin = (meta or {}).get('margin') or (meta or {}).get('tradeMode')

        # Estado
        try:
            exec_lines.append(f"• Estado: {'EJECUTADA' if executed else 'ENVIADA'} ({action})")
        except Exception:
            exec_lines.append(f"• Estado: ({action})")
        # Cantidad
        if qty is not None:
            try:
                exec_lines.append(f"• Cantidad: {float(qty):.8f}")
            except Exception:
                exec_lines.append(f"• Cantidad: {qty}")
        # Precio de cierre/orden
        if price is not None:
            try:
                exec_lines.append(f"• Precio cierre: {float(price)}")
            except Exception:
                exec_lines.append(f"• Precio cierre: {price}")
        # Leverage y margen
        if lev is not None:
            exec_lines.append(f"• Leverage: x{lev}")
        if margin is not None:
            try:
                exec_lines.append(f"• Margen: {str(margin).upper()}")
            except Exception:
                exec_lines.append(f"• Margen: {margin}")
        # Tipo maker/taker si disponible
        try:
            liq = od.get('liquidity')
        except Exception:
            liq = None
        if liq:
            try:
                exec_lines.append(f"• Tipo: {str(liq).upper()}")
            except Exception:
                exec_lines.append(f"• Tipo: {liq}")
        # Motivo si no se ejecutó
        if (executed is False) and reason:
            exec_lines.append(f"• Motivo: {reason}")

        # Unir everything
        lines.extend(exec_lines)
        return "\n".join(lines)
