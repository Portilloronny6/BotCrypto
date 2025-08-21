import asyncio
import logging
import contextlib
import time

from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.filters import CommandStart
from aiogram.types import Message, ReplyKeyboardMarkup, KeyboardButton, InlineKeyboardMarkup, InlineKeyboardButton, \
    CallbackQuery
from aiogram.exceptions import TelegramRetryAfter, TelegramForbiddenError, TelegramBadRequest, TelegramNetworkError
from dataclasses import dataclass, field
from typing import Optional, Set, Callable, List, Any, Dict, Tuple, Awaitable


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
    get_open_positions: Optional[Callable[[], List[Any]]] = None
    get_stats: Optional[Callable[[], Dict[str, Dict[str, Any]]]] = None
    get_indicators: Optional[Callable[[], Dict[str, Dict[str, Any]]]] = None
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
    # Símbolos y TF disponibles en el flujo de configuración (se sobreescriben desde App)
    allowed_symbols: List[str] = field(
        default_factory=lambda: ["BTCUSDT", "ETHUSDT", "BNBUSDT", "THETAUSDT", "SOLUSDT", "XRPUSDT"])
    tf_choices: List[Tuple[str, str]] = field(
        default_factory=lambda: [("1m", "1m"), ("15m", "15m"), ("1h", "1h"), ("4h", "4h"), ("1d", "1d"), ("1w", "1w"),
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
    _per_chat_spacing: float = 1.1     # ~1 msg/seg por chat

    # Coalescing buffers por chat
    _buf: Dict[int, List[str]] = field(default_factory=dict)
    _buf_task: Dict[int, asyncio.Task] = field(default_factory=dict)
    _buf_window: float = 0.5  # ventana de acumulación en segundos

    async def start(self):
        """Inicializa bot/dispatcher, registra handlers y lanza el polling."""
        self.bot = Bot(self.token, default=DefaultBotProperties(parse_mode='HTML'))
        self.dp = Dispatcher()

        # Helper para obtener una etiqueta legible del usuario/chat (para logs)
        def _label_from_message(msg: Message) -> str:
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
            try:
                return str(msg.chat.id)
            except Exception:
                return "unknown"

        # Tarea en segundo plano que emite resumen de altas/bajas cada X minutos
        async def _subscriptions_logger_loop():
            while True:
                try:
                    await asyncio.sleep(self.log_interval_seconds)
                    subs = list(self._recent_subscribed)
                    unsubs = list(self._recent_unsubscribed)
                    # Limpiar buffers para el próximo ciclo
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
                    # Adjuntar snapshot de indicadores si está disponible
                    snap_lines = []
                    if self.get_indicators:
                        try:
                            snap = self.get_indicators()
                        except Exception:
                            logging.exception("Error obteniendo snapshot de indicadores")
                            snap = None
                        if snap:
                            snap_lines.append("Indicadores recientes:")
                            # Soportar dos formas: {sym: {tf: {vals}}} o {"sym:tf": {vals}}
                            try:
                                for sym in sorted(snap.keys()):
                                    v = snap.get(sym)
                                    if isinstance(v, dict) and any(isinstance(x, dict) for x in v.values()):
                                        # Anidado por TF
                                        for tf in sorted(v.keys()):
                                            vals = v.get(tf) or {}
                                            emaf = vals.get("ema_fast")
                                            emas = vals.get("ema_slow")
                                            atr = vals.get("atr")
                                            adx = vals.get("adx")
                                            lb = vals.get("lazybear")
                                            price = vals.get("price")
                                            snap_lines.append(
                                                f"  {sym} {tf}: ema10={emaf} ema55={emas} adx={adx} atr={atr} lb={lb} price={price}"
                                            )
                                    else:
                                        # Llave plana "SYM:TF"
                                        vals = v or {}
                                        emaf = vals.get("ema_fast")
                                        emas = vals.get("ema_slow")
                                        atr = vals.get("atr")
                                        adx = vals.get("adx")
                                        lb = vals.get("lazybear")
                                        price = vals.get("price")
                                        snap_lines.append(
                                            f"  {sym}: ema10={emaf} ema55={emas} adx={adx} atr={atr} lb={lb} price={price}"
                                        )
                            except Exception:
                                logging.exception("Error formateando snapshot de indicadores")
                    if snap_lines:
                        lines.append("")
                        lines.extend(snap_lines)
                    logging.info("\n".join(lines))
                except Exception:
                    logging.exception("Error registrando resumen de suscripciones")

        keyboard = ReplyKeyboardMarkup(
            keyboard=[
                [KeyboardButton(text="⚙️ Configurar"), KeyboardButton(text="📂 Posiciones abiertas")],
                [KeyboardButton(text="📊 Estadísticas"), KeyboardButton(text="🧾 Suscripciones activas")],
            ],
            resize_keyboard=True,
        )

        # Helpers para construir teclados inline reutilizables
        def _build_symbols_kb() -> InlineKeyboardMarkup:
            rows: List[List[InlineKeyboardButton]] = []
            row: List[InlineKeyboardButton] = []
            for i, sym in enumerate(self.allowed_symbols, start=1):
                row.append(InlineKeyboardButton(text=sym, callback_data=f"sym:{sym}"))
                if i % 2 == 0:
                    rows.append(row)
                    row = []
            if row:
                rows.append(row)
            rows.append([InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")])
            return InlineKeyboardMarkup(inline_keyboard=rows)

        def _build_tf_kb() -> InlineKeyboardMarkup:
            rows: List[List[InlineKeyboardButton]] = []
            row: List[InlineKeyboardButton] = []
            for i, (label, tf_internal) in enumerate(self.tf_choices, start=1):
                row.append(InlineKeyboardButton(text=label, callback_data=f"tf:{tf_internal}"))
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

        def _render_subs_view(chat_id: int) -> Tuple[str, InlineKeyboardMarkup]:
            subs = self.subscriptions.get(chat_id, set())
            if not subs:
                text = "No tienes suscripciones activas. Usa ⚙️ Configurar para agregarlas."
                kb = InlineKeyboardMarkup(
                    inline_keyboard=[[InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")]])
                return text, kb
            items = sorted(list(subs), key=lambda x: (x[0], x[1]))
            lines = ["🧾 <b>Suscripciones activas</b>:"]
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
            # Fila de acciones
            btn_rows.append([InlineKeyboardButton(text="❎ Cancelar todas", callback_data="unsuball")])
            btn_rows.append([InlineKeyboardButton(text="⬅️ Menú", callback_data="back:main")])
            return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=btn_rows)

        @self.dp.message(CommandStart())
        async def handle_start(msg: Message):
            """Suscribe el chat que envía /start y confirma por mensaje."""
            prev = msg.chat.id in self.chat_ids
            self.chat_ids.add(msg.chat.id)
            if not prev:
                self._recent_subscribed.append((msg.chat.id, _label_from_message(msg)))
            await msg.answer(
                "👋 Mamaguevo! Bienvenido al <b>BotPortillo</b>\n\n"
                "✅ Has quedado suscrito a las notificaciones.\n"
                "• Usa ⚙️ Configurar para elegir símbolo y temporalidad.\n"
                "• Toca 📂 Posiciones abiertas para ver tus posiciones actuales.\n"
                "• Revisa 📊 Estadísticas para ver tu rendimiento.\n\n"
                "Escribe /stop para desuscribirte cuando quieras.\n\n"
                "🔎 <i>Disclaimer:</i> este bot funciona mejor en temporalidades altas (≥ 1h).",
                reply_markup=keyboard,
            )

        @self.dp.message(F.text == "/stop")
        async def handle_stop(msg: Message):
            """Desuscribe el chat que envía /stop, limpia sus suscripciones y notifica al orquestador."""
            was = msg.chat.id in self.chat_ids
            self.chat_ids.discard(msg.chat.id)
            if was:
                self._recent_unsubscribed.append((msg.chat.id, _label_from_message(msg)))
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

        @self.dp.message(F.text == "⚙️ Configurar")
        async def handle_config(msg: Message):
            """Inicia el flujo de configuración: primero elige símbolo."""
            prev = msg.chat.id in self.chat_ids
            self.chat_ids.add(msg.chat.id)
            if not prev:
                self._recent_subscribed.append((msg.chat.id, _label_from_message(msg)))
            await msg.answer("Elige el símbolo:", reply_markup=_build_symbols_kb())

        @self.dp.callback_query(F.data.startswith("sym:"))
        async def handle_sym(call: CallbackQuery):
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
                        lbl = _label_from_message(label_msg)
                    except Exception:
                        lbl = str(chat_id)
                else:
                    lbl = str(chat_id)
                self._recent_subscribed.append((chat_id, lbl))
            self._pending_symbol[chat_id] = sym
            await call.message.edit_text(f"Símbolo: <b>{sym}</b>\nAhora elige la temporalidad:",
                                         reply_markup=_build_tf_kb())
            await call.answer()

        @self.dp.callback_query(F.data.startswith("tf:"))
        async def handle_tf(call: CallbackQuery):
            tf_internal = call.data.split(":", 1)[1]
            chat_id = call.message.chat.id if call.message else call.from_user.id
            sym = self._pending_symbol.get(chat_id)
            if not sym:
                await call.answer("Primero elige un símbolo.", show_alert=True)
                return
            subs = self.subscriptions.setdefault(chat_id, set())
            if (sym, tf_internal) in subs:
                # No agregar duplicado, avisar
                await call.answer("Ya existe esta suscripción.", show_alert=True)
                await call.message.edit_text(
                    f"⚠️ Ya estás suscrito a <b>{sym}</b> — TF=<b>{tf_internal}</b>.\nUsa ⚙️ Configurar para agregar otras combinaciones.")
                return
            subs.add((sym, tf_internal))
            # Notificar al orquestador para activar stream bajo demanda
            if self.on_subscribe:
                try:
                    await self.on_subscribe(sym, tf_internal)
                except Exception:
                    pass
            # Confirmar al usuario
            await call.message.edit_text(
                f"✅ Suscripción guardada: <b>{sym}</b> — TF=<b>{tf_internal}</b>\nPuedes agregar más pares/TF desde ⚙️ Configurar.")
            await call.answer("Suscripción guardada")

        @self.dp.message(F.text == "📂 Posiciones abiertas")
        async def handle_open_positions(msg: Message):
            """Responde con el listado de posiciones abiertas usando el proveedor configurado."""
            if not self.get_open_positions:
                await msg.answer("No hay soporte para listar posiciones en este bot.")
                return
            try:
                positions = self.get_open_positions()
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
            text = self.fmt_positions(positions, indicators=snapshot)
            await msg.answer(text)

        @self.dp.message(F.text == "📊 Estadísticas")
        async def handle_stats_button(msg: Message):
            """Responde con estadísticas TP/SL por símbolo."""
            if not self.get_stats:
                await msg.answer("No hay soporte para estadísticas en este bot.")
                return
            try:
                stats = self.get_stats()
            except Exception as e:
                await msg.answer(f"Error obteniendo estadísticas: {e}")
                return
            await msg.answer(self.fmt_stats(stats))

        @self.dp.message(F.text == "/stats")
        async def handle_stats_command(msg: Message):
            if not self.get_stats:
                await msg.answer("No hay soporte para estadísticas en este bot.")
                return
            try:
                stats = self.get_stats()
            except Exception as e:
                await msg.answer(f"Error obteniendo estadísticas: {e}")
                return
            await msg.answer(self.fmt_stats(stats))

        @self.dp.message(F.text == "🧾 Suscripciones activas")
        async def handle_list_subscriptions(msg: Message):
            chat_id = msg.chat.id
            text, kb = _render_subs_view(chat_id)
            await msg.answer(text, reply_markup=kb)

        # Navegación hacia atrás y cancelación de suscripciones
        @self.dp.callback_query(F.data == "back:main")
        async def handle_back_main(call: CallbackQuery):
            try:
                if call.message:
                    await call.message.edit_text("⬅️ Volviste al menú principal. Usa los botones de abajo.")
            except Exception:
                pass
            await call.answer()

        @self.dp.callback_query(F.data == "back:symbols")
        async def handle_back_symbols(call: CallbackQuery):
            chat_id = call.message.chat.id if call.message else call.from_user.id
            # Limpiar símbolo pendiente para re-selección
            with contextlib.suppress(Exception):
                self._pending_symbol.pop(chat_id, None)
            try:
                if call.message:
                    await call.message.edit_text("Elige el símbolo:", reply_markup=_build_symbols_kb())
            except Exception:
                pass
            await call.answer()

        @self.dp.callback_query(F.data.startswith("unsub:"))
        async def handle_unsub(call: CallbackQuery):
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
            text, kb = _render_subs_view(chat_id)
            try:
                if call.message:
                    await call.message.edit_text(text, reply_markup=kb)
            except Exception:
                pass
            # Enviar confirmación visible al chat
            try:
                confirm = (
                    f"❌ Se canceló la suscripción: <b>{sym}</b> — TF=<b>{tf}</b>"
                    if changed else f"No estabas suscrito a <b>{sym}</b> — TF=<b>{tf}</b>"
                )
                if call.message:
                    await call.message.answer(confirm)
                else:
                    with contextlib.suppress(Exception):
                        await self.bot.send_message(chat_id, confirm)
            except Exception:
                pass
            await call.answer("Suscripción cancelada" if changed else "No estaba suscrito", show_alert=not changed)

        @self.dp.callback_query(F.data == "unsuball")
        async def handle_unsub_all(call: CallbackQuery):
            chat_id = call.message.chat.id if call.message else call.from_user.id
            removed = list(self.subscriptions.pop(chat_id, set()))
            if self.on_unsubscribe:
                for sym, tf in removed:
                    with contextlib.suppress(Exception):
                        await self.on_unsubscribe(sym, tf)
            text, kb = _render_subs_view(chat_id)
            try:
                if call.message:
                    await call.message.edit_text(text, reply_markup=kb)
            except Exception:
                pass
            # Enviar confirmación visible al chat sobre el resultado
            try:
                n = len(removed)
                confirm = (
                    "❎ Se cancelaron todas las suscripciones" if n > 0 else "No tenías suscripciones activas."
                ) if n > 1 else (
                    "❎ Se canceló 1 suscripción" if n == 1 else "No tenías suscripciones activas."
                )
                if call.message:
                    await call.message.answer(confirm)
                else:
                    with contextlib.suppress(Exception):
                        await self.bot.send_message(chat_id, confirm)
            except Exception:
                pass
            await call.answer(f"Se cancelaron {len(removed)} suscripciones")

        # ==============================
        # Catch-all logging handlers
        # ==============================
        @self.dp.message()
        async def handle_any_message(msg: Message):
            """Registra en logs quién envió qué mensaje (texto/caption o tipo de contenido)."""
            try:
                u = msg.from_user
                chat = msg.chat
                user_id = u.id if u else None
                username = f"@{u.username}" if u and getattr(u, 'username', None) else None
                fullname = (
                    f"{getattr(u, 'first_name', '') or ''} {getattr(u, 'last_name', '') or ''}").strip() if u else None
                who = username or fullname or (str(user_id) if user_id is not None else _label_from_message(msg))
                chat_id = getattr(chat, 'id', None) if chat else None
                chat_type = getattr(chat, 'type', None) if chat else None
                text = getattr(msg, 'text', None)
                caption = getattr(msg, 'caption', None)
                content_type = getattr(msg, 'content_type', None)
                what = text or caption or f"<non-text:{content_type}>"
                logging.info(f"[Telegram] Msg from {who} (uid={user_id}) in chat {chat_id} [{chat_type}]: {what}")
            except Exception:
                logging.exception("Error registrando mensaje entrante")

        @self.dp.callback_query()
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

        # tareas en segundo plano: logger, sender y polling
        self._subs_log_task = asyncio.create_task(_subscriptions_logger_loop())
        # iniciar sender loop
        if self._sender_task is None or self._sender_task.done():
            self._sender_task = asyncio.create_task(self._sender_loop())
        self._polling_task = asyncio.create_task(self.dp.start_polling(self.bot))

    async def _safe_send_once(self, chat_id: int, text: str, kwargs: Dict[str, Any]):
        await self.bot.send_message(chat_id, text, **kwargs)

    async def _safe_send(self, chat_id: int, text: str, kwargs: Optional[Dict[str, Any]] = None):
        if kwargs is None:
            kwargs = {"disable_web_page_preview": True}
        attempts = 0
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
                await self._safe_send_once(chat_id, text, kwargs)
                self._per_chat_last_send[chat_id] = time.monotonic()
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
                    logging.warning(f"[Telegram] Network error (attempt {attempts}) chat {chat_id}: {e}. Retry in {backoff}s")
                    await asyncio.sleep(backoff)
                    continue
                logging.warning(f"[Telegram] Network error dando por fallido chat {chat_id}: {e}")
                return
            except TelegramBadRequest as e:
                logging.warning(f"[Telegram] BadRequest enviando a {chat_id}: {e}")
                return
            except Exception:
                logging.exception(f"[Telegram] Error inesperado enviando a {chat_id}")
                return

    async def _sender_loop(self):
        while True:
            chat_id, text, kwargs = await self._out_q.get()
            try:
                await self._safe_send(chat_id, text, kwargs)
            finally:
                self._out_q.task_done()

    async def _enqueue(self, chat_id: int, text: str, kwargs: Optional[Dict[str, Any]] = None):
        # Evitar bloqueo total si la cola está llena; hacer put con espera corta
        try:
            await self._out_q.put((chat_id, text, kwargs or {"disable_web_page_preview": True}))
        except Exception:
            # fallback
            await self._out_q.put((chat_id, text, kwargs or {"disable_web_page_preview": True}))

    async def _flush_buf(self, chat_id: int):
        await asyncio.sleep(self._buf_window)
        lines = self._buf.pop(chat_id, None) or []
        if not lines:
            return
        text = "\n\n".join(lines)
        await self._enqueue(chat_id, text)

    async def _send_coalesced(self, chat_id: int, text: str):
        bucket = self._buf.setdefault(chat_id, [])
        bucket.append(text)
        task = self._buf_task.get(chat_id)
        if task and not task.done():
            return
        self._buf_task[chat_id] = asyncio.create_task(self._flush_buf(chat_id))

    def _is_coalescable(self, text: str) -> bool:
        # Coalescer sólo "Condición de mercado"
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
        for cid in target_ids:
            if coalesce:
                await self._send_coalesced(cid, text)
            else:
                await self._enqueue(cid, text)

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
        for t in (self._subs_log_task, self._polling_task, self._sender_task):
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
        """Formatea una señal de trading para Telegram (HTML)."""
        return (
            f"📣 <b>{sig.get('type', 'SIGNAL')}</b>\n"
            f"• {sig.get('symbol')}  TF={sig.get('interval')}\n"
            f"• Precio: <b>{sig.get('price')}</b>\n\n"
            f"ADX={sig.get('adx')}\nLB={sig.get('lazybear')}\n"
            f"EMAf/EMAs: {sig.get('ema_fast')}/{sig.get('ema_slow')}"
        )

    @staticmethod
    def fmt_market_condition(cond: dict) -> str:
        """Formatea la condición de mercado para Telegram (HTML)."""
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

        return (
            f"📊 <b>Condición de mercado</b>\n"
            f"• {cond.get('symbol')}\n"
            f"• TF={cond.get('interval')}\n"
            f"• Precio: <b>{cond.get('price')}</b>\n\n"
            f"• Estado: <b>{state_line}</b>\n\n"
            f"• LazyBear: {lb_color}\n"
            f"• ADX: {cond.get('adx')} ({adx_trend})\n"
            f"• EMAf/EMAs: {cond.get('ema_fast')}/{cond.get('ema_slow')}\n\n"
            f"• Diagnóstico: {desc}"
        )

    @staticmethod
    def fmt_tp_sl(ev: dict) -> str:
        """Formatea un evento de TP o SL para Telegram (HTML)."""
        icon = "🎯 TP" if ev.get("type") == "TP_HIT" else "🛑 SL"
        return (
            f"{icon} — <b>{ev.get('symbol')}</b> ({ev.get('side')})\n"
            f"• Precio: {ev.get('price')}\n"
            f"• TP={ev.get('tp')}\nSL={ev.get('sl')}\n"
        )

    @staticmethod
    def fmt_open(ev: dict) -> str:
        """Formatea la apertura de una posición (sin TP/SL) (HTML)."""
        meta = ev.get('meta') or {}
        interval = meta.get('interval') if isinstance(meta, dict) else None
        iv_s = f" TF={interval}" if interval else ""
        return (
            f"✅ <b>OPEN</b> — <b>{ev.get('symbol')}</b> ({ev.get('side')}){iv_s}\n"
            f"• Entrada: <b>{ev.get('price')}</b>\n"
        )

    @staticmethod
    def fmt_positions(positions: List[Any], indicators: Optional[Dict[str, Dict[str, Any]]] = None) -> str:
        """Formatea una lista de posiciones abiertas para su envío por Telegram.

        Acepta objetos con atributos (dataclasses) o diccionarios con claves:
        symbol, side, meta, open.
        Además, si se provee `indicators`, se espera formato {sym: {tf: {"price": ...}}}
        para calcular el % vs precio de entrada al momento de la solicitud.
        """
        if not positions:
            return "📂 No hay posiciones abiertas."

        def _get(obj, name, default=None):
            if hasattr(obj, name):
                return getattr(obj, name)
            if isinstance(obj, dict):
                return obj.get(name, default)
            return default

        def _current_price(sym: str, tf: Optional[str]) -> Optional[float]:
            try:
                if not indicators:
                    return None
                bucket = indicators.get(sym)
                if not isinstance(bucket, dict):
                    return None
                if tf and isinstance(bucket.get(tf), dict):
                    val = bucket[tf].get("price")
                    return float(val) if val is not None else None
                # fallback: primer TF con price
                for tfk, vals in bucket.items():
                    if isinstance(vals, dict) and (vals.get("price") is not None):
                        return float(vals.get("price"))
            except Exception:
                return None
            return None

        def _pct_change(entry: Any, cur: Any, side: Any) -> Optional[float]:
            try:
                e = float(entry)
                c = float(cur)
                if e <= 0 or c <= 0:
                    return None
                s = str(side).lower()
                if s in ("short", "sell"):
                    return (e - c) / e * 100.0
                # default long/buy
                return (c - e) / e * 100.0
            except Exception:
                return None

        lines = ["📂 <b>Posiciones abiertas</b>:\n"]
        for p in positions:
            if not _get(p, "open", True):
                continue
            sym = _get(p, "symbol", "?")
            side = _get(p, "side", "?")
            meta = _get(p, "meta", {}) or {}
            interval = meta.get("interval") if isinstance(meta, dict) else None
            entry = meta.get("entry") if isinstance(meta, dict) else None
            iv_s = f"\nTF={interval}" if interval else ""
            en_s = f"\nEntrada={entry}" if entry is not None else ""
            # calcular % si tenemos entry y precio actual
            delta_s = ""
            try:
                cur = _current_price(str(sym), str(interval) if interval else None)
                pct = _pct_change(entry, cur, side) if (entry is not None and cur is not None) else None
                if pct is not None:
                    delta_s = f"\nΔ={pct:+.2f}%"
            except Exception:
                pass
            lines.append(f"• <b>{sym}</b> ({side}){iv_s}{en_s}{delta_s}\n")
        return "\n".join(lines)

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
                "(Revisa el proveedor de get_stats: debe devolver conteos por símbolo/TF/lado.)"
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

            lines.append(f"\n<b>{sym}</b> — Total={sym_tot}, WR={sym_wr:.1f}%")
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
                        tf_pnls_lines.append(f"  {tf}: {tf_pnl:.2f}")
                    sym_pnl += tf_pnl if tf != "ALL" else 0.0
                if tf_pnls_lines:
                    lines.append("💰 PnL por TF:")
                    lines.extend(tf_pnls_lines)
                # Agregar PnL del símbolo y acumular global
                lines.append(f"Σ PnL {sym}: <b>{sym_pnl:.2f}</b>")
                grand_pnl += sym_pnl
            except Exception:
                pass

        # Totales globales
        grand_total = grand_pos + grand_neg + grand_even
        overall_wr = (grand_pos / grand_total * 100.0) if grand_total > 0 else 0.0
        lines.append(
            f"\n— <b>Totales</b>:\n🟢 {grand_pos}\n🔴 {grand_neg}\n➖ {grand_even}\n"
            f"Total operaciones={grand_total}\nWR={overall_wr:.1f}%\n💎 PnL total global: <b>{grand_pnl:.2f}</b>\n"
        )

        # Mejores/peores combinaciones (símbolo+TF+lado)
        if best_entry:
            lines.append(
                f"🏆 Mejor: <b>{best_entry[0]}</b> ({best_entry[1]} · {best_entry[2]})\nTotal={best_entry[3]}\nWR={best_entry[4]:.1f}%"
            )
        if worst_entry and (
                not best_entry or (worst_entry[0], worst_entry[1], worst_entry[2]) != (best_entry[0], best_entry[1],
                                                                                       best_entry[2])):
            lines.append(
                f"⚠️ Peor: <b>{worst_entry[0]}</b> ({worst_entry[1]} · {worst_entry[2]})\nTotal={worst_entry[3]}\nWR={worst_entry[4]:.1f}%"
            )

        # Disclaimer
        lines.append("\n🔎 <i>Nota:</i> compara TFs y lados para el mismo par; los rendimientos pueden variar.")

        return "\n".join(lines)

    @staticmethod
    def fmt_close(ev: dict) -> str:
        """Formatea el cierre de una posición (HTML)."""
        meta = ev.get('meta') or {}
        interval = meta.get('interval') if isinstance(meta, dict) else None
        iv_s = f"\nTF={interval}" if interval else ""
        outcome = ev.get('outcome')
        icon = {
            "POS": "✅",
            "NEG": "❌",
            "EVEN": "➖",
        }.get(str(outcome).upper(), "ℹ️")
        return (
            f"{icon} <b>CLOSE</b> — <b>{ev.get('symbol')}</b> ({ev.get('side')}){iv_s}\n"
            f"• Entrada: {ev.get('entry')}  →  Salida: <b>{ev.get('exit')}</b>\n"
            f"• PnL: <b>{ev.get('pnl')}</b>  Resultado: <b>{outcome}</b>\n"
        )


if __name__ == "__main__":
    # CLI para enviar mensajes rápidos por ID de chat/usuario
    import argparse
    import os

    try:
        # Cargar variables de entorno desde .env si existe
        from dotenv import load_dotenv  # type: ignore

        load_dotenv()
    except Exception:
        pass

    parser = argparse.ArgumentParser(
        description="Enviar un mensaje vía Telegram Bot a uno o varios IDs de chat/usuario.",
        epilog=(
            "Ejemplos:\n"
            "  python -m bot.notify.telegram --user 123456789 --text 'Hola'\n"
            "  python bot/notify/telegram.py -u 111 -u 222 -t 'Mensaje <b>en negrita</b>'\n"
            "  TELEGRAM_BOT_TOKEN=xxxxx python -m bot.notify.telegram -u 111 --file ./mensaje.txt\n"
        ),
    )
    parser.add_argument("-k", "--token", help="Token del bot (por defecto usa TELEGRAM_BOT_TOKEN del entorno)")
    parser.add_argument(
        "-u", "--user", dest="users", action="append", type=int, default=[],
        help="ID de chat/usuario destino. Repetir opción para varios IDs (p.ej. -u 111 -u 222)",
    )
    parser.add_argument("-t", "--text", help="Texto del mensaje a enviar (HTML permitido por defecto)")
    parser.add_argument("-f", "--file", dest="file_path", help="Ruta a archivo cuyo contenido se enviará como mensaje")
    parser.add_argument("--no-html", action="store_true", help="No usar parse_mode=HTML al enviar")
    parser.add_argument("-q", "--quiet", action="store_true", help="Silenciar logs/errores por consola")

    args = parser.parse_args()

    token = args.token or os.environ.get("TELEGRAM_BOT_TOKEN", "")
    if not token:
        # Intentar obtener desde la Config del proyecto (opcional)
        try:
            from bot.config import Config  # type: ignore

            token = getattr(Config(), "telegram_token", "")
        except Exception:
            token = token

    if not token:
        raise SystemExit("Falta el token. Proporcione --token o defina TELEGRAM_BOT_TOKEN en el entorno o .env")

    chat_ids = [int(x) for x in (args.users or []) if str(x).strip()]
    if not chat_ids:
        raise SystemExit("Debe especificar al menos un --user con el ID de chat/usuario")

    text = args.text
    if not text and args.file_path:
        try:
            with open(args.file_path, "r", encoding="utf-8") as fh:
                text = fh.read()
        except Exception as e:
            raise SystemExit(f"No se pudo leer el archivo: {e}")

    if not text:
        raise SystemExit("Debe proporcionar --text o --file con el contenido del mensaje")


    async def _cli_send_message():
        bot = Bot(token, default=DefaultBotProperties(parse_mode=None if args.no_html else "HTML"))
        try:
            tasks = [bot.send_message(cid, text) for cid in chat_ids]
            results = await asyncio.gather(*tasks, return_exceptions=True)
            if not args.quiet:
                ok = sum(1 for r in results if not isinstance(r, Exception))
                errs = [r for r in results if isinstance(r, Exception)]
                print(f"Envíos OK: {ok} / {len(results)}")
                if errs:
                    print("Errores:")
                    for i, e in enumerate(errs, 1):
                        try:
                            print(f"  {i}. {type(e).__name__}: {e}")
                        except Exception:
                            pass
        finally:
            # Cerrar la sesión HTTP del bot
            session = getattr(bot, 'session', None)
            if session and hasattr(session, 'close'):
                try:
                    await session.close()
                except Exception:
                    pass


    try:
        asyncio.run(_cli_send_message())
    except KeyboardInterrupt:
        if not args.quiet:
            print("Cancelado por el usuario.")
