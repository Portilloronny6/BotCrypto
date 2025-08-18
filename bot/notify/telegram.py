import asyncio
import logging

from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.filters import CommandStart
from aiogram.types import Message, ReplyKeyboardMarkup, KeyboardButton, InlineKeyboardMarkup, InlineKeyboardButton, CallbackQuery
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
    get_stats: Optional[Callable[[], Dict[str, Dict[str, int]]]] = None
    chat_ids: Set[int] = field(default_factory=set)
    bot: Optional[Bot] = None
    dp: Optional[Dispatcher] = None
    # Suscripciones por usuario: (symbol, tf)
    subscriptions: Dict[int, Set[Tuple[str, str]]] = field(default_factory=dict)
    # Callbacks para activar/desactivar streams bajo demanda
    on_subscribe: Optional[Callable[[str, str], Awaitable[None]]] = None
    on_unsubscribe: Optional[Callable[[str, str], Awaitable[None]]] = None
    # Símbolos y TF disponibles en el flujo de configuración (se sobreescriben desde App)
    allowed_symbols: List[str] = field(default_factory=lambda: ["BTCUSDT", "ETHUSDT", "BNBUSDT", "THETAUSDT"])
    tf_choices: List[Tuple[str, str]] = field(default_factory=lambda: [("15m", "15m"), ("1h", "1h"), ("4h", "4h"), ("1d", "1d"), ("1w", "1w"), ("1M", "1M")])
    # Selección temporal (por chat) durante el flujo de inline buttons
    _pending_symbol: Dict[int, str] = field(default_factory=dict)
    # Registro periódico de altas/bajas del bot
    log_interval_seconds: int = 600
    _recent_subscribed: List[Tuple[int, str]] = field(default_factory=list)
    _recent_unsubscribed: List[Tuple[int, str]] = field(default_factory=list)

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
                    mins = int(self.log_interval_seconds // 60) if self.log_interval_seconds >= 60 else self.log_interval_seconds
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

        keyboard = ReplyKeyboardMarkup(
            keyboard=[
                [KeyboardButton(text="⚙️ Configurar"), KeyboardButton(text="📂 Posiciones abiertas")],
                [KeyboardButton(text="📊 Estadísticas"), KeyboardButton(text="🧾 Suscripciones activas")],
            ],
            resize_keyboard=True,
        )

        @self.dp.message(CommandStart())
        async def handle_start(msg: Message):
            """Suscribe el chat que envía /start y confirma por mensaje."""
            prev = msg.chat.id in self.chat_ids
            self.chat_ids.add(msg.chat.id)
            if not prev:
                self._recent_subscribed.append((msg.chat.id, _label_from_message(msg)))
            await msg.answer("✅ Suscrito. Usa ⚙️ Configurar para elegir símbolo y temporalidad. /stop para salir.", reply_markup=keyboard)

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
            # Teclado inline con símbolos
            rows = []
            row = []
            for i, sym in enumerate(self.allowed_symbols, start=1):
                row.append(InlineKeyboardButton(text=sym, callback_data=f"sym:{sym}"))
                if i % 2 == 0:
                    rows.append(row)
                    row = []
            if row:
                rows.append(row)
            await msg.answer("Elige el símbolo:", reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))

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
            # Mostrar siguientes opciones de TF
            rows = []
            row = []
            for i, (label, tf_internal) in enumerate(self.tf_choices, start=1):
                row.append(InlineKeyboardButton(text=label, callback_data=f"tf:{tf_internal}"))
                if i % 3 == 0:
                    rows.append(row)
                    row = []
            if row:
                rows.append(row)
            await call.message.edit_text(f"Símbolo: <b>{sym}</b>\nAhora elige la temporalidad:", reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))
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
                await call.message.edit_text(f"⚠️ Ya estás suscrito a <b>{sym}</b> — TF=<b>{tf_internal}</b>.\nUsa ⚙️ Configurar para agregar otras combinaciones.")
                return
            subs.add((sym, tf_internal))
            # Notificar al orquestador para activar stream bajo demanda
            if self.on_subscribe:
                try:
                    await self.on_subscribe(sym, tf_internal)
                except Exception:
                    pass
            # Confirmar al usuario
            await call.message.edit_text(f"✅ Suscripción guardada: <b>{sym}</b> — TF=<b>{tf_internal}</b>\nPuedes agregar más pares/TF desde ⚙️ Configurar.")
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
            text = self.fmt_positions(positions)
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
            subs = self.subscriptions.get(chat_id, set())
            if not subs:
                await msg.answer("No tienes suscripciones activas. Usa ⚙️ Configurar para agregarlas.")
                return
            # Ordenar por símbolo y TF para consistencia
            items = sorted(list(subs), key=lambda x: (x[0], x[1]))
            lines = ["🧾 <b>Suscripciones activas</b>:"]
            for sym, tf in items:
                lines.append(f"• <b>{sym}</b> — TF=<b>{tf}</b>")
            await msg.answer("\n".join(lines))

        # tareas en segundo plano: logger y polling
        asyncio.create_task(_subscriptions_logger_loop())
        asyncio.create_task(self.dp.start_polling(self.bot))

    async def send_text(self, text: str):
        """Envía un texto a todos los chats suscritos.

        Args:
            text: Contenido a enviar (puede incluir HTML si el bot lo permite).
        """
        if not self.bot or not self.chat_ids:
            return
        await asyncio.gather(*(self.bot.send_message(cid, text) for cid in list(self.chat_ids)), return_exceptions=True)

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
        await asyncio.gather(*(self.bot.send_message(cid, text) for cid in target_ids), return_exceptions=True)

    @staticmethod
    def fmt_signal(sig: dict) -> str:
        """Formatea una señal de trading para Telegram (HTML)."""
        return (
            f"📣 <b>{sig.get('type', 'SIGNAL')}</b>\n"
            f"• {sig.get('symbol')}  TF={sig.get('interval')}\n"
            f"• Precio: <b>{sig.get('price')}</b>\nADX={sig.get('adx')}\n"
            f"• EMAf/EMAs: {sig.get('ema_fast')}/{sig.get('ema_slow')}\nATR={sig.get('atr')}\n"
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
    def fmt_positions(positions: List[Any]) -> str:
        """Formatea una lista de posiciones abiertas para su envío por Telegram.

        Acepta objetos con atributos (dataclasses) o diccionarios con claves:
        symbol, side, meta, open.
        """
        if not positions:
            return "📂 No hay posiciones abiertas."

        def _get(obj, name, default=None):
            if hasattr(obj, name):
                return getattr(obj, name)
            if isinstance(obj, dict):
                return obj.get(name, default)
            return default

        lines = ["📂 <b>Posiciones abiertas</b>:"]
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
            lines.append(f"• <b>{sym}</b> ({side}){iv_s}{en_s}")
        return "\n".join(lines)

    @staticmethod
    def fmt_stats(stats: Dict[str, Dict[str, int]]) -> str:
        """Formatea estadísticas de operaciones (Pos/Neg/Even) por símbolo para Telegram (HTML)."""
        if not stats:
            return "📊 No hay estadísticas aún."
        lines = ["📊 <b>Estadísticas</b> (Pos/Neg/Even):"]
        total_pos = 0
        total_neg = 0
        total_even = 0
        # Ordenar símbolos alfabéticamente para consistencia
        for sym in sorted(stats.keys()):
            pos = int((stats.get(sym) or {}).get("pos", 0))
            neg = int((stats.get(sym) or {}).get("neg", 0))
            even = int((stats.get(sym) or {}).get("even", 0))
            total_pos += pos
            total_neg += neg
            total_even += even
            lines.append(f"• <b>{sym}</b> — Pos: {pos}  Neg: {neg}  Even: {even}")
        lines.append(f"— Totales: Pos={total_pos}  Neg={total_neg}  Even={total_even}")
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
