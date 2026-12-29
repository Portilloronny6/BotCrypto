import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

from bot.utils.helpers import _fmt_num
from bot.ws.public import PublicMux

SendToChat = Callable[[int, str], Awaitable[None]]
FmtLiquidation = Callable[[dict[str, Any]], str]


class LiquidationManager:
    """Gestiona suscripciones por símbolo a liquidaciones (Bybit v5 allLiquidation.{symbol}).

    - Mantiene suscriptores por chat_id para cada símbolo.
    - Suscribe al tópico WS cuando llega el primer suscriptor de un símbolo y se da de baja al salir el último.
    - Despacha cada evento a los chats suscritos con un formato bonito (mediante callback de formateo).
    """

    def __init__(
        self,
        allowed_symbols: list[str],
        send_to_chat: SendToChat,
        fmt_liq: FmtLiquidation | None = None,
        *,
        mux: PublicMux | None = None,
    ):
        """Inicializa el manejador definiendo símbolos admitidos y callbacks.

        Args:
            allowed_symbols: Lista blanca de símbolos que se pueden suscribir.
            send_to_chat: Coroutine que envía mensajes al chat correspondiente.
            fmt_liq: Callback opcional para formatear eventos de liquidación.
        """
        self.allowed: set[str] = {str(s).upper() for s in allowed_symbols}
        self._send_to_chat = send_to_chat
        self._fmt = fmt_liq
        # subscripciones por símbolo
        self._subs: dict[str, set[int]] = {}
        # callbacks por topic para desuscripción
        self._callbacks: dict[str, Callable] = {}
        self._lock = asyncio.Lock()
        self._mux = mux or PublicMux("linear")

    def list_for_chat(self, chat_id: int) -> list[str]:
        """Enumerar los símbolos a los que un chat está actualmente suscrito."""
        out = []
        for sym, subs in self._subs.items():
            if chat_id in subs:
                out.append(sym)
        return sorted(out)

    async def subscribe(self, chat_id: int, symbol: str) -> bool:
        """Suscribe un chat a un símbolo. Devuelve True si quedó suscrito (idempotente)."""
        sym = (symbol or "").upper()
        if self.allowed and sym not in self.allowed:
            raise ValueError(f"Símbolo no permitido: {sym}")
        async with self._lock:
            subs = self._subs.setdefault(sym, set())
            before = len(subs)
            subs.add(int(chat_id))
            if before == 0:
                await self._ensure_ws(sym)
        return True

    async def unsubscribe(self, chat_id: int, symbol: str) -> bool:
        """Cancela la suscripción de un chat a un símbolo específico."""
        sym = (symbol or "").upper()
        async with self._lock:
            subs = self._subs.get(sym)
            if not subs or chat_id not in subs:
                return False
            subs.discard(int(chat_id))
            if not subs:
                # no quedan suscriptores -> desuscribir WS
                await self._stop_ws(sym)
                self._subs.pop(sym, None)
        return True

    async def shutdown(self):
        """Apaga todas las suscripciones activas y cierra los tópicos WS."""
        async with self._lock:
            syms = list(self._subs.keys())
            for sym in syms:
                try:
                    await self._stop_ws(sym)
                except Exception:
                    pass
            self._subs.clear()

    async def _ensure_ws(self, sym: str):
        """Garantiza que exista una conexión WebSocket para el símbolo dado."""
        topic = f"allLiquidation.{sym}"

        async def _cb(msg: dict):
            """Procesa mensajes WS y despacha liquidaciones formateadas a los chats."""
            try:
                # Bybit v5: msg = {"topic": topic, "type": "snapshot|delta", "ts":..., "data": [{..}, ...]}
                data = msg.get("data") if isinstance(msg, dict) else None
                if isinstance(data, dict):
                    # A veces es un dict individual
                    events = [data]
                elif isinstance(data, list):
                    events = data
                else:
                    events = []
                if not events:
                    return
                # snapshot puede contener múltiples; enviar uno por uno
                subs = set(self._subs.get(sym, set()))
                if not subs:
                    return
                for ev in events:
                    try:
                        text = self._format_event(ev)
                    except Exception:
                        continue
                    if not text:
                        continue
                    await asyncio.gather(*(self._send_to_chat(cid, text) for cid in subs))
            except Exception:
                # swallow exceptions to keep WS callback robust
                pass

        await self._mux.subscribe(topic, _cb)
        self._callbacks[topic] = _cb

    async def _stop_ws(self, sym: str):
        """Detiene la escucha del tópico WS asociado al símbolo proporcionado."""
        topic = f"allLiquidation.{sym}"
        cb = self._callbacks.pop(topic, None)
        if cb:
            await self._mux.unsubscribe(topic, cb)

    def _format_event(self, ev: dict[str, Any]) -> str:
        """Convierte un payload de liquidación de Bybit en texto legible."""
        if callable(self._fmt):
            try:
                txt = self._fmt(ev)
                # Respetar salida vacía para suprimir (no hacer fallback)
                return txt if txt is not None else ""
            except Exception:
                pass
        # Fallback: formato básico si no hay callback
        side = str(ev.get("S")).upper()
        price = ev.get("p")
        value = ev.get("v")
        sym = ev.get("s")

        side_h = "LONG" if side == "BUY" else ("SHORT" if side == "SELL" else side)

        lines = [
            f"💥 <b>Liquidación</b> — <b>{sym}</b>",
            f"• Lado: <b>{side_h}</b>",
        ]
        if price is not None:
            lines.append(f"• Precio: <b>{_fmt_num(price)}</b>")
        if value is not None:
            lines.append(f"• Cantidad: <b>{_fmt_num(value)}</b>")
        return "\n".join(lines)

    def get_statuses(self) -> dict[str, Any]:
        """Devuelve el estado de cada símbolo suscrito."""
        return {sym: self._mux.get_topic_status(f"allLiquidation.{sym}") for sym, chats in self._subs.items() if chats}
