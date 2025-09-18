import asyncio
from typing import Dict, Set, Callable, Awaitable, Optional, List, Any

from bot.utils.helpers import _fmt_num
from bot.ws.pybit_mux import get_mux

SendToChat = Callable[[int, str], Awaitable[None]]
FmtLiquidation = Callable[[Dict[str, Any]], str]


class LiquidationManager:
    """Gestiona suscripciones por símbolo a liquidaciones (Bybit v5 allLiquidation.{symbol}).

    - Mantiene suscriptores por chat_id para cada símbolo.
    - Suscribe al tópico WS cuando llega el primer suscriptor de un símbolo y se da de baja al salir el último.
    - Despacha cada evento a los chats suscritos con un formato bonito (mediante callback de formateo).
    """

    def __init__(self, allowed_symbols: List[str], send_to_chat: SendToChat, fmt_liq: Optional[FmtLiquidation] = None):
        """Inicializa el manejador definiendo símbolos admitidos y callbacks.

        Args:
            allowed_symbols: Lista blanca de símbolos que se pueden suscribir.
            send_to_chat: Coroutine que envía mensajes al chat correspondiente.
            fmt_liq: Callback opcional para formatear eventos de liquidación.
        """
        self.allowed: Set[str] = set([str(s).upper() for s in (allowed_symbols or [])])
        self._send_to_chat = send_to_chat
        self._fmt = fmt_liq
        # subscripciones por símbolo
        self._subs: Dict[str, Set[int]] = {}
        # callbacks por topic para desuscripción
        self._callbacks: Dict[str, Callable] = {}
        self._lock = asyncio.Lock()
        # mux de pybit (se asigna al crear la primera suscripción)
        self._mux = None

    def list_for_chat(self, chat_id: int) -> List[str]:
        """Enumerar los símbolos a los que un chat está actualmente suscrito."""
        out = []
        for sym, subs in self._subs.items():
            if chat_id in subs:
                out.append(sym)
        return sorted(out)

    async def subscribe(self, chat_id: int, symbol: str) -> bool:
        """Suscribe un chat a un símbolo. Devuelve True si quedó suscrito (idempotente)."""
        sym = (symbol or '').upper()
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
        sym = (symbol or '').upper()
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
        mux = await get_mux("linear")
        # guardar referencia para consultar estado
        self._mux = mux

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

        await mux.subscribe(topic, _cb)
        self._callbacks[topic] = _cb

    async def _stop_ws(self, sym: str):
        """Detiene la escucha del tópico WS asociado al símbolo proporcionado."""
        topic = f"allLiquidation.{sym}"
        cb = self._callbacks.pop(topic, None)
        mux = await get_mux("linear")
        try:
            await mux.unsubscribe(topic, cb)
        except Exception:
            pass

    def _format_event(self, ev: Dict[str, Any]) -> str:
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
            lines.append(f"• Valor: <b>{_fmt_num(value)} USDT</b>")
        return "\n".join(lines)

    def get_statuses(self) -> Dict[str, Any]:
        """Devuelve estado por símbolo suscrito.

        Estructura: {SYM: status_dict}
        - status_dict proviene de PybitWSMux.get_topic_status("allLiquidation.SYM") cuando es posible.
        - Si aún no hay mux o no hay métricas, se indica al menos connected=True si hay suscriptores.
        """
        out: Dict[str, Any] = {}
        try:
            mux = getattr(self, "_mux", None)
        except Exception:
            mux = None
        for sym, subs in list(self._subs.items()):
            if not subs:
                continue
            topic = f"allLiquidation.{sym}"
            status: Dict[str, Any]
            if mux and hasattr(mux, "get_topic_status"):
                try:
                    status = mux.get_topic_status(topic)
                except Exception:
                    status = {"connected": True, "topic": topic}
            else:
                status = {"connected": True, "topic": topic}
            out[sym] = status
        return out
