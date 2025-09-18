import asyncio
import time
import uuid
from dataclasses import dataclass, field
from typing import Awaitable, Callable, Dict, List, Optional

from bot.constants import DEFAULT_SYMBOLS_SET

OnRetain = Callable[[str], Awaitable[None]]  # pedir WS ticker para símbolo
OnRelease = Callable[[str], Awaitable[None]]  # liberar WS ticker para símbolo
SendToChat = Callable[[int, str], Awaitable[None]]
SendToChatThread = Callable[[int, str, str], Awaitable[None]]


@dataclass
class AlertRule:
    """Describe una regla de alerta configurable por chat y símbolo."""

    id: str
    chat_id: int
    symbol: str
    kind: str  # 'percent' | 'absolute'
    value: float
    direction: str = 'both'  # 'both' | 'up' | 'down'
    repeat: bool = True
    cool_down_s: int = 45
    created_at: float = field(default_factory=lambda: time.time())
    last_triggered_at: Optional[float] = None
    # percent
    anchor_price: Optional[float] = None
    steps_hit: int = 0
    # absolute
    one_shot_done: bool = False


class AlertManager:
    """Gestiona altas, bajas y ejecución de alertas de precio por chat."""

    def __init__(
            self,
            allowed_symbols: List[str],
            send_to_chat: SendToChat,
            retain_symbol: OnRetain,
            release_symbol: OnRelease,
            send_to_chat_thread: Optional[SendToChatThread] = None,
    ):
        """Prepara la instancia validando símbolos y callbacks de envío.

        Args:
            allowed_symbols: Lista blanca de símbolos disponibles para alertas.
            send_to_chat: Coroutine que envía mensajes al chat del usuario.
            retain_symbol: Callback que activa el stream requerido por símbolo.
            release_symbol: Callback que libera el stream cuando ya no se usa.
            send_to_chat_thread: Callback opcional para enviar usando hilos por chat.
        """
        # Limitar a los símbolos soportados explícitamente
        base_allowed = set(s.upper() for s in (allowed_symbols or []))
        supported = DEFAULT_SYMBOLS_SET
        self.allowed = frozenset(sym for sym in base_allowed if sym in supported) if base_allowed else supported

        self._send_to_chat = send_to_chat
        self._send_to_chat_thread = send_to_chat_thread
        self._retain_symbol = retain_symbol
        self._release_symbol = release_symbol

        self.rules_by_chat: Dict[int, Dict[str, List[AlertRule]]] = {}
        self._last_price: Dict[str, float] = {}
        self._lock = asyncio.Lock()
        # refcount solo para alertas (independiente del resto de consumidores)
        self._symbol_refs: Dict[str, int] = {}

    def list_rules(self, chat_id: int) -> List[AlertRule]:
        """Recupera todas las reglas registradas para un chat concreto."""
        out: List[AlertRule] = []
        for sym, lst in self.rules_by_chat.get(chat_id, {}).items():
            out.extend(lst)
        return out

    async def _retain(self, sym: str):
        """Incrementa el uso del símbolo y solicita su stream si es necesario."""
        sym = sym.upper()
        if self._symbol_refs.get(sym, 0) == 0:
            await self._retain_symbol(sym)
        self._symbol_refs[sym] = self._symbol_refs.get(sym, 0) + 1

    async def _release(self, sym: str):
        """Reduce el contador de referencias y libera el stream cuando llega a cero."""
        sym = sym.upper()
        if self._symbol_refs.get(sym, 0) <= 0:
            return
        self._symbol_refs[sym] -= 1
        if self._symbol_refs[sym] <= 0:
            self._symbol_refs.pop(sym, None)
            await self._release_symbol(sym)

    async def add_percent(self, chat_id: int, symbol: str, pct: float, direction: str = 'both',
                          repeat: bool = True) -> AlertRule:
        """Crea una alerta por porcentaje de variación de precio.

        Args:
            chat_id: Identificador del chat propietario de la alerta.
            symbol: Símbolo sobre el que se monitorea el precio.
            pct: Porcentaje de cambio que dispara la alerta.
            direction: Orientación del movimiento válido ('both', 'up', 'down').
            repeat: Indica si la alerta se reancla tras dispararse.

        Returns:
            La regla de alerta creada listo para guardar o mostrar.
        """
        sym = symbol.upper()
        if sym not in self.allowed:
            raise ValueError(f"Símbolo no permitido para alertas: {sym}")
        val = float(pct)
        if val <= 0 or val > 100:
            raise ValueError("El porcentaje debe estar entre 0 y 100")
        # Evitar duplicados por chat y símbolo (mismo %)
        existing = (self.rules_by_chat.get(chat_id) or {}).get(sym) or []
        for r in existing:
            if r.kind == 'percent' and abs(float(r.value) - val) <= 1e-9:
                raise ValueError(f"Ya tienes una alerta por % de {val} en {sym}")
        rule = AlertRule(id=uuid.uuid4().hex[:8], chat_id=chat_id, symbol=sym,
                         kind='percent', value=val, direction=direction, repeat=repeat)
        self.rules_by_chat.setdefault(chat_id, {}).setdefault(sym, []).append(rule)
        await self._retain(sym)
        return rule

    async def add_absolute(self, chat_id: int, symbol: str, price: float, direction: str = 'both',
                           repeat: bool = True) -> AlertRule:
        """Registra una alerta por cruce de precio absoluto.

        Args:
            chat_id: Identificador del chat dueño de la alerta.
            symbol: Mercado monitoreado.
            price: Precio objetivo a vigilar.
            direction: Dirección del cruce admitido.
            repeat: Si se vuelve a utilizar tras activarse.

        Returns:
            La regla creada, con bandera one-shot ajustada según `repeat`.
        """
        sym = symbol.upper()
        if sym not in self.allowed:
            raise ValueError(f"Símbolo no permitido para alertas: {sym}")
        val = float(price)
        if val <= 0:
            raise ValueError("El precio debe ser mayor que 0")
        # Evitar duplicados por chat y símbolo (mismo precio)
        existing = (self.rules_by_chat.get(chat_id) or {}).get(sym) or []
        for r in existing:
            if r.kind == 'absolute' and abs(float(r.value) - val) <= 1e-9:
                raise ValueError(f"Ya tienes una alerta por precio en {sym} a {val}")
        rule = AlertRule(id=uuid.uuid4().hex[:8], chat_id=chat_id, symbol=sym,
                         kind='absolute', value=val, direction=direction, repeat=repeat, cool_down_s=300)
        self.rules_by_chat.setdefault(chat_id, {}).setdefault(sym, []).append(rule)
        await self._retain(sym)
        return rule

    async def remove(self, chat_id: int, rule_id: str) -> bool:
        """Elimina una alerta específica y gestiona los streams asociados.

        Returns:
            True si la regla existía y se eliminó.
        """
        m = self.rules_by_chat.get(chat_id) or {}
        removed = False
        for sym, lst in list(m.items()):
            kept = []
            for r in lst:
                if r.id == rule_id:
                    removed = True
                else:
                    kept.append(r)
            if kept:
                m[sym] = kept
            else:
                m.pop(sym, None)
                # si no queda ninguna alerta global para ese símbolo, liberar WS
                if not any(sym in (by_sym or {}) for by_sym in self.rules_by_chat.values()):
                    await self._release(sym)
        if chat_id in self.rules_by_chat and not self.rules_by_chat[chat_id]:
            self.rules_by_chat.pop(chat_id, None)
        return removed

    async def remove_all_for_chat(self, chat_id: int):
        """Borra todas las alertas del chat y libera los símbolos sin uso."""
        by_sym = self.rules_by_chat.pop(chat_id, {})
        for sym in list(by_sym.keys()):
            if not any(sym in (v or {}) for v in self.rules_by_chat.values()):
                await self._release(sym)

    async def on_price(self, symbol: str, price: float):
        """Evalúa reglas activas cuando llega un nuevo precio para un símbolo."""
        sym = symbol.upper()
        now = time.time()
        prev = self._last_price.get(sym)
        self._last_price[sym] = price
        async with self._lock:
            for chat_id, by_sym in list(self.rules_by_chat.items()):
                rules = by_sym.get(sym) or []
                for r in list(rules):
                    try:
                        if r.kind == 'percent':
                            await self._check_percent(r, price, now)
                        else:
                            await self._check_absolute(r, prev, price, now)
                    except Exception:
                        # evitar que una regla rompa el resto
                        continue

    async def _check_percent(self, r: AlertRule, price: float, now: float):
        """Valida y dispara alertas porcentuales en función del precio actual."""
        if r.anchor_price is None:
            r.anchor_price = price
            r.steps_hit = 0
            return
        if r.last_triggered_at and (now - r.last_triggered_at) < r.cool_down_s:
            return
        if r.anchor_price <= 0:
            return
        delta = (price - r.anchor_price) / r.anchor_price
        dir_ok = (r.direction == 'both') or (r.direction == 'up' and delta > 0) or (r.direction == 'down' and delta < 0)
        if not dir_ok:
            return
        step = r.value / 100.0
        if step <= 0:
            return
        k = int(abs(delta) // step)
        if k <= r.steps_hit:
            return
        new_level = (r.steps_hit + 1) * step
        pct_txt = round(new_level * 100, 3)
        direction = 'alza 🟢' if delta > 0 else 'baja 🔴'

        # Formateo amigable para precios
        def _fmt(v):
            """Formatea valores numéricos evitando ceros sobrantes."""
            try:
                fv = float(v)
                if fv >= 1:
                    return f"{fv:.2f}"
                s = f"{fv:.6f}".rstrip("0").rstrip(".")
                return s if s else "0"
            except Exception:
                return str(v)

        # Determinar ancla efectiva post-aviso y próximos niveles
        new_anchor = price if r.repeat else r.anchor_price
        next_k = 1 if r.repeat else (k + 1)
        ups = downs = ""
        if r.direction in ('both', 'up') and new_anchor:
            up_level = float(new_anchor) * (1 + step * next_k)
            ups = f"↑{_fmt(up_level)}"
        if r.direction in ('both', 'down') and new_anchor:
            down_level = float(new_anchor) * (1 - step * next_k)
            downs = f"↓{_fmt(down_level)}"
        targets = ""
        if ups and downs:
            targets = f"{ups}, {downs}"
        elif ups:
            targets = ups
        elif downs:
            targets = downs
        text = (
            f"🔔 <b>{r.symbol}</b>, {pct_txt}% a la {direction}\n\n"
            f"Precio: <b>{_fmt(price)} USDT</b>\n"
        )
        if targets:
            text += f"\nPróximos avisos: {targets}"
        await self._send(r.chat_id, r.symbol, text, rule_id=r.id)
        r.last_triggered_at = now
        if r.repeat:
            # Reanclar para 'cada X% desde el último aviso'
            r.anchor_price = price
            r.steps_hit = 0
        else:
            r.steps_hit = k

    async def _check_absolute(self, r: AlertRule, prev: Optional[float], price: float, now: float):
        """Gestiona alertas por cruce de precio absoluto."""
        if r.one_shot_done and not r.repeat:
            return
        if prev is None:
            return
        if r.last_triggered_at and (now - r.last_triggered_at) < r.cool_down_s:
            return
        crossed_up = prev < r.value <= price
        crossed_down = prev > r.value >= price
        if r.direction == 'up' and not crossed_up:
            return
        if r.direction == 'down' and not crossed_down:
            return
        if r.direction == 'both' and not (crossed_up or crossed_down):
            return
        arrow = '⬆️' if crossed_up else '⬇️'
        text = f"🔔 Alerta {r.symbol} — Cruce {arrow} nivel {r.value}\nPrecio: <b>{price}</b>"
        await self._send(r.chat_id, r.symbol, text, rule_id=r.id)
        r.last_triggered_at = now
        if not r.repeat:
            r.one_shot_done = True

    async def _send(self, chat_id: int, symbol: str, text: str, rule_id: Optional[str] = None):
        """Envía la notificación al chat usando hilo dedicado si está disponible."""
        sym = (symbol or "").upper()
        sender_thread = getattr(self, "_send_to_chat_thread", None)
        if callable(sender_thread):
            # Usar hilo por alerta específica si hay ID, si no, por símbolo
            try:
                if rule_id:
                    thread_key = f"ALERT:{sym}:{str(rule_id)}"
                else:
                    thread_key = f"ALERT:{sym}"
                await sender_thread(chat_id, thread_key, text)
                return
            except Exception:
                # Fallback al envío simple
                pass
        await self._send_to_chat(chat_id, text)
