import asyncio
import logging
import time
from typing import Callable, Dict, List, Optional

from pybit.unified_trading import WebSocket

log = logging.getLogger("ws.pybit_mux")


class PybitWSMux:
    """Multiplexor de suscripciones WS de Bybit v5 por categoría.

    - Mantiene una única conexión pybit por categoría (spot/linear/inverse/option).
    - Gestiona refcounts por tópico (subscribe/unsubscribe bajo demanda).
    - Despacha mensajes a callbacks asíncronos registrados por tópico.
    - Lleva métricas básicas por tópico para salud/estado.
    """

    def __init__(self, category: str):
        """Inicializa la conexión compartida y estructuras de referencia."""
        self.category = str(category)
        if WebSocket is None:
            self._ws = None
        else:
            try:
                # pybit crea y mantiene la conexión internamente
                self._ws = WebSocket(channel_type=self.category, testnet=False)
            except Exception as e:  # en entorno sin red o sin pybit
                log.warning("No se pudo inicializar pybit.WebSocket(%s): %s", self.category, e)
                self._ws = None
        self._lock = asyncio.Lock()
        self._refcount: Dict[str, int] = {}
        self._callbacks: Dict[str, List[Callable]] = {}
        # Loop principal de asyncio donde se registran las suscripciones
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        # métricas por topic
        self._last_message_at: Dict[str, float] = {}
        self._message_count: Dict[str, int] = {}

    async def subscribe(self, topic: str, callback: Callable[[dict], asyncio.Future]):
        """Suscribe un tópico y registra el callback asíncrono provisto."""
        async with self._lock:
            # Guardar el loop asociado a las suscripciones para despachar desde el hilo de pybit
            try:
                if self._loop is None:
                    self._loop = asyncio.get_running_loop()
            except RuntimeError:
                # Si no hay loop activo (tests), dejar _loop como está
                pass
            cbs = self._callbacks.setdefault(topic, [])
            cbs.append(callback)
            n = self._refcount.get(topic, 0)
            self._refcount[topic] = n + 1
            if n == 0 and self._ws is not None:
                try:
                    self._subscribe_topic(topic)
                    log.info("[pybit] subscribed: %s/%s", self.category, topic)
                except Exception as e:
                    log.warning("Fallo al suscribir %s/%s: %s", self.category, topic, e)

    async def unsubscribe(self, topic: str, callback: Optional[Callable] = None):
        """Reduce la referencia sobre el tópico y se desuscribe cuando no quedan callbacks."""
        async with self._lock:
            if callback is not None and topic in self._callbacks:
                try:
                    self._callbacks[topic].remove(callback)
                except ValueError:
                    pass
            n = self._refcount.get(topic, 0)
            if n <= 0:
                self._refcount.pop(topic, None)
                if topic in self._callbacks and not self._callbacks[topic]:
                    self._callbacks.pop(topic, None)
                return
            n -= 1
            if n == 0:
                self._refcount.pop(topic, None)
                self._callbacks.pop(topic, None)
                if self._ws is not None:
                    try:
                        self._unsubscribe_topic(topic)
                        log.info("[pybit] unsubscribed: %s/%s", self.category, topic)
                    except Exception as e:
                        log.warning("Fallo al desuscribir %s/%s: %s", self.category, topic, e)
            else:
                self._refcount[topic] = n

    def _subscribe_topic(self, topic: str) -> None:
        """Intenta suscribirse usando los métodos específicos o genéricos de pybit."""
        ws = self._ws
        if ws is None:
            return
        # Dedicated stream methods when available
        try:
            if topic.startswith("tickers."):
                sym = topic.split(".", 1)[1]
                fn = getattr(ws, "ticker_stream", None)
                if callable(fn):
                    fn(symbol=sym, callback=self._on_message)
                    return
            if topic.startswith("publicTrade."):
                sym = topic.split(".", 1)[1]
                fn = getattr(ws, "trade_stream", None)
                if callable(fn):
                    fn(symbol=sym, callback=self._on_message)
                    return
            if topic.startswith("kline."):
                parts = topic.split(".")
                if len(parts) >= 3:
                    interval = parts[1]
                    sym = "".join(parts[2:]) if len(parts) > 3 else parts[2]
                    fn = getattr(ws, "kline_stream", None)
                    if callable(fn):
                        fn(symbol=sym, interval=interval, callback=self._on_message)
                        return
            # Attempt known liquidation stream method names for Bybit v5
            if topic.startswith("allLiquidation."):
                sym = topic.split(".", 1)[1]
                # Use only the valid Bybit v5 method: all_liquidation_stream (camelCase variant does not exist)
                fn = getattr(ws, "all_liquidation_stream", None)
                if callable(fn):
                    fn(symbol=sym, callback=self._on_message)
                    return
        except Exception:
            # fall through to generic subscribe attempts
            pass
        # Generic subscribe fallbacks: try multiple signatures across pybit versions
        tried_err: Optional[Exception] = None
        sub = getattr(ws, "subscribe", None)
        if not callable(sub):
            return
        calls = [
            lambda: sub(topic=topic, callback=self._on_message),
            lambda: sub(topic=[topic], callback=self._on_message),
            lambda: sub(self._on_message, topic),
            lambda: sub(self._on_message, [topic]),
        ]
        for call in calls:
            try:
                call()
                return
            except Exception as e:
                tried_err = e
                continue
        if tried_err:
            raise tried_err

    def _unsubscribe_topic(self, topic: str) -> None:
        """Desuscribe el tópico aplicando las variantes soportadas por pybit."""
        ws = self._ws
        if ws is None:
            return
        # Generic unsubscribe fallbacks across pybit versions
        unsub = getattr(ws, "unsubscribe", None)
        if not callable(unsub):
            return
        calls = [
            lambda: unsub(topic=topic),
            lambda: unsub(topic=[topic]),
            lambda: unsub(topic),
            lambda: unsub([topic]),
        ]
        for call in calls:
            try:
                call()
                return
            except Exception:
                continue

    def _on_message(self, msg: dict):
        """Actualiza métricas del tópico y delega el mensaje a los callbacks registrados.

        También normaliza topics conocidos cuando pybit entrega el topic sin símbolo,
        por ejemplo: tickers -> tickers.SYMBOL
        """
        # Este callback se ejecuta en hilo interno de pybit. Bridging a asyncio loop.
        try:
            topic = None
            if isinstance(msg, dict):
                topic = msg.get("topic")
            if not topic:
                return

            # Normalización de topic para streams que omiten el símbolo
            norm_topic = topic
            if topic == "tickers":
                try:
                    data = msg.get("data") or []
                    items = data if isinstance(data, list) else [data]
                    if items and isinstance(items[0], dict):
                        sym = items[0].get("symbol") or items[0].get("s")
                        if sym:
                            norm_topic = f"tickers.{sym}"
                except Exception:
                    # Si no podemos normalizar, seguimos con el topic original
                    pass

            # métricas por tópico normalizado
            now = time.monotonic()
            self._last_message_at[norm_topic] = now
            self._message_count[norm_topic] = self._message_count.get(norm_topic, 0) + 1
            callbacks = list(self._callbacks.get(norm_topic, []))
            if not callbacks:
                return

            # Usar el loop guardado durante subscribe() para despachar callbacks asíncronos
            loop = self._loop
            if loop and not loop.is_closed():
                # Asegurar que el mensaje refleje el topic normalizado para consumidores aguas arriba
                try:
                    if isinstance(msg, dict) and norm_topic != topic:
                        msg = dict(msg)
                        msg["topic"] = norm_topic
                except Exception:
                    pass
                for cb in callbacks:
                    try:
                        loop.call_soon_threadsafe(asyncio.create_task, cb(msg))
                    except Exception:
                        continue
            else:
                # Sin loop conocido, no ejecutar callbacks para evitar coroutines no esperadas
                try:
                    log.debug("No event loop available to dispatch WS message for topic %s", norm_topic)
                except Exception:
                    pass
        except Exception:
            # Evitar que una excepción en el despacho derribe el hilo de pybit
            pass

    def get_topic_status(self, topic: str, stale_limit: float = 40.0) -> Dict[str, object]:
        """Devuelve indicadores de conexión/latencia para un tópico concreto."""
        now = time.monotonic()
        last = self._last_message_at.get(topic)
        msg_ago = round(now - last, 3) if last is not None else None
        connected = topic in self._refcount and self._refcount.get(topic, 0) > 0
        healthy = connected and (msg_ago is None or msg_ago <= stale_limit)
        return {
            "connected": connected,
            "healthy": healthy,
            "reconnects": None,  # pybit no expone reconexiones fácilmente aquí
            "last_message_ago": msg_ago,
            "messages": self._message_count.get(topic, 0),
            "category": self.category,
            "topic": topic,
        }


# Registro de muxes por categoría para reuso global
_muxes: Dict[str, PybitWSMux] = {}
_mux_lock = asyncio.Lock()


async def get_mux(category: str) -> PybitWSMux:
    """Obtiene (o crea) un multiplexor singleton para la categoría indicada."""
    cat = str(category)
    # Acceso rápido sin lock si ya existe
    mux = _muxes.get(cat)
    if mux is not None:
        return mux
    async with _mux_lock:
        mux2 = _muxes.get(cat)
        if mux2 is not None:
            return mux2
        mux2 = PybitWSMux(cat)
        _muxes[cat] = mux2
        return mux2
