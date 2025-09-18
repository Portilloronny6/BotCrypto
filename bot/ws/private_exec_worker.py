import asyncio
import logging
from typing import Any, Callable, Dict, Optional
from pybit.unified_trading import WebSocket

log = logging.getLogger("ws.private_exec")


class PrivateExecWorker:
    """Bybit v5 private WebSocket worker for execution (fills) events.

    Subscribes to topic 'execution' or category-specific 'execution.{category}' and
    dispatches raw messages to an async callback. Requires API key and secret.
    """

    def __init__(self, api_key: str, api_secret: str, *, testnet: bool = False,
                 on_message: Optional[Callable[[Dict[str, Any]], asyncio.Future]] = None,
                 category: Optional[str] = None):
        """Guarda credenciales y opciones necesarias para conectarse al WS privado."""
        self.api_key = str(api_key or "")
        self.api_secret = str(api_secret or "")
        self.testnet = bool(testnet)
        self.on_message = on_message
        self.category = (str(category).lower() if category else None)
        self._stop = asyncio.Event()
        self._ws = None
        self._connected = False
        self._last_msg_at: Optional[float] = None
        self._subscribed_topic: Optional[str] = None

    def _norm_category(self, cat: Optional[str]) -> Optional[str]:
        """Normaliza la categoría recibida a los valores aceptados por Bybit."""
        try:
            c = str(cat).lower().strip()
        except Exception:
            return None
        return c if c in {"spot", "linear", "inverse", "option"} else None

    def _topic_for_cat(self) -> str:
        """Compone el tópico de ejecución en función de la categoría vigente."""
        c = self._norm_category(self.category)
        return f"execution.{c}" if c else "execution"

    async def set_category(self, category: Optional[str]) -> str:
        """Change subscription topic according to category on-the-fly.
        Returns the topic currently subscribed to.
        """
        new_cat = self._norm_category(category)
        old_topic = self._subscribed_topic or self._topic_for_cat()
        new_topic = f"execution.{new_cat}" if new_cat else "execution"
        # If topic doesn't change, do nothing
        if old_topic == new_topic:
            self.category = new_cat
            return new_topic
        # Update stored category and resubscribe
        self.category = new_cat
        try:
            if self._ws is not None:
                self._unsubscribe(old_topic)
                self._subscribe(new_topic)
                self._subscribed_topic = new_topic
                log.info("[private] resubscribed: %s -> %s", old_topic, new_topic)
        except Exception:
            # keep running even if resubscribe fails
            pass
        return new_topic

    async def run(self):
        """Inicia el WebSocket privado y mantiene la suscripción hasta detener."""
        if WebSocket is None:
            log.warning("pybit not available; PrivateExecWorker disabled")
            return
        try:
            self._ws = WebSocket(
                channel_type="private",
                testnet=self.testnet,
                api_key=self.api_key,
                api_secret=self.api_secret,
            )
            # Subscribe to topic based on current category (fallback to All-In-One)
            topic = self._topic_for_cat()
            self._subscribe(topic)
            self._subscribed_topic = topic
            self._connected = True
            log.info("[private] subscribed: %s", topic)
        except Exception as e:
            log.warning("Failed to init private WebSocket: %s", e)
            return
        await self._stop.wait()
        # Best-effort: no explicit close API exposed

    async def stop(self):
        """Solicita el cierre del worker y da de baja la suscripción activa."""
        self._connected = False
        topic = self._subscribed_topic or self._topic_for_cat()
        self._unsubscribe(topic)
        self._stop.set()

    def _subscribe(self, topic: str):
        """Suscribe el tópico de ejecuciones usando la API disponible de pybit."""
        ws = self._ws
        if ws is None:
            return
        # Try dedicated method if pybit exposes one, else fall back to generic subscribe
        try:
            fn = getattr(ws, "execution_stream", None)
            if callable(fn):
                fn(callback=self._on_message)
                return
        except Exception:
            pass
        try:
            sub = getattr(ws, "subscribe", None)
            if callable(sub):
                sub(topic=topic, callback=self._on_message)
                return
        except Exception:
            pass
        try:
            # Alternate signature across pybit versions
            self._ws.subscribe(self._on_message, topic)
        except Exception:
            raise

    def _unsubscribe(self, topic: str):
        """Intenta desuscribir el tópico de ejecuciones de manera segura."""
        ws = self._ws
        if ws is None:
            return
        try:
            unsub = getattr(ws, "unsubscribe", None)
            if callable(unsub):
                unsub(topic=topic)
        except Exception:
            pass

    def _on_message(self, msg: Dict[str, Any]):
        """Recibe eventos de fills y los despacha al callback asíncrono."""
        # Called from pybit's internal thread
        try:
            if not isinstance(msg, dict):
                return
            topic = str(msg.get("topic") or "")
            if not topic.startswith("execution"):
                return
            self._last_msg_at = __import__("time").time()
            cb = self.on_message
            if cb is None:
                return
            loop = None
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                loop = None
            if loop and not loop.is_closed():
                loop.call_soon_threadsafe(asyncio.create_task, cb(msg))
        except Exception:
            # Never crash thread
            pass

    def get_status(self) -> Dict[str, Any]:
        """Devuelve métricas básicas de conexión y frescura de mensajes."""
        now = __import__("time").time()
        last = self._last_msg_at
        healthy = None if last is None else ((now - last) <= 40.0)
        topic = self._subscribed_topic or self._topic_for_cat()
        return {
            "connected": bool(self._connected),
            "healthy": healthy,
            "topic": topic,
            "last_message_ago": (round(now - last, 3) if last is not None else None),
        }
