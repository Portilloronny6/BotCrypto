import asyncio
import contextlib
import json
import logging
import time
from typing import Any, Dict, Optional

import websockets

log = logging.getLogger("ws.base")


class WSWorker:
    """Base WebSocket worker con métricas de conexión y utilidades de estado.

    Atributos de estado públicos (solo lectura):
      - reconnects: int — número de reconexiones intentadas en esta sesión.
      - last_connect_at: float | None — monotonic (segundos) del último "connect" exitoso.
      - last_message_at: float | None — monotonic del último mensaje recibido (incluye pongs).
      - last_ping_sent_at: float | None — monotonic del último ping (op: "ping") enviado.
      - last_pong_at: float | None — monotonic del último pong (op: "pong") recibido.

    Métodos clave:
      - is_connected() -> bool — true si el socket está actualmente conectado.
      - get_status() -> dict — resumen de salud y tiempos relativos.
      - wait_connected(timeout: float | None) — espera a que se conecte.
    """

    def __init__(self, url: str, sub_payload: dict, ping_every: int, ping_timeout: int):
        """Guarda parámetros base e inicializa banderas y métricas."""
        self.url = url
        self.sub_payload = sub_payload
        self.ping_every = ping_every
        self.ping_timeout = ping_timeout

        self._stop = asyncio.Event()
        self._connected = asyncio.Event()

        # Métricas/estado
        self.reconnects: int = 0
        self.last_connect_at: Optional[float] = None
        self.last_message_at: Optional[float] = None
        self.last_ping_sent_at: Optional[float] = None
        self.last_pong_at: Optional[float] = None

    async def _heartbeat(self, ws: websockets.WebSocketClientProtocol):
        """Envía pings periódicos para mantener viva la conexión WS."""
        while not self._stop.is_set() and self._connected.is_set():
            try:
                await asyncio.sleep(self.ping_every)
                self.last_ping_sent_at = time.monotonic()
                await ws.send(json.dumps({"op": "ping"}))
            except Exception:
                # Salir del heartbeat; run() gestionará la reconexión
                return

    def is_connected(self) -> bool:
        """Indica si el WebSocket está actualmente marcado como conectado."""
        return self._connected.is_set()

    async def wait_connected(self, timeout: Optional[float] = None) -> bool:
        """Bloquea hasta que la conexión esté disponible o expire el timeout."""
        try:
            await asyncio.wait_for(self._connected.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

    def get_status(self) -> Dict[str, Any]:
        """Entrega un resumen actualizado del estado del worker."""
        now = time.monotonic()
        def _ago(ts: Optional[float]) -> Optional[float]:
            """Calcula segundos transcurridos desde una marca temporal."""
            return round(now - ts, 3) if ts is not None else None

        # Salud básica: conectado y sin staleness severo de mensajes/pongs
        stale_limit = max(self.ping_every * 2, 10)
        last_msg_ago = _ago(self.last_message_at)
        last_pong_ago = _ago(self.last_pong_at)
        healthy = self.is_connected() and (
            (last_msg_ago is None or last_msg_ago <= stale_limit) and
            (last_pong_ago is None or last_pong_ago <= stale_limit)
        )
        return {
            "connected": self.is_connected(),
            "healthy": healthy,
            "reconnects": self.reconnects,
            "last_connect_ago": _ago(self.last_connect_at),
            "last_message_ago": last_msg_ago,
            "last_ping_sent_ago": _ago(self.last_ping_sent_at),
            "last_pong_ago": last_pong_ago,
            "ping_every": self.ping_every,
            "ping_timeout": self.ping_timeout,
            "url": self.url,
            "sub": self.sub_payload,
        }

    def _maybe_mark_pong(self, raw: Any) -> None:
        """Detecta respuestas pong en mensajes crudos y actualiza métricas."""
        try:
            if isinstance(raw, (bytes, bytearray)):
                try:
                    s = raw.decode("utf-8", "ignore")
                except Exception:
                    return
            else:
                s = str(raw)
            if '"op":"pong"' in s or '"op": "pong"' in s:
                self.last_pong_at = time.monotonic()
                return
            # Fallback a JSON completo por si el formato no coincide
            try:
                msg = json.loads(s)
                if isinstance(msg, dict) and msg.get("op") == "pong":
                    self.last_pong_at = time.monotonic()
            except Exception:
                pass
        except Exception:
            pass

    async def run(self):
        """Gestiona el ciclo de conexión, escucha y reconexiones del socket."""
        backoff = 1
        while not self._stop.is_set():
            try:
                async with websockets.connect(
                    self.url,
                    ping_interval=self.ping_every,
                    ping_timeout=self.ping_timeout,
                ) as ws:
                    # Suscribirse
                    await ws.send(json.dumps(self.sub_payload))

                    # Marcar conectado
                    self._connected.set()
                    self.last_connect_at = time.monotonic()

                    hb = asyncio.create_task(self._heartbeat(ws))
                    try:
                        async for raw in ws:
                            now = time.monotonic()
                            self.last_message_at = now
                            # Detectar y responder pings del servidor (Bybit v5)
                            try:
                                if isinstance(raw, (bytes, bytearray)):
                                    try:
                                        s = raw.decode("utf-8", "ignore")
                                    except Exception:
                                        s = str(raw)
                                else:
                                    s = str(raw)
                                if '"op":"ping"' in s or '"op": "ping"' in s:
                                    # Intentar preservar req_id si existe
                                    req_id = None
                                    try:
                                        msg_obj = json.loads(s)
                                        if isinstance(msg_obj, dict):
                                            req_id = msg_obj.get("req_id") or msg_obj.get("reqId")
                                    except Exception:
                                        req_id = None
                                    pong = {"op": "pong"}
                                    if req_id is not None:
                                        pong["req_id"] = req_id
                                    await ws.send(json.dumps(pong))
                                    # Considerar pong "recibido"/gestionado a efectos de salud
                                    self.last_pong_at = time.monotonic()
                                    continue
                            except Exception:
                                # En caso de error en detección de ping, continuar flujo normal
                                pass
                            # Marcar pong si aplica y despachar al worker específico
                            self._maybe_mark_pong(raw)
                            await self.on_message(raw)
                    finally:
                        hb.cancel()
                        with contextlib.suppress(Exception):
                            await hb
                        # Marcar desconectado al salir del contexto del socket
                        self._connected.clear()
                    backoff = 1
            except Exception as e:
                # Marcar desconectado y planificar reconexión
                self._connected.clear()
                self.reconnects += 1
                log.warning("WS error %s — reconnect in %ss", e, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)

    async def on_message(self, raw: str):  # override
        """Hook para que subclases procesen mensajes entrantes."""
        pass

    async def stop(self):
        """Solicita la detención del worker y corta loops auxiliares."""
        self._stop.set()
