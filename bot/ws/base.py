import asyncio
import contextlib
import json
import logging
import time
from typing import Any, Dict, Optional, Tuple

import websockets
from websockets.exceptions import ConnectionClosed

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

    def __init__(self, url: str, sub_payload: dict, ping_every: int, ping_timeout: int,
                 resubscribe_after: Optional[float] = None,
                 reconnect_after: Optional[float] = None):
        self.url = url
        self.sub_payload = sub_payload
        self.ping_every = ping_every
        self.ping_timeout = ping_timeout
        # Umbrales de watchdog (segundos). Si son None, se tomarán _defaults() por tipo de worker.
        self.resubscribe_after = resubscribe_after
        self.reconnect_after = reconnect_after

        self._stop = asyncio.Event()
        self._connected = asyncio.Event()
        self._closing = asyncio.Event()

        # Métricas/estado
        self.reconnects: int = 0
        self.last_connect_at: Optional[float] = None
        self.last_message_at: Optional[float] = None
        self.last_ping_sent_at: Optional[float] = None
        self.last_pong_at: Optional[float] = None

    # Permite que cada worker provea defaults distintos
    def _defaults(self) -> Tuple[float, float]:
        # Valores por defecto genéricos: re-subscribe a los 20s, reconectar a los 40s
        rs = 20.0 if self.resubscribe_after is None else self.resubscribe_after
        rc = 40.0 if self.reconnect_after is None else self.reconnect_after
        return rs, rc

    async def on_connected(self):
        pass

    async def on_disconnected(self):
        pass

    async def _watchdog(self, ws: websockets.WebSocketClientProtocol):
        # Observa staleness y ejecuta acciones (re-subscribe o reconectar)
        rs, rc = self._defaults()
        # Intervalo fijo de chequeo del watchdog para reacción determinista
        interval = 2.0
        did_resubscribe = False
        while not self._stop.is_set() and self._connected.is_set():
            await asyncio.sleep(interval)
            now = time.monotonic()
            last_msg_ago = (now - self.last_message_at) if self.last_message_at else None
            last_pong_ago = (now - self.last_pong_at) if self.last_pong_at else None

            # 1) PONG staleness -> cerrar para forzar reconexión
            pong_limit = max(self.ping_timeout + 2, 12)
            if last_pong_ago is not None and last_pong_ago > pong_limit:
                with contextlib.suppress(Exception):
                    log.warning("[watchdog] PONG stale (%.1fs > %.1fs) — closing socket", last_pong_ago, pong_limit)
                self.reconnects += 1
                # Marcar cierre inminente y desconectar estado inmediatamente
                self._closing.set()
                self._connected.clear()
                with contextlib.suppress(Exception):
                    await ws.close(code=4000, reason="pong stale")
                # Forzar abortar si el cierre elegante no progresa
                fc = getattr(ws, "fail_connection", None)
                if callable(fc):
                    with contextlib.suppress(Exception):
                        fc()
                return

            # 2) Mensajes staleness
            if last_msg_ago is not None and last_msg_ago > rc:
                with contextlib.suppress(Exception):
                    log.warning("[watchdog] MSG stale (%.1fs > %.1fs) — reconnecting", last_msg_ago, rc)
                self.reconnects += 1
                # Marcar cierre inminente y desconectar estado inmediatamente
                self._closing.set()
                self._connected.clear()
                with contextlib.suppress(Exception):
                    await ws.close(code=4001, reason="message stale")
                fc = getattr(ws, "fail_connection", None)
                if callable(fc):
                    with contextlib.suppress(Exception):
                        fc()
                return

            if last_msg_ago is not None and last_msg_ago > rs and not did_resubscribe:
                with contextlib.suppress(Exception):
                    log.warning("[watchdog] MSG stale (%.1fs > %.1fs) — re-subscribing", last_msg_ago, rs)
                with contextlib.suppress(Exception):
                    await self._re_subscribe(ws)
                did_resubscribe = True

    async def _re_subscribe(self, ws: websockets.WebSocketClientProtocol):
        # Para Bybit v5: enviar unsubscribe y luego subscribe con el mismo payload
        try:
            topics = []
            if isinstance(self.sub_payload, dict):
                args = self.sub_payload.get("args")
                if isinstance(args, list):
                    topics = args
            if topics:
                await ws.send(json.dumps({"op": "unsubscribe", "args": topics}))
            await ws.send(json.dumps(self.sub_payload))
        except Exception as e:
            with contextlib.suppress(Exception):
                log.error("re_subscribe error: %s", e)

    async def _heartbeat(self, ws: websockets.WebSocketClientProtocol):
        while not self._stop.is_set() and self._connected.is_set():
            try:
                await asyncio.sleep(self.ping_every)
                self.last_ping_sent_at = time.monotonic()
                pong_waiter = ws.ping()
                try:
                    await asyncio.wait_for(pong_waiter, timeout=self.ping_timeout)
                    self.last_pong_at = time.monotonic()
                except asyncio.TimeoutError:
                    with contextlib.suppress(Exception):
                        log.warning("[heartbeat] PONG timeout (> %ss) — closing socket", self.ping_timeout)
                    self.reconnects += 1
                    # Marcar cierre inminente y desconectar estado inmediatamente
                    self._closing.set()
                    self._connected.clear()
                    with contextlib.suppress(Exception):
                        await ws.close(code=4002, reason="pong timeout")
                    # Forzar abortar si el cierre elegante no progresa
                    fc = getattr(ws, "fail_connection", None)
                    if callable(fc):
                        with contextlib.suppress(Exception):
                            fc()
                    return
            except Exception:
                # Salir del heartbeat; run() gestionará la reconexión
                return

    def is_connected(self) -> bool:
        return self._connected.is_set()

    async def wait_connected(self, timeout: Optional[float] = None) -> bool:
        try:
            await asyncio.wait_for(self._connected.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

    def get_status(self) -> Dict[str, Any]:
        now = time.monotonic()
        def _ago(ts: Optional[float]) -> Optional[float]:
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
        backoff = 1
        while not self._stop.is_set():
            try:
                async with websockets.connect(
                    self.url,
                    ping_interval=None,
                    ping_timeout=None,
                ) as ws:
                    # Suscribirse
                    await ws.send(json.dumps(self.sub_payload))

                    # Marcar conectado
                    self._connected.set()
                    self.last_connect_at = time.monotonic()
                    self._closing.clear()

                    hb = asyncio.create_task(self._heartbeat(ws))
                    wd = asyncio.create_task(self._watchdog(ws))
                    # Inicializar tiempos para que watchdog actúe incluso sin primer mensaje
                    now0 = time.monotonic()
                    self.last_message_at = now0
                    # No setear last_pong_at aquí: esperamos PONG real para evitar falsos 'stale'
                    # Hook de conexión
                    with contextlib.suppress(Exception):
                        await self.on_connected()
                    try:
                        # Bucle de recepción con timeout en "slices" cortos, para salir rápido si _closing
                        silence = 0.0
                        while True:
                            rs_after, rc_after = self._defaults()
                            if self._closing.is_set():
                                break
                            slice_to = min(5.0, float(rc_after))
                            try:
                                raw = await asyncio.wait_for(ws.recv(), timeout=slice_to)
                                silence = 0.0
                            except ConnectionClosed:
                                break
                            except asyncio.TimeoutError:
                                if self._closing.is_set():
                                    break
                                silence += slice_to
                                if silence >= float(rc_after):
                                    with contextlib.suppress(Exception):
                                        log.warning("[reader] Read timeout (> %.1fs) — closing socket", rc_after)
                                    self.reconnects += 1
                                    # Marcar cierre inminente y desconectar estado inmediatamente
                                    self._closing.set()
                                    self._connected.clear()
                                    with contextlib.suppress(Exception):
                                        await ws.close(code=4003, reason="read timeout")
                                    # Forzar abortar si el cierre elegante no progresa
                                    fc = getattr(ws, "fail_connection", None)
                                    if callable(fc):
                                        with contextlib.suppress(Exception):
                                            fc()
                                    break
                                else:
                                    continue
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
                        for t in (hb, wd):
                            t.cancel()
                            with contextlib.suppress(Exception):
                                await t
                        # Marcar desconectado al salir del contexto del socket
                        self._connected.clear()
                        # Hook de desconexión
                        with contextlib.suppress(Exception):
                            await self.on_disconnected()
                    backoff = 1
            except Exception as e:
                # Marcar desconectado y planificar reconexión
                self._connected.clear()
                self.reconnects += 1
                log.warning("WS error %s — reconnect in %ss", e, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)

    async def on_message(self, raw: str):  # override
        pass

    async def stop(self):
        self._stop.set()
