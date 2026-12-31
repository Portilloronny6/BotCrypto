"""Solo envíos confirmados por Telegram. El observador nunca espera al disco ni a la web."""

import asyncio
import logging
from collections import deque
from datetime import datetime
from typing import Any
from uuid import uuid4

import psycopg
from aiogram.types import Message

from bot.config import Config

log = logging.getLogger(__name__)
LIMIT = 200
KINDS = {
    "sendMessage": "Texto",
    "sendPhoto": "Imagen",
    "sendMediaGroup": "Álbum",
    "sendDocument": "Documento",
    "editMessageText": "Edición",
    "editMessageCaption": "Edición",
}


class Journal:
    """Ventana acotada por proceso. En el servicio privado se recupera también tras un reinicio."""

    def __init__(self, cfg: Config):
        self._cfg = cfg
        self.messages: deque[dict] = deque(maxlen=LIMIT)
        self.previous_closes: list[dict] = []
        self._pending: deque[dict] = deque(maxlen=LIMIT)
        self._dirty = asyncio.Event()
        self._writer: asyncio.Task | None = None
        self._stopping = False
        self.stored = False
        self.revision = 0
        self.loaded = False

    async def observe(self, make_request, bot, method) -> Any:
        # aiogram devuelve Message o list[Message] después de validar la respuesta.
        # Los reintentos fallidos deben seguir el flujo normal del notificador.
        result = await make_request(bot, method)
        try:
            kind = KINDS.get(method.__api_method__)
            if kind:
                self._record(kind, result if isinstance(result, list) else [result])
        except Exception as exc:
            log.warning("No se pudo anotar el envío de Telegram (%s)", type(exc).__name__)
        return result

    def _record(self, kind: str, sent: list) -> None:
        if not sent or not isinstance(sent[0], Message):
            return
        cfg, first = self._cfg, sent[0]
        dest = first.chat.id
        if not cfg.tg_admin_chat_id:
            return  # Un bot multiusuario no debe publicar conversaciones privadas en un panel común.
        mirror = bool(cfg.tg_mirror_enabled and cfg.tg_channel_id and dest == cfg.tg_channel_id)
        if not mirror and (dest != cfg.tg_admin_chat_id or first.chat.type != "private"):
            return
        lines = [m.text or m.caption for m in sent if isinstance(m, Message) and m.chat.id == dest]
        text = "\n".join(line for line in lines if line)
        for secret in (
            cfg.web_password,
            cfg.telegram_token,
            cfg.bybit_api_key,
            cfg.bybit_api_secret,
            cfg.paper_database_url,
        ):
            if secret:
                text = text.replace(secret, "[oculto]")
        when = first.edit_date or first.date
        item = {
            "id": uuid4().hex,
            "at": int((when.timestamp() if isinstance(when, datetime) else when) * 1000),
            "kind": kind,
            "channel": mirror,
            "text": text[:8192],
        }
        self.messages.appendleft(item)
        self.revision += 1
        if cfg.paper_database_url:
            self._pending.append(item)
            self._dirty.set()

    def start(self) -> None:
        if self._cfg.paper_database_url:
            self._writer = asyncio.create_task(self._persist(), name="web:telegram")

    async def close(self) -> None:
        if not self._writer:
            return
        self._stopping = True
        self._dirty.set()
        try:
            async with asyncio.timeout(2):
                await self._writer
        except TimeoutError:
            log.warning("No se completó el guardado del registro de Telegram")

    async def _persist(self) -> None:
        # Conexión independiente: los fallos de este registro auxiliar nunca pausan el motor.
        while not self._stopping or self._pending:
            try:
                async with await psycopg.AsyncConnection.connect(
                    self._cfg.paper_database_url,
                    autocommit=True,
                    connect_timeout=5,
                    application_name="botcrypto-web",
                    options="-c statement_timeout=5000 -c lock_timeout=1500",
                ) as conn:
                    if not self.loaded:
                        await self._load(conn)
                        self.loaded = True
                    self.stored = True
                    while not self._stopping or self._pending:
                        if not self._pending:
                            self._dirty.clear()
                            await self._dirty.wait()
                            continue
                        item = self._pending[0]
                        async with conn.transaction():
                            await conn.execute(
                                """INSERT INTO web_telegram (uid, at_ms, kind, channel, body)
                                   VALUES (%s, %s, %s, %s, %s) ON CONFLICT (uid) DO NOTHING""",
                                (item["id"], item["at"], item["kind"], item["channel"], item["text"]),
                            )
                            await conn.execute(
                                """DELETE FROM web_telegram WHERE seq <=
                                   (SELECT seq FROM web_telegram ORDER BY seq DESC OFFSET %s LIMIT 1)""",
                                (LIMIT,),
                            )
                        if self._pending and self._pending[0] is item:
                            self._pending.popleft()
            except Exception as exc:
                self.stored = False
                log.warning("Registro web en memoria. PostgreSQL no disponible (%s)", type(exc).__name__)
                if self._stopping:
                    return
                await asyncio.sleep(10)

    async def _load(self, conn: psycopg.AsyncConnection) -> None:
        rows = await (
            await conn.execute("SELECT payload FROM paper_events WHERE kind='CLOSE' ORDER BY seq DESC LIMIT 100")
        ).fetchall()
        self.previous_closes = [row[0] for row in rows]
        await conn.execute(
            """CREATE TABLE IF NOT EXISTS web_telegram (
                seq bigserial PRIMARY KEY, uid text UNIQUE NOT NULL, at_ms bigint NOT NULL,
                kind text NOT NULL, channel boolean NOT NULL, body text NOT NULL
            )"""
        )
        rows = await (
            await conn.execute(
                "SELECT uid, at_ms, kind, channel, body FROM web_telegram ORDER BY seq DESC LIMIT %s", (LIMIT,)
            )
        ).fetchall()
        known = {msg["id"] for msg in self.messages}
        for uid, at, kind, channel, body in rows:
            if len(self.messages) == LIMIT:
                break
            if uid not in known:
                self.messages.append({"id": uid, "at": at, "kind": kind, "channel": channel, "text": body})
        self.revision += 1
