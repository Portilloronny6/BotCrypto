"""PostgreSQL privado. Una conexión de escritura y una sola simulación por base de datos."""

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import psycopg

log = logging.getLogger(__name__)

# Conservamos las columnas y su orden para poder restaurar las copias anteriores.
# Un mismo contrato puede devengar muchas tasas y varias reducciones antes del único cierre.
EVENT_RULES = """
DO $migration$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid = 'paper_events'::regclass
                     AND conname = 'paper_events_types_v2') THEN
        ALTER TABLE paper_events
            ADD CONSTRAINT paper_events_types_v2 CHECK (
              kind IN ('OPEN','TP1','TP2','CLOSE')
              OR (kind='FUNDING' AND (payload->>'effective_ms') IS NOT NULL)
              OR (kind='LIQ_PARTIAL' AND (payload->>'reduction') IS NOT NULL)
            ),
            DROP CONSTRAINT IF EXISTS paper_events_kind_check,
            DROP CONSTRAINT IF EXISTS paper_events_reference_kind_key;
    END IF;
END $migration$;
CREATE UNIQUE INDEX IF NOT EXISTS paper_event_once ON paper_events(reference,kind)
    WHERE kind IN ('OPEN','TP1','TP2','CLOSE');
CREATE UNIQUE INDEX IF NOT EXISTS paper_funding_once ON paper_events(reference,(payload->>'effective_ms'))
    WHERE kind='FUNDING';
CREATE UNIQUE INDEX IF NOT EXISTS paper_reduction_once ON paper_events(reference,(payload->>'reduction'))
    WHERE kind='LIQ_PARTIAL';
"""

SCHEMA = (
    """
CREATE TABLE IF NOT EXISTS paper_session (
    id smallint PRIMARY KEY CHECK (id = 1),
    revision bigint NOT NULL,
    write_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    saved_at timestamptz NOT NULL DEFAULT now(),
    state jsonb NOT NULL,
    strategies jsonb NOT NULL DEFAULT '{}'::jsonb
);
CREATE TABLE IF NOT EXISTS paper_events (
    seq bigserial PRIMARY KEY,
    occurred_at timestamptz NOT NULL,
    reference text NOT NULL,
    kind text NOT NULL,
    symbol text NOT NULL,
    timeframe text NOT NULL,
    balance double precision NOT NULL,
    delta double precision NOT NULL,
    fees double precision NOT NULL,
    payload jsonb NOT NULL
);
CREATE INDEX IF NOT EXISTS paper_events_time ON paper_events(occurred_at, seq);
CREATE INDEX IF NOT EXISTS paper_closes ON paper_events(seq DESC) WHERE kind = 'CLOSE';
CREATE TABLE IF NOT EXISTS paper_equity (
    seq bigserial PRIMARY KEY,
    observed_at timestamptz NOT NULL,
    balance double precision NOT NULL,
    equity double precision NOT NULL,
    positions integer NOT NULL
);
CREATE INDEX IF NOT EXISTS paper_equity_time ON paper_equity(observed_at, seq);
CREATE TABLE IF NOT EXISTS paper_reports (
    month date PRIMARY KEY,
    body text NOT NULL,
    sent_at timestamptz
);
CREATE TABLE IF NOT EXISTS paper_health (
    id smallint PRIMARY KEY CHECK (id = 1),
    last_beat timestamptz NOT NULL,
    status jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS paper_incidents (
    id uuid PRIMARY KEY,
    occurred_at timestamptz NOT NULL,
    detail text NOT NULL
);
"""
    + EVENT_RULES
)
# El bloqueo de sesión se libera también al morir un contenedor sin ejecutar shutdown.
LOCK_ID = 1628109346
type Connection = psycopg.AsyncConnection[tuple[Any, ...]]


class SessionConflict(RuntimeError):
    """Otra réplica posee la sesión o ya confirmó una revisión más reciente."""


class _HandOver(Exception):
    """Se espera a que Railway termine la versión anterior."""


@dataclass(frozen=True)
class Checkpoint:
    at: datetime
    state: str
    strategies: str | None
    events: tuple[tuple, ...]
    equity: tuple[float, float, int] | None


class PaperDatabase:
    def __init__(self, dsn: str, notify: Callable[[str], Awaitable[None]]):
        self._dsn = dsn
        self._notify = notify
        self._lock = asyncio.Lock()
        self._conn: Connection | None = None
        self.revision = 0
        self.failed = asyncio.Event()
        self.available = asyncio.Event()
        self.available.set()
        self.on_standby: Callable[[dict], None] | None = None
        self.on_retry: Callable[[], None] | None = None

    async def close(self) -> None:
        if self._conn is not None:
            conn, self._conn = self._conn, None
            await conn.close()

    async def _connect(self) -> Connection:
        if self._conn is None or self._conn.closed:
            conn = await psycopg.AsyncConnection.connect(
                self._dsn,
                autocommit=True,
                connect_timeout=7,
                application_name="botcrypto-paper",
                options="-c timezone=UTC -c statement_timeout=15000 -c lock_timeout=5000",
                keepalives_idle=30,
                keepalives_interval=10,
                keepalives_count=3,
            )
            self._conn = conn
            row = await (await conn.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_ID,))).fetchone()
            if not row or not row[0]:
                if self.on_standby and not self.revision:
                    old = await (await conn.execute("SELECT state FROM paper_session WHERE id=1")).fetchone()
                    if old:
                        self.on_standby(old[0])
                        raise _HandOver
                await self.close()
                raise SessionConflict("Otra réplica ya gestiona la simulación")
        return self._conn

    async def run[T](self, operation: Callable[[Connection], Awaitable[T]]) -> T:
        """Serializa las operaciones y reconecta sin cambiar a una cartera en memoria."""
        async with self._lock:
            delay = 1
            while not self.failed.is_set():
                try:
                    async with asyncio.timeout(30):
                        conn = await self._connect()
                        result = await operation(conn)
                except _HandOver:
                    await self.close()
                    await asyncio.sleep(2)
                    continue
                except (psycopg.OperationalError, psycopg.InterfaceError, TimeoutError) as exc:
                    await self.close()
                    if self.on_retry:
                        self.on_retry()
                    log.warning("PostgreSQL no disponible (%s), reintento en %ss", type(exc).__name__, delay)
                    if self.available.is_set():
                        self.available.clear()
                        await self._notify("⚠️ PostgreSQL no responde. Simulación en pausa hasta recuperar la conexión.")
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, 5)  # Mientras no hay base no se vigila ninguna salida.
                    continue
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    # No registrar consultas, credenciales ni datos del chat en excepciones SQL.
                    await self.close()
                    self.failed.set()
                    log.error("Sesión PostgreSQL detenida (%s)", type(exc).__name__)
                    if isinstance(exc, SessionConflict):
                        raise
                    raise RuntimeError("No se pudo validar o guardar la sesión de PostgreSQL") from None
                if not self.available.is_set():
                    self.available.set()
                    await self._notify("✅ Se recuperó PostgreSQL. La simulación puede continuar.")
                return result
        raise RuntimeError("Sesión de PostgreSQL detenida")

    async def load(self, bootstrap: bool) -> tuple[dict, dict, datetime | None] | None:
        async def read(conn: Connection):
            if bootstrap:
                await conn.execute(SCHEMA)
            row = await (
                await conn.execute(
                    """SELECT revision, state, strategies, (SELECT last_beat FROM paper_health WHERE id=1)
                   FROM paper_session WHERE id=1"""
                )
            ).fetchone()
            if row is None:
                if not bootstrap:
                    raise ValueError("No se permite reiniciar una simulación vacía")
                empty = await (
                    await conn.execute(
                        "SELECT NOT EXISTS(SELECT FROM paper_events) AND NOT EXISTS(SELECT FROM paper_equity)"
                    )
                ).fetchone()
                if not empty or not empty[0]:
                    raise ValueError("Hay historial sin cartera. Restaura la copia antes de continuar")
                return None
            if not bootstrap:
                # Con el bloqueo de la sesión en nuestro poder, sin otro escritor ni reinicio del saldo.
                async with conn.transaction():
                    await conn.execute(EVENT_RULES)
            self.revision = row[0]
            return row[1], row[2], row[3]

        return await self.run(read)

    async def save(self, data: Checkpoint) -> None:
        """Un tick puede producir hasta dos parciales y el cierre. Todos comparten transacción."""
        write_id = uuid4()

        async def commit(conn: Connection) -> int:
            async with conn.transaction():
                row = await (
                    await conn.execute("SELECT revision, write_id FROM paper_session WHERE id=1 FOR UPDATE")
                ).fetchone()
                if row and row[1] == write_id:
                    # Se perdió el acuse de COMMIT. No volver a contabilizar el mismo tick.
                    return row[0]
                if (row[0] if row else 0) != self.revision:
                    raise SessionConflict("La revisión de PostgreSQL cambió desde otra sesión")
                next_revision = self.revision + 1
                await conn.execute(
                    """INSERT INTO paper_session (id,revision,write_id,state,strategies)
                       VALUES (1,%s,%s,%s::jsonb,COALESCE(%s::jsonb,'{}'::jsonb))
                       ON CONFLICT (id) DO UPDATE SET revision=EXCLUDED.revision,
                        write_id=EXCLUDED.write_id, saved_at=now(), state=EXCLUDED.state,
                        strategies=CASE WHEN %s THEN EXCLUDED.strategies ELSE paper_session.strategies END""",
                    (next_revision, write_id, data.state, data.strategies, data.strategies is not None),
                )
                for event in data.events:
                    at_ms = json.loads(event[-1]).get("effective_ms")
                    occurred = datetime.fromtimestamp(at_ms / 1000, UTC) if at_ms is not None else data.at
                    await conn.execute(
                        """INSERT INTO paper_events
                            (occurred_at,reference,kind,symbol,timeframe,balance,delta,fees,payload)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)""",
                        (occurred, *event),
                    )
                if data.equity is not None:
                    await conn.execute(
                        "INSERT INTO paper_equity (observed_at,balance,equity,positions) VALUES (%s,%s,%s,%s)",
                        (data.at, *data.equity),
                    )
            self.revision = next_revision
            return next_revision

        self.revision = await self.run(commit)

    async def heartbeat(self, status: str) -> None:
        async def write(conn: Connection) -> None:
            await conn.execute(
                """INSERT INTO paper_health (id,last_beat,status) VALUES (1,now(),%s::jsonb)
                   ON CONFLICT (id) DO UPDATE SET last_beat=now(), status=EXCLUDED.status""",
                (status,),
            )

        await self.run(write)

    async def unused_capital(self, expected: float) -> bool:
        """Solo se corrige el capital inicial sin movimientos ni informes ya emitidos."""

        async def read(conn: Connection) -> bool:
            row = await (
                await conn.execute(
                    """SELECT NOT EXISTS(SELECT FROM paper_events)
                     AND NOT EXISTS(SELECT FROM paper_reports)
                     AND NOT EXISTS(SELECT FROM paper_equity
                        WHERE positions <> 0 OR balance <> %s OR equity <> %s)""",
                    (expected, expected),
                )
            ).fetchone()
            return bool(row and row[0])

        return await self.run(read)

    async def incident(self, detail: str) -> None:
        issue_id = uuid4()

        async def write(conn: Connection) -> None:
            await conn.execute(
                "INSERT INTO paper_incidents VALUES (%s,now(),%s) ON CONFLICT DO NOTHING", (issue_id, detail)
            )

        await self.run(write)

    async def history(self, page: int, per_page: int) -> tuple[int, list[dict]]:
        async def read(conn: Connection):
            count = await (await conn.execute("SELECT count(*) FROM paper_events WHERE kind='CLOSE'")).fetchone()
            total = count[0] if count else 0
            offset = min(max(page - 1, 0), max(0, total - 1) // per_page) * per_page
            rows = await (
                await conn.execute(
                    "SELECT payload FROM paper_events WHERE kind='CLOSE' ORDER BY seq DESC LIMIT %s OFFSET %s",
                    (per_page, offset),
                )
            ).fetchall()
            return total, [row[0] for row in rows]

        return await self.run(read)
