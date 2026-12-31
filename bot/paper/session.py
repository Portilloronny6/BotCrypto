"""Ciclo de vida del bot simulado, desde la restauración hasta el cierre ordenado."""

import asyncio
import json
import logging
import os
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from aiogram import Bot

from bot.config import INTERVAL_MAP
from bot.notify.telegram import TelegramNotifier
from bot.paper import backup, health, reports
from bot.paper.database import Checkpoint, PaperDatabase
from bot.paper.state import (
    check_owner,
    restore,
    restore_strategy,
    resume_streams,
    seed_session,
    snapshot,
    strategy_state,
)
from bot.strategy.realtime import StrategyRT

if TYPE_CHECKING:
    from bot.app import App

log = logging.getLogger(__name__)


def encode(data: object) -> str:
    return json.dumps(data, allow_nan=False, separators=(",", ":"), sort_keys=True)


def event_row(event: dict, balance: float) -> tuple:
    """Costes por tramo. Un cierre contiene el total y los pagos previos se restan una vez."""
    meta = event["meta"]
    if meta.get("live"):
        raise ValueError("Un evento real no pertenece a la simulación")
    kind = event["type"]
    fees = 0.0
    if kind in {"TP_PARTIAL", "LIQ_PARTIAL"}:
        kind = event["label"]
        fees = event["fees_part_total"]
    elif kind == "CLOSE":
        fees = max(0.0, event["fees"] - float(meta.get("partial_fees_total") or 0))
    return (
        event["reference"],
        kind,
        event["symbol"],
        meta["interval"],
        meta.get("paper_balance", balance),
        meta.get("paper_delta", 0.0),
        fees,
        encode(event),
    )


class PaperSession:
    def __init__(self, app: "App", tg: TelegramNotifier):
        cfg = app.cfg
        if not cfg.paper_only or cfg.execute_orders or not cfg.tg_admin_chat_id or not cfg.telegram_token:
            raise ValueError("La simulación persistente requiere Telegram privado y órdenes bloqueadas")
        if not cfg.auto_open_positions or not cfg.warmup_enabled or not cfg.use_fake_capital_when_dry:
            raise ValueError("La simulación requiere posiciones automáticas, saldo ficticio e histórico")
        self.app, self.tg = app, tg
        self.cid = tg.admin_chat_id
        self.db = PaperDatabase(cfg.paper_database_url, self._announce)
        if os.getenv("RAILWAY_SERVICE_ID"):
            self.db.on_standby = self._standby
        self.last_backup: str | None = None
        self._backup_failed = False
        self.watch = app.watch
        self.ready = asyncio.Event()
        self._strategies: dict[str, dict] = {}
        self._state: dict = {}
        self._last_save = ""
        self._indicator_keys: tuple = ()
        self._pending: set[asyncio.Task] = set()
        self._soon: asyncio.Task | None = None
        self._encoded: dict[str, tuple[tuple, str]] = {}
        self._last_beat: datetime | None = None
        self._restored = False
        self._last_mark = 0.0
        self._stopping = False
        self._outage: datetime | None = None
        self.initial_adjustment: dict | None = None

    def _retrying(self) -> None:
        # Tras un arranque válido mantenemos el proceso mientras espera a PostgreSQL.
        # No se debe perder el intento de confirmar una transacción en curso.
        self._outage = self._outage or datetime.now(UTC)
        health.beat()

    def _standby(self, state: dict) -> None:
        # La sonda da paso al relevo. Solo quien posee el bloqueo inicia Telegram y los canales.
        check_owner(self.app, self.tg, state)
        health.beat()

    async def send_private(self, message: str) -> None:
        """Informes y avisos operativos se envían únicamente al administrador, sin espejo."""
        if self.tg.bot is None:
            async with Bot(self.tg.token) as bot:
                if self.tg.sent_observer is not None:
                    bot.session.middleware.register(self.tg.sent_observer)
                await bot.send_message(self.cid, message, parse_mode="HTML", request_timeout=8)
        else:
            await self.tg.bot.send_message(self.cid, message, parse_mode="HTML", request_timeout=8)

    async def _announce(self, message: str) -> None:
        """La base llama con su bloqueo tomado. Un Telegram lento no puede retrasar el guardado."""
        self.app.outbox.post("postgres", lambda: self.alert(message))

    async def alert(self, message: str) -> None:
        try:
            async with asyncio.timeout(10):
                await self.send_private(message)
        except Exception as exc:
            log.warning("No se pudo enviar el aviso privado (%s)", type(exc).__name__)

    async def load(self) -> None:
        cfg = self.app.cfg
        target = cfg.fake_capital_usdt
        stored = await self.db.load(cfg.paper_bootstrap)
        self.db.on_standby = None
        if stored:
            self._state, self._strategies, self._last_beat = stored
            restore(self.app, self.tg, self._state)
            self.initial_adjustment = self._state.get("initial_adjustment")
            expected = cfg.paper_initial_capital_from
            if expected and not self.initial_adjustment and target != expected:
                # El bloqueo de PostgreSQL ya es nuestro y los consumidores aún no se han iniciado.
                if (
                    target > 0
                    and self.app._paper_get_balance() == expected
                    and not self._state["positions"]
                    and not self._state["stats"]
                    and await self.db.unused_capital(expected)
                ):
                    self.initial_adjustment = {
                        "from": expected,
                        "to": target,
                        "at": datetime.now(UTC).isoformat(),
                        "revision": self.db.revision + 1,
                    }
                    self.app._paper_set_balance(target)
                    log.info("Cambio de capital inicial antes de la primera operación: %g → %g USDT", expected, target)
                else:
                    log.warning(
                        "Se mantiene la cartera existente. El saldo o el historial impiden cambiar la base inicial."
                    )
            self._restored = True
        else:
            self._state = seed_session(self.app, self.tg, json.loads(cfg.paper_seed or "{}"))
        if cfg.market == "spot" and self.tg.user_modes.get(self.cid, cfg.trade_direction) != "BUY":
            raise ValueError("En la simulación spot solo se permiten compras. Para cortos usa futuros lineales.")

    def take_strategy(self, symbol: str, tf: str) -> StrategyRT | None:
        data = self._strategies.pop(f"{symbol}:{tf}", None)
        if data is None:
            return None
        return restore_strategy(symbol, tf, data, collect_chart=self.app.cfg.web_enabled)

    async def resume(self) -> None:
        await resume_streams(self.app, self.tg, self._state)
        self._state.clear()
        self._strategies.clear()
        await self.checkpoint(mark=True)
        self.db.on_retry = self._retrying
        self.ready.set()
        if self.app.futures.active:
            await self.app.futures.sync()
        log.info(
            "Simulación %s · revisión %d · intervalos %d · posiciones %d · alertas %d",
            "restaurada" if self._restored else "creada",
            self.db.revision,
            len(self.app.stream_refs),
            len(self.app._get_open_positions_for_chat(self.cid)),
            len(self.app.alerts.list_rules(self.cid)) if self.app.alerts else 0,
        )

    def valuation(self) -> tuple[float, float, int] | None:
        balance = self.app._paper_get_balance()
        equity = balance
        positions = self.app._get_open_positions_for_chat(self.cid)
        for pos in positions:
            if self.app.futures.active:
                price = self.app.futures.mark(pos.symbol)
                if price is None or self.app.futures.pending:
                    return None
            else:
                if not self.watch.fresh(pos.symbol):
                    return None
                price = self.app.last_prices[pos.symbol]
            entry = float(pos.meta["entry"])
            qty = float(pos.meta["qty_remain"])
            gross = (price - entry) * qty * (1 if pos.side == "long" else -1)
            fees = (price + entry) * qty * float(pos.meta.get("fee_rate") or 0)
            equity += gross - fees
        return balance, equity, len(positions)

    def _finished(self, task: asyncio.Task) -> None:
        self._pending.discard(task)
        if task.cancelled() or task.exception():
            self.db.failed.set()

    async def checkpoint(self, events: tuple[dict, ...] = (), *, mark: bool = False) -> None:
        """Congela el estado antes de ceder control. Nunca mezcla el saldo de dos ticks."""
        if self._stopping:
            return
        try:
            current = snapshot(self.app, self.tg)
            if self.initial_adjustment:
                current["initial_adjustment"] = self.initial_adjustment
            state = encode(current)
            keys = tuple(
                (
                    key,
                    s.last_closed_at,
                    s.strict_entry_lb,
                    s.chandelier_atr.period,
                    # El motivo de un bloqueo se anota después de procesar la vela.
                    tuple((s.last_condition or {}).get("waiting_reasons") or ()),
                )
                for key, s in self.app.strategies.items()
            )
            indicators = None
            if keys != self._indicator_keys:
                indicators = self._encode_strategies(keys)
            if not mark and not events and state == self._last_save and indicators is None:
                return
            equity = self.valuation() if mark or events else None
            if equity is not None:
                self._last_mark = time.monotonic()
            rows = tuple(event_row(ev, self.app._paper_get_balance()) for ev in events)
            data = Checkpoint(datetime.now(UTC), state, indicators, rows, equity)
            self._last_save, self._indicator_keys = state, keys
            task = asyncio.create_task(self.db.save(data), name="paper:commit")
            self._pending.add(task)
            task.add_done_callback(self._finished)
        except Exception:
            self.db.failed.set()
            raise
        # Dar de baja un plan puede cancelar al consumidor, pero no la transacción ya iniciada.
        await asyncio.shield(task)

    def _encode_strategies(self, keys: tuple) -> str:
        """Al cerrar una vela solo cambia una estrategia. Reutiliza el texto de las demás."""
        fresh = {}
        for version in keys:
            (sym, tf) = version[0]
            name = f"{sym}:{tf}"
            saved = self._encoded.get(name)
            if saved is None or saved[0] != version:
                saved = (version, encode(strategy_state(self.app.strategies[(sym, tf)])))
            fresh[name] = saved
        self._encoded = fresh
        return "{" + ",".join(f"{json.dumps(name)}:{fresh[name][1]}" for name in sorted(fresh)) + "}"

    def save_soon(self) -> None:
        """Agrupa en un guardado por segundo los avances del máximo. Un corte brusco pierde como mucho ese segundo."""
        if self._soon is None or self._soon.done():
            self._soon = asyncio.create_task(self._save_later(), name="paper:avance")

    async def _save_later(self) -> None:
        await asyncio.sleep(1)
        self._soon = None  # Un avance durante la transacción debe programar otro guardado.
        try:
            await self.checkpoint()
        except Exception as exc:
            log.warning("No se pudo guardar el avance de la posición (%s)", type(exc).__name__)

    async def before_market(self) -> None:
        await self.ready.wait()
        await self.db.available.wait()
        if self.db.failed.is_set() or self._stopping:
            raise asyncio.CancelledError

    def status(self) -> str:
        value = self.valuation()
        lines = [
            "🛡 <b>Solo simulación · órdenes bloqueadas</b>",
            f"PostgreSQL · revisión {self.db.revision}",
            f"Mercado   {self.app.cfg.market.upper()} · {self.tg._mode_for_chat(self.cid)}",
            f"Saldo ficticio   {self.app._paper_get_balance():,.4f} USDT",
            f"Posiciones abiertas   {len(self.app._get_open_positions_for_chat(self.cid))}",
        ]
        if value:
            lines.append(f"Patrimonio estimado   {value[1]:,.4f} USDT")
        if self.app.futures.active:
            lines.extend(self.app.futures.describe())
        cfg = self.app.cfg
        if not cfg.order_usd and not cfg.order_qty:
            lines.append(f"Tamaño por entrada   {cfg.order_pct * 100:g} % del saldo")
        if self.last_backup:
            lines.append(f"Copia verificada   {self.last_backup} UTC")
        if self._backup_failed:
            lines.append("⚠️ Copia de seguridad pendiente de reintento.")
        for sym in sorted(self.app.ticker_workers):
            last = self.watch.ticks.get(sym)
            age = f"hace {int(time.monotonic() - last)} s" if last else "a la espera"
            plans = [tf for tf in INTERVAL_MAP if (sym, tf) in self.app.stream_refs]
            profile = self.app.get_symbol_dependency_profile(sym) if plans else "Alertas"
            lines.append(f"\n<b>{sym}</b> · {profile} · precio {age}")
            if plans:
                lines.append(f"Intervalos   {' / '.join(plans)}")
                root = self.app.get_entry_root(sym)
                if root and root in plans:
                    last_closed = self.app.strategies[(sym, root)].last_closed_at
                    if last_closed:
                        closed = datetime.fromtimestamp((last_closed + 1) / 1000, UTC)
                        lines.append(f"Último cierre de {root}   {closed:%d/%m %H:%M} UTC")
        if not self.app.stream_refs:
            lines.append("Sin planes de entrada activos.")
        if self.watch.stale:
            lines.append("⚠️ Hay canales atrasados. Revisa /ws.")
        lines.append("\n/informe AAAA-MM · /exportar · /ws")
        return "\n".join(lines)

    async def backup_loop(self) -> None:
        """Copia diaria fuera de PostgreSQL, en una conexión y un hilo independientes."""
        # En la primera instalación incluir también el histórico inicial si Bybit está disponible.
        if not self._restored:
            for _ in range(45):
                if all(s.last_closed_at is not None for s in self.app.strategies.values()):
                    break
                await asyncio.sleep(1)
            await self.checkpoint()
        while True:
            today = datetime.now(UTC).date()
            try:
                minimum = self.initial_adjustment["revision"] if self.initial_adjustment else 0
                info = await asyncio.to_thread(backup.ensure_daily, self.app.cfg.paper_database_url, today, minimum)
                self.last_backup = datetime.fromisoformat(info["created_at"]).strftime("%Y-%m-%d %H:%M")
                log.info("Copia diaria verificada (%s UTC, revisión %d)", self.last_backup, info["revision"])
                if self._backup_failed:
                    await self.alert("✅ Se recuperó la copia diaria de la simulación.")
                    self._backup_failed = False
                while datetime.now(UTC).date() == today:
                    await asyncio.sleep(300)
            except Exception as exc:
                log.warning("Copia diaria pendiente (%s)", type(exc).__name__)
                if not self._backup_failed:
                    self._backup_failed = True
                    await self.alert(
                        "⚠️ Falló la copia de seguridad. PostgreSQL sigue siendo el registro principal. Reintento en 15 minutos."
                    )
                await asyncio.sleep(900)

    async def monitor(self) -> None:
        health.beat()
        now = datetime.now(UTC)
        delay = ""
        if self._last_beat and (now - self._last_beat).total_seconds() > self.watch.limit:
            await self.db.incident(f"Reinicio tras el último control de {self._last_beat.isoformat()}")
            delay = (
                f"\n⚠️ Último control antes de la pausa a las {self._last_beat:%d/%m %H:%M} UTC. Pueden faltar precios."
            )
        if self.cid in self.tg.chat_ids:
            action = "restaurada" if self._restored else "guardada en PostgreSQL"
            await self.alert(
                f"✅ Simulación {action}. Órdenes reales bloqueadas.\n"
                f"{len(self.app.stream_refs)} intervalos · "
                f"{len(self.app._get_open_positions_for_chat(self.cid))} posiciones abiertas.\n"
                f"Consulta /estado, /informe y /exportar.{delay}"
            )
        next_report = next_beat = 0.0
        while True:
            health.beat()
            mono = time.monotonic()
            if self._outage:
                outage, self._outage = self._outage, None
                await self.db.incident(f"Interrupción de PostgreSQL desde {outage.isoformat()}")
            if message := await self.watch.check():
                await self.db.incident(message)
                await self.alert(message)
            if mono >= next_beat:
                status = {
                    "streams": len(self.app.stream_refs),
                    "stale": sorted(self.watch.stale),
                    "revision": self.db.revision,
                    "orders": False,
                    "futures_pending": self.app.futures.active and self.app.futures.pending,
                }
                await self.db.heartbeat(encode(status))
                next_beat = mono + 60
                await self.checkpoint(mark=mono - self._last_mark >= 300)
            waiting = self.app.futures.active and self.app.futures.pending
            if mono >= next_report and self.cid in self.tg.chat_ids and not waiting:
                try:
                    await reports.deliver_due(self.db, datetime.now(UTC), self.send_private)
                    next_report = mono + 300
                except Exception as exc:
                    log.warning("Informe mensual pendiente (%s)", type(exc).__name__)
                    next_report = mono + 120
            await asyncio.sleep(15)

    async def supervise(self) -> None:
        tasks = [
            asyncio.create_task(self.monitor(), name="paper:monitor"),
            asyncio.create_task(self.app.futures.watch(), name="paper:futures"),
            asyncio.create_task(self.tg.wait_polling(), name="paper:polling"),
            asyncio.create_task(self.db.failed.wait(), name="paper:storage"),
        ]
        if os.getenv("PAPER_BACKUP_BUCKET") or os.getenv("RAILWAY_SERVICE_ID"):
            tasks.append(asyncio.create_task(self.backup_loop(), name="paper:backup"))
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
            if self.db.failed.is_set():
                raise RuntimeError("Falló la persistencia de la simulación")
            if not self.app._closed:
                raise RuntimeError("Una tarea esencial de la simulación terminó")
        except Exception:
            await self.alert("⚠️ Se detuvo una tarea esencial del bot. Se intentará recuperar la sesión guardada.")
            raise
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def freeze(self) -> None:
        """Captura el último cambio antes de desmontar las suscripciones y liberar el bloqueo."""
        try:
            if self.ready.is_set() and self.db.available.is_set() and not self.db.failed.is_set():
                async with asyncio.timeout(4):
                    await self.checkpoint()
        except Exception as exc:
            log.warning("No se pudo completar el último guardado (%s)", type(exc).__name__)
        finally:
            self._stopping = True

    async def close(self) -> None:
        self._stopping = True
        if self._soon is not None:
            self._soon.cancel()
        try:
            if self._pending:
                async with asyncio.timeout(15):
                    await asyncio.gather(*self._pending, return_exceptions=True)
        except TimeoutError:
            log.error("Se terminó el plazo para confirmar las escrituras pendientes")
        finally:
            await self.db.close()
