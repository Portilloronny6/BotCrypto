"""Integración contra una base efímera propia. Nunca usa PAPER_DATABASE_URL ni variables de Railway."""

import asyncio
import csv
import io
import json
import os
import sys
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import psycopg
import pytest
from aiogram import Bot, Dispatcher
from aiogram.types import Message, Update
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from bot.app import App
from bot.config import Config
from bot.paper import backup
from bot.paper.database import Checkpoint, PaperDatabase, SessionConflict
from bot.paper.margin import Contract, Tier, multiple
from bot.paper.market import HOUR, MINUTE, Bar, MissingData, PublicFutures, Quote
from bot.paper.reports import deliver_due, export_csv, month_bounds, report
from bot.paper.session import encode
from bot.paper.state import strategy_state
from bot.web.journal import LIMIT
from bot.web.snapshot import snapshot
from bot.ws.public import PublicMux

PAIR = "BTCUSDT"
ADMIN = 42
TOKEN = "123456:example-token"
SEED = {
    "plans": [{"symbol": PAIR, "profile": "Intraday", "root": "1h"}],
    "alerts": [{"id": "test", "symbol": PAIR, "kind": "percent", "value": 2, "anchor_price": 100.0}],
}


@asynccontextmanager
async def local_db():
    url = os.getenv("PAPER_TEST_DSN")
    if not url:
        pytest.skip("PAPER_TEST_DSN no configurado")
    params = conninfo_to_dict(url)
    host = params.get("host", "")
    if params.get("dbname") != "botcrypto_test" or not (
        host in {"localhost", "127.0.0.1", "::1"} or host.startswith("/")
    ):
        pytest.fail("Solo se admite PostgreSQL local de pruebas en botcrypto_test")
    tmp = "test_" + uuid4().hex
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as admin:
        await admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(tmp)))
        try:
            yield make_conninfo(url, dbname=tmp)
        finally:
            await admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(tmp)))


@pytest.fixture
async def dsn():
    async with local_db() as url:
        yield url


def simulation(dsn, bootstrap=False, **kwargs):
    return App(
        Config(
            paper_database_url=dsn,
            paper_bootstrap=bootstrap,
            paper_seed=json.dumps(SEED),
            telegram_token=TOKEN,
            tg_admin_chat_id=ADMIN,
            auto_open_positions=True,
            execute_orders=True,
            bybit_api_key="not-used",
            bybit_api_secret="not-used",
            symbols=(PAIR,),
            **kwargs,
        )
    )


@pytest.fixture
def offline(monkeypatch):
    async def idle(*args, **kwargs):
        await asyncio.Event().wait()

    async def fake_ws(self):
        await self._stop.wait()

    api = AsyncMock(return_value=True)

    async def fake_api(self, method, **kwargs):
        return await api(method)

    monkeypatch.setattr(Dispatcher, "_polling", idle)
    monkeypatch.setattr(Bot, "__call__", fake_api)
    monkeypatch.setattr(PublicMux, "run", fake_ws)
    monkeypatch.setattr("bot.app.fetch_market_symbols", AsyncMock(return_value={PAIR}))
    monkeypatch.setattr("bot.app.fetch_instrument_info", AsyncMock(return_value={"lotSizeFilter": {}}))
    monkeypatch.setattr("bot.app.fetch_ohlcv", AsyncMock(return_value=[]))
    contract = Contract(0.01, 0.001, 0.001, 150, 5, 100, (Tier(300000, 0.005, 0, 100),))
    monkeypatch.setattr(PublicFutures, "contract", AsyncMock(return_value=contract))

    async def ticker(self, sym):
        from bot.paper.futures import now_ms

        now = now_ms()
        return Quote(100.0, (now // HOUR + 1) * HOUR, now)

    monkeypatch.setattr(PublicFutures, "ticker", ticker)
    monkeypatch.setattr(PublicFutures, "rates", AsyncMock(return_value={}))
    return api


async def boot(app):
    task = asyncio.create_task(app.start())
    try:
        async with asyncio.timeout(5):
            while not app.paper.ready.is_set() or not app.notifier._polling_task:
                if task.done():
                    await task
                await asyncio.sleep(0.01)
    except BaseException:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await app.shutdown()
        raise
    app.notifier.create_and_send_candle_chart = AsyncMock()
    app.notifier.create_and_send_close_album = AsyncMock()
    app.notifier.create_and_send_trade_card = AsyncMock()
    app.notifier.send_to_chat_thread = AsyncMock()
    return task


async def stop(app, task):
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    await app.shutdown()


async def feed(app, text, callback=None, sender=ADMIN):
    user = {"id": sender, "is_bot": False, "first_name": "Demo"}
    message = {
        "message_id": 12,
        "date": 1700000000,
        "text": text,
        "from": user,
        "chat": {"id": sender, "type": "private"},
    }
    payload = {"message": message}
    if callback:
        payload = {
            "callback_query": {"id": "q", "from": user, "chat_instance": "test", "message": message, "data": callback}
        }
    update = Update.model_validate({"update_id": 8, **payload})
    await app.notifier.dp.feed_update(app.notifier.bot, update)


async def open_simulated(app, price=100.0):
    await app._on_tick_price(PAIR, price, None, None)
    signal = {
        "type": "BUY",
        "symbol": PAIR,
        "price": price,
        "ema_slow_raw": 98.0,
        "interval": "1h",
        "closed_at": int(time.time() * 1000),
    }
    await app._notify_signal_to_users(PAIR, "1h", signal, [ADMIN], app.strategies[(PAIR, "1h")])
    return app._get_pm_for(ADMIN).get_open(PAIR, "1h")


async def test_restart_partial_trail_close_full_ledger_and_admin_only(dsn, offline):
    app = simulation(dsn, True, order_pct=0.1, exit_mode="classic")
    first = await boot(app)
    try:
        assert not app.cfg.execute_orders and app.trader is None and not app._execution_allowed
        assert not await app.tg_set_execute_orders(True)
        assert not app.cfg.bybit_api_key and not app.cfg.bybit_api_secret
        assert app.notifier.subscriptions[ADMIN] == {(PAIR, tf) for tf in ("1h", "4h", "12h")}
        assert app.symbol_refs[PAIR] == 4
        await feed(app, "/informe", sender=123)
        await feed(app, "/exportar", sender=123)
        assert all(m.args[0].chat_id != 123 for m in offline.await_args_list)
        await feed(app, "button", "EXEC:TOGGLE")
        assert "bloqueado" in offline.await_args.args[0].text
        await feed(app, "button", "PCT:0.2")
        assert app.cfg.order_pct == 0.2
        await feed(app, "button", "MC:TOGGLE")
        strat = app.strategies[(PAIR, "1h")]
        strat.replay(
            [{"open": i, "high": i + 1, "low": i - 1, "close": i, "closed_at": i * 3600000 - 1} for i in range(10, 211)]
        )
        saved_indicators = json.loads(encode(strategy_state(strat)))
        pos = await open_simulated(app)
        assert pos.meta["qty"] == 2
        assert app._paper_available() == pytest.approx(800)
        await app._on_tick_price(PAIR, 100.4, None, None)
        assert pos.meta["tp1_done"] and not pos.meta["tp2_done"]
        balance = app._paper_get_balance()
        assert balance == pytest.approx(1000 + (0.4 - 0.2004) * 1.2)
        assert app.paper.db.revision > 1
        await feed(app, "/estado")
        assert "bloqueadas" in offline.await_args.args[0].text
        assert "Intraday" in offline.await_args.args[0].text
        assert "Último cierre de 1h" in offline.await_args.args[0].text
        assert "1h / 4h / 12h" in offline.await_args.args[0].text
    finally:
        await stop(app, first)

    app = simulation(dsn)
    second = await boot(app)
    try:
        assert app.paper._restored
        assert app._paper_get_balance() == pytest.approx(balance)
        assert app.get_symbol_dependency_profile(PAIR) == "Intraday"
        assert app.get_entry_root(PAIR) == "1h"
        assert app.notifier.user_market_updates_enabled[ADMIN]
        assert app.cfg.order_pct == 0.2
        assert strategy_state(app.strategies[(PAIR, "1h")]) == saved_indicators
        assert app.alerts.list_rules(ADMIN)[0].anchor_price == 100
        recovered = app._get_pm_for(ADMIN).get_open(PAIR, "1h")
        assert recovered.reference == pos.reference and recovered.meta == pos.meta
        await app._on_tick_price(PAIR, 100.4, None, None)
        assert app._paper_get_balance() == pytest.approx(balance)
        await app._on_tick_price(PAIR, 102.2, None, None)
        assert recovered.meta["tp2_done"]
        assert app.alerts.list_rules(ADMIN)[0].anchor_price == 102.2
        await app._on_tick_price(PAIR, 101.5, None, None)
        assert not app._get_open_positions_for_chat(ADMIN)
        count, events = await app.paper.db.history(1, 5)
        assert count == 1 and events[0]["reason"] == "TRAIL_STOP"
        expected = 1000 + events[0]["pnl_net"]
        assert app._paper_get_balance() == pytest.approx(expected)
        rows = list(csv.DictReader(io.StringIO((await export_csv(app.paper.db, "")).decode("utf-8-sig"))))
        assert [row["evento"] for row in rows] == ["OPEN", "TP1", "TP2", "CLOSE"]
        assert {row["posicion"] for row in rows} == {pos.reference}
        assert sum(float(r["resultado_tramo"]) for r in rows) == pytest.approx(expected - 1000)
        assert sum(float(r["comision_tramo"]) for r in rows) == pytest.approx(events[0]["fees"])
        await feed(app, "/exportar")
        assert offline.await_args.args[0].document.data.startswith(b"\xef\xbb\xbf")
        await feed(app, "/informe")
        assert "1 cierre · 1 positivo" in offline.await_args.args[0].text
        await feed(app, "/informe 2026-99")
        assert "AAAA-MM" in offline.await_args.args[0].text
    finally:
        await stop(app, second)

    app = simulation(dsn)
    third = await boot(app)
    try:
        assert app._paper_get_balance() == pytest.approx(expected)
        assert app._is_reentry_blocked(PAIR, "1h", "BUY")
        assert not app._get_open_positions_for_chat(ADMIN)
        assert app._get_stats_for_chat(ADMIN)[PAIR]["1h"]["long"]["pos"] == 1
        assert app.alerts.list_rules(ADMIN)[0].anchor_price == 102.2
        await feed(app, "🕘 Hist")
        assert "total 1" in offline.await_args.args[0].text
        await feed(app, "/stop")
        assert not app.stream_refs and not app.symbol_refs
    finally:
        await stop(app, third)

    app = simulation(dsn, True)
    fourth = await boot(app)
    try:
        assert not app.notifier.chat_ids and not app.stream_refs and not app.alerts.list_rules(ADMIN)
        assert (await app.paper.db.history(1, 5))[0] == 1
    finally:
        await stop(app, fourth)


async def test_manual_close_reconnect_and_alerts(dsn, offline):
    app = simulation(dsn, True, order_pct=0.1)
    task = await boot(app)
    try:
        await open_simulated(app)
        db = app.paper.db
        db._notify = AsyncMock()
        async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as other:
            await other.execute("SELECT pg_terminate_backend(%s)", (db._conn.info.backend_pid,))
        async with asyncio.timeout(10):
            event = await app.tg_close_position(ADMIN, PAIR, "1h", 101, int(time.time()))
        assert event["reason"] == "MANUAL" and event["pnl_net"] == pytest.approx(0.799)
        assert (await db.history(1, 5))[0] == 1
        assert db.available.is_set()
        await open_simulated(app)
        await app._on_tick_price(PAIR, 100.6, None, None)
        strat = app.strategies[(PAIR, "1h")]
        strat.close_long = True
        await app._notify_close_to_users(PAIR, "1h", 100.7, int(time.time() * 1000), strat)
        total, closes = await db.history(1, 5)
        assert total == 2 and closes[0]["reason"] == "CLOSE_CONDITION"
        assert db._notify.await_count in (0, 2)
    finally:
        await stop(app, task)


async def test_transaction_rolls_back_duplicate_and_lock_guard(dsn):
    db = PaperDatabase(dsn, AsyncMock())
    assert await db.load(True) is None
    other = PaperDatabase(dsn, AsyncMock())
    with pytest.raises(SessionConflict):
        await other.load(True)
    now = datetime.now(UTC)
    await db.save(Checkpoint(now, '{"balance":1000}', None, (), (1000, 1000, 0)))
    event = ("a", "CLOSE", PAIR, "1h", 999, -1, 0.1, "{}")
    with pytest.raises(RuntimeError):
        await db.save(Checkpoint(now, '{"balance":999}', None, (event, event), (999, 999, 0)))
    await db.close()
    reader = PaperDatabase(dsn, AsyncMock())
    state, _, _ = await reader.load(False)
    assert state["balance"] == 1000
    assert (await reader.history(1, 5))[0] == 0
    await reader.close()


async def test_reports_cross_month_delayed_delivery_and_unlimited_history(dsn):
    db = PaperDatabase(dsn, AsyncMock())
    await db.load(True)
    start, end = month_bounds("2026-12")
    await db.save(Checkpoint(start, "{}", None, (), (1000, 1000, 0)))
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
        await conn.execute("UPDATE paper_session SET created_at=%s", (start,))
        await conn.execute(
            """INSERT INTO paper_events
            (occurred_at,reference,kind,symbol,timeframe,balance,delta,fees,payload)
            SELECT %s,g::text,'CLOSE','BTCUSDT','1h',1000+g,1,.1,jsonb_build_object('outcome','POS','seq',g)
            FROM generate_series(1,305) g""",
            (start,),
        )
    await db.save(Checkpoint(end - timedelta(seconds=1), "{}", None, (), (1305, 1305, 0)))
    await db.save(Checkpoint(end, "{}", None, (), (1305, 1200, 1)))
    page = await db.history(61, 5)
    assert page[0] == 305 and page[1][-1]["seq"] == 1
    text = await report(db, "2026-12")
    assert "305 cierres" in text and "+30.50%" in text
    assert "-8.05%" in await report(db, "2027-01")
    sender = AsyncMock(side_effect=TimeoutError)
    with pytest.raises(TimeoutError):
        await deliver_due(db, end, sender)
    await db.close()
    db = PaperDatabase(dsn, AsyncMock())
    await db.load(False)
    sender = AsyncMock()
    await deliver_due(db, end, sender)
    await deliver_due(db, end, sender)
    sender.assert_awaited_once_with(text)
    await db.close()


async def test_daily_archive_verified_and_restorable_without_overwriting(dsn, offline, monkeypatch):
    from botocore.exceptions import ClientError

    app = simulation(dsn, True, order_pct=0.1)
    task = await boot(app)
    try:
        pos = await open_simulated(app)
        await app._on_tick_price(PAIR, 100.4, None, None)
        await app.paper.db.incident("Corte de prueba\n🟢")
        original = await export_csv(app.paper.db, "")
        stored = {}
        client = MagicMock()

        def put(**args):
            stored["data"] = args["Body"].read()
            stored["meta"] = args["Metadata"]

        def get(**args):
            if not stored:
                raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
            return {"Body": io.BytesIO(stored["data"]), "Metadata": stored["meta"]}

        client.get_object.side_effect = get
        client.put_object.side_effect = put
        monkeypatch.setattr(backup, "bucket_client", lambda: client)
        monkeypatch.setenv("PAPER_BACKUP_BUCKET", "local")
        day = datetime.now(UTC).date()
        info = await asyncio.to_thread(backup.ensure_daily, dsn, day)
        assert info == await asyncio.to_thread(backup.ensure_daily, dsn, day)
        assert client.put_object.call_count == 1
        with pytest.raises(ValueError, match="vacía"):
            backup.restore_archive(dsn, io.BytesIO(stored["data"]))
        async with local_db() as target:
            assert backup.restore_archive(target, io.BytesIO(stored["data"])) == info["revision"]
            clone = simulation(target)
            await clone.paper.load()
            assert clone._paper_get_balance() == pytest.approx(app._paper_get_balance())
            assert clone._get_open_positions_for_chat(ADMIN)[0].reference == pos.reference
            assert await export_csv(clone.paper.db, "") == original
            assert clone._get_open_positions_for_chat(ADMIN)[0].meta["tp1_done"]
            await clone.tg_close_position(ADMIN, PAIR, "1h", 101, int(time.time()))
            assert (await clone.paper.db.history(1, 5))[0] == 1
            await clone.shutdown()
        stored["data"] += b"corruption"
        with pytest.raises(ValueError, match="verificación"):
            await asyncio.to_thread(backup.ensure_daily, dsn, day)
    finally:
        await stop(app, task)


async def test_hand_over_without_two_writers(dsn):
    a = PaperDatabase(dsn, AsyncMock())
    await a.load(True)
    instant = datetime.now(UTC)
    await a.save(Checkpoint(instant, '{"balance":1000}', None, (), None))
    b = PaperDatabase(dsn, AsyncMock())
    ready = asyncio.Event()
    b.on_standby = lambda state: ready.set()
    switching = asyncio.create_task(b.load(False))
    await asyncio.wait_for(ready.wait(), 3)
    assert not switching.done()
    await a.save(Checkpoint(instant, '{"balance":1002}', None, (), None))
    await a.close()
    state, _, _ = await asyncio.wait_for(switching, 5)
    assert state["balance"] == 1002 and b.revision == 2
    await b.close()


async def test_commit_ack_lost_while_saving_trade(dsn, monkeypatch):
    notify = AsyncMock()
    db = PaperDatabase(dsn, notify)
    await db.load(True)
    transaction = psycopg.AsyncConnection.transaction
    attempts = 0

    @asynccontextmanager
    async def lose_first_ack(conn, *args, **kwargs):
        nonlocal attempts
        async with transaction(conn, *args, **kwargs) as tx:
            yield tx
        attempts += 1
        if attempts == 1:
            raise psycopg.OperationalError("Se perdió la respuesta al COMMIT")

    monkeypatch.setattr(psycopg.AsyncConnection, "transaction", lose_first_ack)
    event = ("a", "CLOSE", PAIR, "1h", 999, -1, 0.1, "{}")
    await asyncio.wait_for(db.save(Checkpoint(datetime.now(UTC), '{"balance":999}', None, (event,), (999, 999, 0))), 8)
    assert attempts == 2 and notify.await_count == 2
    assert db.available.is_set() and db.revision == 1
    assert (await db.history(1, 5))[0] == 1
    await db.close()


async def test_abrupt_exit_keeps_committed_position_without_shutdown(dsn):
    code = """
import asyncio, os, sys
from bot.app import App
from bot.config import Config

async def main():
    app = App(Config(telegram_token="123456:example-token", tg_admin_chat_id=42,
        order_pct=0.1, paper_bootstrap=True, paper_database_url=sys.stdin.read(), auto_open_positions=True))
    await app.paper.load()
    meta = app._entry_metadata("BTCUSDT", "1h", {"price":100, "type":"BUY"}, {}, {}, 1)
    pos = app._get_pm_for(42).add("BTCUSDT", "long", None, None, meta)
    await app.paper.checkpoint(({"symbol":pos.symbol,"type":"OPEN","reference":pos.reference,"meta":meta},))
    await app._process_price("BTCUSDT", 100.4, None, None, "test")
    os._exit(37)

from unittest.mock import AsyncMock
App._notify_trade_event = AsyncMock()
asyncio.run(main())
"""
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-c", code, stdin=asyncio.subprocess.PIPE, env={"PYTHON_DOTENV_DISABLED": "1"}
    )
    try:
        await asyncio.wait_for(proc.communicate(dsn.encode()), 30)
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    assert proc.returncode == 37
    clone = simulation(dsn)
    try:
        await clone.paper.load()
        pos = clone._get_open_positions_for_chat(ADMIN)[0]
        assert pos.meta["tp1_done"] and pos.meta["qty_remain"] == pytest.approx(0.4)
        assert clone._paper_get_balance() == pytest.approx(1000 + (0.4 - 0.2004) * 0.6)
        assert (await export_csv(clone.paper.db, "")).count(pos.reference.encode()) == 2
    finally:
        await clone.shutdown()


async def test_year_of_equity_monthly_delivery_and_restore(dsn):
    """Un año no bisiesto con una observación cada cinco minutos y sus doce informes."""
    db = PaperDatabase(dsn, AsyncMock())
    await db.load(True)
    year = datetime(2027, 1, 1, tzinfo=UTC)
    end = datetime(2028, 1, 1, tzinfo=UTC)
    await db.save(Checkpoint(year, '{"balance":1000}', None, (), None))
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
        await conn.execute("UPDATE paper_session SET created_at=%s", (year,))
        await conn.execute(
            """INSERT INTO paper_equity(observed_at,balance,equity,positions)
            SELECT %s::timestamptz + n * interval '5 minutes', 1000, 1000 + sin(n/60.0)*20, 1
            FROM generate_series(0,105119) n""",
            (year,),
        )
    try:
        sender = AsyncMock()
        await deliver_due(db, end, sender)
        assert sender.await_count == 12
        assert "2027-01" in sender.await_args_list[0].args[0]
        assert "2027-12" in sender.await_args_list[-1].args[0]
        archive = io.BytesIO()
        await asyncio.to_thread(backup.create_archive, dsn, archive)
        async with local_db() as target:
            await asyncio.to_thread(backup.restore_archive, target, archive)
            async with await psycopg.AsyncConnection.connect(target) as clone:
                row = await (
                    await clone.execute(
                        """SELECT count(*), min(observed_at), max(observed_at),
                        (SELECT count(*) FROM paper_reports WHERE sent_at IS NOT NULL) FROM paper_equity"""
                    )
                ).fetchone()
                assert row == (105120, year, end - timedelta(minutes=5), 12)
    finally:
        await db.close()


async def test_change_initial_capital_once_without_profit_or_erasure(dsn, offline):
    app = simulation(dsn, True, order_pct=0.1)
    first = await boot(app)
    await stop(app, first)
    app = simulation(dsn, fake_capital_usdt=10000, paper_initial_capital_from=1000)
    task = await boot(app)
    try:
        adjustment = app.paper.initial_adjustment
        assert adjustment["from"] == 1000 and adjustment["to"] == 10000
        assert app._paper_get_balance() == 10000
        async with await psycopg.AsyncConnection.connect(dsn) as reader:
            balances = await (
                await reader.execute("SELECT DISTINCT balance FROM paper_equity ORDER BY balance")
            ).fetchall()
            assert balances == [(1000,), (10000,)]
        label = datetime.now(UTC).strftime("%Y-%m")
        summary = await report(app.paper.db, label)
        assert "+0.00%" in summary and "10,000.0000 → 10,000.0000" in summary
        pos = await open_simulated(app)
        assert pos.meta["quote_usdt"] == 1000
        await app._on_tick_price(PAIR, 100.4, None, None)
        balance = app._paper_get_balance()
        assert balance > 10000
    finally:
        await stop(app, task)

    app = simulation(dsn, fake_capital_usdt=10000, paper_initial_capital_from=1000)
    task = await boot(app)
    try:
        assert app._paper_get_balance() == balance
        assert app.paper.initial_adjustment == adjustment
        assert app._get_open_positions_for_chat(ADMIN)[0].meta["tp1_done"]
    finally:
        await stop(app, task)


async def test_initial_capital_cannot_overwrite_open_position(dsn, offline):
    app = simulation(dsn, True, order_pct=0.1)
    first = await boot(app)
    try:
        pos = await open_simulated(app)
    finally:
        await stop(app, first)
    app = simulation(dsn, fake_capital_usdt=10000, paper_initial_capital_from=1000)
    task = await boot(app)
    try:
        assert not app.paper.initial_adjustment and app._paper_get_balance() == 1000
        assert app._get_open_positions_for_chat(ADMIN)[0].reference == pos.reference
    finally:
        await stop(app, task)


async def simulate_bar(app, direction, price):
    """Recorre el flujo de velas y las dos confirmaciones con una señal controlada."""
    await app._on_tick_price(PAIR, price, None, None)
    root = app.strategies[(PAIR, "1h")]
    now = max(int(time.time() * 1000), (root.last_closed_at or 0) + 1)
    if root.last_closed_at is None:
        root.last_closed_at = now - 3600000
    for (_, tf), strat in app.strategies.items():
        strat.last_cond_long = direction == "BUY"
        strat.last_cond_short = direction == "SELL"
        strat.last_condition = {"price": price, "ema_slow": 99 if direction == "BUY" else 101}
        if tf != "1h":
            strat.last_closed_at = now
    root.close_long = direction == "SELL"
    root.close_short = direction == "BUY"

    def signal(bar):
        root.last_closed_at = bar["closed_at"]
        return {"type": direction, "price": price, "closed_at": now, "interval": "1h", "symbol": PAIR}

    root.on_candle_close = signal
    queue = app.kline_queues[(PAIR, "1h")]
    await queue.put((PAIR, "60", price, price + 1, price - 1, price, now))
    await asyncio.wait_for(queue.join(), 3)


@pytest.mark.parametrize("failures", [2, 9])
async def test_reversal_waits_for_a_rate_published_late(dsn, offline, monkeypatch, failures):
    """La vela y la tasa liquidada llegan casi a la vez. Un primer fallo no puede descartar la inversión."""
    monkeypatch.setattr("bot.paper.futures.ENTRY_WAITS", (0, 0, 0))
    options = dict(market="linear", order_pct=0.1, fake_capital_usdt=10000, futures_leverage=2)
    app = simulation(dsn, True, **options)
    task = await boot(app)
    try:
        await feed(app, "button", "MODE:BOTH")
        await simulate_bar(app, "BUY", 100)
        synchronize, calls = app.futures._synchronize, []

        async def late(entry, info):
            calls.append(entry)
            if len(calls) <= failures:
                raise MissingData("Tasa liquidada pendiente de publicación")
            return await synchronize(entry, info)

        monkeypatch.setattr(app.futures, "_synchronize", late)
        tell = AsyncMock(side_effect=lambda label, send: None)
        monkeypatch.setattr(app, "_tell", tell)
        await simulate_bar(app, "SELL", 100)
        sides = [p.side for p in app._get_open_positions_for_chat(ADMIN)]
        assert sides == (["short"] if failures == 2 else ["long"])
        assert sum(c.args[0] == "futuros" for c in tell.await_args_list) == (failures == 9), "Solo avisa si la descarta"
    finally:
        await stop(app, task)


async def test_database_notice_does_not_hold_the_database(dsn, offline):
    app = simulation(dsn, True)
    task = await boot(app)
    gate, notices = asyncio.Event(), []

    async def slow(message):
        notices.append(message)
        await gate.wait()

    app.paper.alert = slow
    try:
        db = app.paper.db
        async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as other:
            await other.execute("SELECT pg_terminate_backend(%s)", (db._conn.info.backend_pid,))
        await asyncio.wait_for(db.incident("prueba"), 6)
        assert db.available.is_set() and len(notices) == 1
        gate.set()
        assert await app.outbox.drain(2) and len(notices) == 2
    finally:
        gate.set()
        await stop(app, task)


@pytest.mark.parametrize("exit_mode", ["auto", "classic"])
@pytest.mark.parametrize("direction", ["BUY", "SELL"])
async def test_reversal_survives_prices_that_arrive_during_the_request(dsn, offline, monkeypatch, direction, exit_mode):
    """Un precio puede ejecutar la salida de la vela mientras Bybit responde. La entrada contraria no se pierde."""
    options = dict(market="linear", order_pct=0.1, fake_capital_usdt=10000, futures_leverage=2)
    app = simulation(dsn, True, exit_mode=exit_mode, **options)
    task = await boot(app)
    try:
        await feed(app, "button", "MODE:BOTH")
        await simulate_bar(app, direction, 100)
        (first,) = app._get_open_positions_for_chat(ADMIN)
        during = []

        async def filters(*args, **kwargs):
            await app._on_tick_price(PAIR, 100, None, None)
            during.append(first.open)
            return {"lotSizeFilter": {}}

        monkeypatch.setattr("bot.app.fetch_instrument_info", filters)
        await simulate_bar(app, "SELL" if direction == "BUY" else "BUY", 100)
        (second,) = app._get_open_positions_for_chat(ADMIN)
        assert during == [False] and second.side != first.side
        total, events = await app.paper.db.history(1, 5)
        assert total == 1 and events[0]["reason"] == "OPPOSITE_CONDITION"
    finally:
        await stop(app, task)


@pytest.mark.parametrize(("mode", "direction"), [("BUY", "BUY"), ("SELL", "SELL"), ("BOTH", "BUY"), ("BOTH", "SELL")])
async def test_linear_direction_and_reversals_with_persistence(dsn, offline, mode, direction):
    app = simulation(dsn, True, market="linear", order_pct=0.1, fake_capital_usdt=10000, futures_leverage=2)
    task = await boot(app)
    opposite = "BUY" if direction == "SELL" else "SELL"
    first_side = "long" if direction == "BUY" else "short"
    try:
        await feed(app, "button", "MODE:" + mode)
        assert app.cfg.trade_direction == mode
        if mode != "BOTH":
            await simulate_bar(app, opposite, 100)
            assert not app._get_open_positions_for_chat(ADMIN)
        await simulate_bar(app, direction, 100)
        (pos,) = app._get_open_positions_for_chat(ADMIN)
        assert pos.side == first_side and pos.meta["qty"] == 20
        estimated_close = 0.6 if first_side == "long" else 1.8
        assert app._paper_available() == pytest.approx(9000 - 1.2 - estimated_close)
        await simulate_bar(app, direction, 100)
        assert app._get_open_positions_for_chat(ADMIN) == [pos]
        new_price = 100.1 if direction == "BUY" else 99.9
        await simulate_bar(app, opposite, new_price)
        net = 2 - (100 + new_price) * 20 * app.cfg.fee_rate_linear
        assert app._paper_get_balance() == pytest.approx(10000 + net, abs=1e-6)
        total, events = await app.paper.db.history(1, 5)
        assert total == 1 and events[0]["reason"] == "OPPOSITE_CONDITION"
        rows = list(csv.DictReader(io.StringIO((await export_csv(app.paper.db, "")).decode("utf-8-sig"))))
        assert [r["evento"] for r in rows] == (["OPEN", "CLOSE", "OPEN"] if mode == "BOTH" else ["OPEN", "CLOSE"])
        if mode == "BOTH":
            assert rows[1]["fecha_utc"] == rows[2]["fecha_utc"]
            assert rows[1]["posicion"] != rows[2]["posicion"]
            assert rows[1]["lado"] != rows[2]["lado"]
        assert app.trader is None and not app.cfg.execute_orders
    finally:
        await stop(app, task)

    app = simulation(dsn)
    task = await boot(app)
    try:
        assert app.cfg.trade_direction == mode and app.cfg.market == "linear"
        assert app.notifier._mode_for_chat(ADMIN) == mode
        assert app._is_reentry_blocked(PAIR, "1h", direction)
        if mode == "BOTH":
            (reversed_pos,) = app._get_open_positions_for_chat(ADMIN)
            assert reversed_pos.side != first_side and reversed_pos.reference == rows[2]["posicion"]
            sized = multiple((10000 + net) * 0.2 / new_price, 0.001)
            assert reversed_pos.meta["margin_initial_usdt"] == pytest.approx(sized * new_price / 2)
        else:
            assert not app._get_open_positions_for_chat(ADMIN)
    finally:
        await stop(app, task)


async def test_spot_persistent_rejects_short_or_both_even_with_old_buttons(dsn, offline):
    app = simulation(dsn, True)
    task = await boot(app)
    try:
        for mode in ("BOTH", "SELL"):
            await feed(app, "button", "MODE:" + mode)
            assert app.cfg.trade_direction == "BUY"
            assert app.notifier._mode_for_chat(ADMIN) == "BUY"
        await simulate_bar(app, "SELL", 100)
        assert not app._get_open_positions_for_chat(ADMIN)
        await simulate_bar(app, "BUY", 100)
        assert app._get_open_positions_for_chat(ADMIN)[0].side == "long"
    finally:
        await stop(app, task)


async def test_daily_backup_after_adjustment_keeps_original_and_uses_latest(dsn, offline, monkeypatch):
    from botocore.exceptions import ClientError

    objects = {}
    client = MagicMock()

    def put(**args):
        assert args["Key"] not in objects
        objects[args["Key"]] = (args["Body"].read(), args["Metadata"])

    def get(**args):
        if args["Key"] not in objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        body, meta = objects[args["Key"]]
        return {"Body": io.BytesIO(body), "Metadata": meta}

    def listing(**args):
        return {"Contents": [{"Key": k} for k in objects if k.startswith(args["Prefix"])]}

    client.get_object.side_effect = get
    client.put_object.side_effect = put
    client.list_objects_v2.side_effect = listing
    monkeypatch.setattr(backup, "bucket_client", lambda: client)
    day = datetime.now(UTC).date()
    app = simulation(dsn, True)
    first = await boot(app)
    await stop(app, first)
    with monkeypatch.context() as env:
        env.setenv("PAPER_BACKUP_BUCKET", "local")
        original = backup.ensure_daily(dsn, day)
    app = simulation(dsn, fake_capital_usdt=10000, paper_initial_capital_from=1000)
    second = await boot(app)
    await stop(app, second)
    monkeypatch.setenv("PAPER_BACKUP_BUCKET", "local")
    adjusted = backup.ensure_daily(dsn, day, app.paper.initial_adjustment["revision"])
    assert adjusted["revision"] > original["revision"] and len(objects) == 2
    assert backup.ensure_daily(dsn, day) == adjusted
    assert client.put_object.call_count == 2
    with io.BytesIO() as data:
        assert backup.download(client, "local", day, data) == adjusted
        async with local_db() as target:
            backup.restore_archive(target, data)
            clone = simulation(target)
            try:
                await clone.paper.load()
                assert clone._paper_get_balance() == 10000
                assert clone.paper.initial_adjustment == app.paper.initial_adjustment
            finally:
                await clone.shutdown()


async def test_short_partial_exit_after_restart_keeps_fees_margin_and_trailing(dsn, offline):
    app = simulation(
        dsn, True, market="linear", trade_direction="SELL", fake_capital_usdt=10000, order_pct=0.1, futures_leverage=2
    )
    first = await boot(app)
    try:
        await simulate_bar(app, "SELL", 100)
        await app._on_tick_price(PAIR, 99.6, None, None)
        (pos,) = app._get_open_positions_for_chat(ADMIN)
        assert pos.side == "short" and pos.meta["tp1_done"] and not pos.meta["tp2_done"]
        assert pos.meta["qty_remain"] == 8 and pos.meta["trough"] == 99.6
        assert app._paper_available() == pytest.approx(app._paper_get_balance() - 400 - 0.48 - 0.72)
        initial = app._paper_get_balance()
        assert initial == pytest.approx(10000 + 12 * (0.4 - 199.6 * 0.0006))
    finally:
        await stop(app, first)

    app = simulation(dsn)
    task = await boot(app)
    try:
        (restored,) = app._get_open_positions_for_chat(ADMIN)
        assert restored.meta == pos.meta and restored.reference == pos.reference
        await app._on_tick_price(PAIR, 99.6, None, None)
        assert app._paper_get_balance() == pytest.approx(initial)
        await app._on_tick_price(PAIR, 99.2, None, None)
        assert restored.meta["tp2_done"] and restored.meta["qty_remain"] == 4
        await app._on_tick_price(PAIR, 99.7, None, None)
        assert not app._get_open_positions_for_chat(ADMIN)
        count, events = await app.paper.db.history(1, 5)
        assert count == 1 and events[0]["reason"] == "TRAIL_STOP"
        expected = initial + 4 * (0.8 - 199.2 * 0.0006) + 4 * (0.3 - 199.7 * 0.0006)
        assert app._paper_get_balance() == pytest.approx(expected, abs=1e-6)
        assert app._paper_available() == pytest.approx(expected, abs=1e-6)
        assert events[0]["pnl_net"] == pytest.approx(expected - 10000, abs=1e-6)
        assert app._get_stats_for_chat(ADMIN)[PAIR]["1h"]["short"]["pos"] == 1
        assert app._is_reentry_blocked(PAIR, "1h", "SELL")
    finally:
        await stop(app, task)


async def test_blank_database_never_starts_over_without_permission(dsn):
    db = PaperDatabase(dsn, AsyncMock())
    with pytest.raises(RuntimeError):
        await db.load(False)
    assert db.failed.is_set()
    async with await psycopg.AsyncConnection.connect(dsn) as reader:
        assert await (await reader.execute("SELECT to_regclass('paper_session')")).fetchone() == (None,)
    await db.close()


@pytest.fixture
def settlement(monkeypatch, offline):
    """El tiempo de mercado es independiente del reloj de Telegram y del proceso."""
    t = int(datetime.now(UTC).replace(day=12, hour=8, minute=0, second=0, microsecond=0).timestamp() * 1000)
    state = {"now": t - 500, "cut": t, "rates": {t: 0.001}, "bars": {}, "calls": []}
    monkeypatch.setattr("bot.paper.futures.now_ms", lambda: state["now"])

    async def rates(self, symbol, start, end):
        state["calls"].append((symbol, start, end))
        return {when: r for when, r in state["rates"].items() if start <= when <= end}

    async def bars(self, symbol, start, end):
        return {t: state["bars"].get(t, Bar(100, 100, 100, 100)) for t in range(start, end + MINUTE, MINUTE)}

    monkeypatch.setattr(PublicFutures, "rates", rates)
    monkeypatch.setattr(PublicFutures, "bars", bars)
    return state


async def ledger(app):
    return list(csv.DictReader(io.StringIO((await export_csv(app.paper.db, "")).decode("utf-8-sig"))))


@pytest.mark.parametrize(("direction", "sign"), [("BUY", 1), ("SELL", -1)])
async def test_settled_funding_partial_restart_and_close(dsn, offline, settlement, direction, sign):
    app = simulation(
        dsn,
        True,
        market="linear",
        trade_direction=direction,
        order_pct=0.1,
        fake_capital_usdt=10000,
        futures_leverage=2,
    )
    task = await boot(app)
    t = settlement["cut"]
    try:
        await simulate_bar(app, direction, 100)
        (p,) = app._get_open_positions_for_chat(ADMIN)
        assert p.meta["funding_next_ms"] == t
        with pytest.raises(ValueError, match="Cierra"):
            await app.tg_set_margin_mode("cross", "paper")
        assert app.cfg.futures_margin_mode == "isolated"
        # Una carrera entre los consumidores no puede duplicar el cobro.
        settlement["now"] = t + 10
        await asyncio.gather(app.futures.sync(), app.futures.sync(), app._on_tick_price(PAIR, 100, None, None))
        assert app._paper_get_balance() == pytest.approx(10000 - sign * 2)
        assert len(settlement["calls"]) == 1
        await app._on_tick_price(PAIR, 100 + sign * 0.4, None, None)
        assert p.meta["qty_remain"] == 8
        await feed(app, "/estado")
        assert "Liquidación estimada" in offline.await_args.args[0].text
        await feed(app, "📂 Trades")
        assert "Financiación acumulada" in offline.await_args.args[0].text
        assert p.meta["funding_usdt"] == -2 * sign
        prior = app._paper_get_balance()
    finally:
        await stop(app, task)

    # Dos vencimientos durante un corte, tasas de signo distinto y marcas distintas al último precio.
    settlement["now"] = t + 2 * HOUR + 50
    settlement["rates"].update({t + HOUR: -0.001, t + 2 * HOUR: 0.0002})
    settlement["bars"][t + HOUR] = Bar(101, 102, 100, 101)
    settlement["bars"][t + 2 * HOUR] = Bar(99, 100, 98, 99)
    app = simulation(dsn)
    task = await boot(app)
    try:
        assert await app.futures.sync()
        (pos,) = app._get_open_positions_for_chat(ADMIN)
        assert pos.reference == p.reference and pos.meta["funding_count"] == 3
        assert app._paper_get_balance() == pytest.approx(prior + sign * (0.808 - 0.1584))
        net_funding = sign * (-2 + 0.808 - 0.1584)
        assert pos.meta["funding_usdt"] == pytest.approx(net_funding)
        event = await app.tg_close_position(ADMIN, PAIR, "1h", 100, t + 2 * HOUR + 60)
        expected = 4.8 - (12 * (200 + sign * 0.4) + 8 * 200) * 0.0006 + net_funding
        assert event["pnl_net"] == pytest.approx(expected)
        assert app._paper_get_balance() == pytest.approx(10000 + expected)
        assert f"{net_funding:+.8f}" in app.notifier.fmt_close(event)
        rows = await ledger(app)
        assert [r["evento"] for r in rows] == ["OPEN", "FUNDING", "TP1", "FUNDING", "FUNDING", "CLOSE"]
        payments = [r for r in rows if r["evento"] == "FUNDING"]
        assert [float(r["cantidad"]) for r in payments] == [20, 8, 8]
        assert [float(r["precio_marca"]) for r in payments] == [100, 101, 99]
        assert [int(datetime.fromisoformat(r["fecha_utc"]).timestamp() * 1000) for r in payments] == [
            t,
            t + HOUR,
            t + 2 * HOUR,
        ]
        assert sum(float(r["resultado_tramo"]) for r in rows) == pytest.approx(expected)
        assert sum(float(r["comision_tramo"]) for r in rows) == pytest.approx(event["fees"])
        await feed(app, "/informe")
        text = offline.await_args.args[0].text
        assert "3 movimientos" in text and f"{net_funding:+.8f}" in text
        assert not app.cfg.execute_orders and app.trader is None
        assert (await app.paper.db.history(1, 5))[0] == 1
    finally:
        await stop(app, task)


@pytest.mark.parametrize(("direction", "mark", "price"), [("BUY", 90.45, 90), ("SELL", 109.46, 110)])
async def test_mark_triggers_liquidation_without_trade_then_persists(dsn, offline, settlement, direction, mark, price):
    app = simulation(
        dsn,
        True,
        market="linear",
        trade_direction=direction,
        order_pct=0.1,
        fake_capital_usdt=10000,
        futures_leverage=10,
    )
    task = await boot(app)
    try:
        await simulate_bar(app, direction, 100)
        (p,) = app._get_open_positions_for_chat(ADMIN)
        when = settlement["now"] + 5
        await app._on_mark_price(PAIR, mark, settlement["cut"], when)
        assert not p.open and not app._get_open_positions_for_chat(ADMIN)
        assert app.last_prices[PAIR] == 100
        assert app._is_reentry_blocked(PAIR, "1h", direction)
        count, events = await app.paper.db.history(1, 3)
        assert count == 1 and events[0]["reason"] == "LIQUIDATION"
        assert events[0]["mark"] == mark and events[0]["exit"] == price
        assert app._paper_get_balance() == pytest.approx(9000 - 100 * (100 + price) * 0.0006)
        assert not await app.tg_set_execute_orders(True)
        assert not app.cfg.execute_orders and app.trader is None
        expected = app._paper_get_balance()
    finally:
        await stop(app, task)
    app = simulation(dsn)
    task = await boot(app)
    try:
        settlement["now"] = settlement["cut"] + 200
        await app._on_mark_price(PAIR, mark, settlement["cut"] + HOUR, settlement["now"])
        assert [r["evento"] for r in await ledger(app)] == ["OPEN", "CLOSE"]
        assert app._paper_get_balance() == pytest.approx(expected)
        text, _ = await app.notifier._render_history_page(ADMIN, 1)
        assert "Liquidación simulada" in text and "Marca de activación" in text
        text = await report(app.paper.db, datetime.now(UTC).strftime("%Y-%m"))
        assert "Liquidaciones   1 totales" in text
    finally:
        await stop(app, task)


async def test_pending_rate_preserves_remain_and_defers_manual_close(dsn, offline, settlement):
    t = settlement["cut"]
    app = simulation(dsn, True, market="linear", order_pct=0.1, fake_capital_usdt=10000, futures_leverage=2)
    task = await boot(app)
    try:
        p = await open_simulated(app)
        settlement["rates"].clear()
        settlement["now"] = t + 1
        await app._on_tick_price(PAIR, 102, None, None)
        assert app.futures.pending and app._paper_get_balance() == 10000
        assert p.meta["qty_remain"] == 20 and not p.meta.get("tp1_done")
        with pytest.raises(ValueError, match="pendiente"):
            await app.tg_close_position(ADMIN, PAIR, "1h", 101, t + 2)
        assert [r["evento"] for r in await ledger(app)] == ["OPEN"]
        settlement["now"] += 3000
        settlement["rates"][t] = 0.002
        event = await app.tg_close_position(ADMIN, PAIR, "1h", 101, t + 3100)
        assert event["funding"] == -4 and not app.futures.pending
        assert [r["evento"] for r in await ledger(app)] == ["OPEN", "FUNDING", "CLOSE"]
        assert app._paper_get_balance() == pytest.approx(10000 + 20 - 20 * 201 * 0.0006 - 4)
    finally:
        await stop(app, task)


async def test_gap_mark_wick_liquidates_before_later_payment(dsn, offline, settlement):
    t = settlement["cut"]
    app = simulation(dsn, True, market="linear", order_pct=0.1, fake_capital_usdt=10000, futures_leverage=10)
    task = await boot(app)
    try:
        await open_simulated(app)
    finally:
        await stop(app, task)
    settlement["now"] = t + HOUR + 20
    settlement["rates"][t + HOUR] = -0.005
    settlement["bars"][t + MINUTE] = Bar(100, 105, 87, 101)
    app = simulation(dsn)
    task = await boot(app)
    try:
        assert await app.futures.sync()
        rows = await ledger(app)
        assert [r["evento"] for r in rows] == ["OPEN", "FUNDING", "CLOSE"]
        assert rows[2]["motivo"] == "LIQUIDATION" and float(rows[2]["precio_marca"]) == 87
        assert float(rows[2]["precio"]) == 90 and float(rows[1]["financiacion_tramo"]) == -10
        assert app._paper_get_balance() == pytest.approx(9000 - 11.4 - 10)
    finally:
        await stop(app, task)


async def test_migrate_v1_ledger_unique_settlements_and_restore_archive(dsn):
    from bot.paper.database import SCHEMA

    # Las copias v1 y la tabla anterior tienen exactamente diez columnas en este orden.
    old = (
        SCHEMA.split("DO $migration$")[0]
        .replace("kind text NOT NULL,", "kind text NOT NULL CHECK (kind IN ('OPEN','TP1','TP2','CLOSE')),")
        .replace("payload jsonb NOT NULL", "payload jsonb NOT NULL, UNIQUE (reference, kind)")
    )
    async with await psycopg.AsyncConnection.connect(dsn) as conn:
        await conn.execute(old)
        await conn.execute("""INSERT INTO paper_session (id,revision,write_id,state)
          VALUES(1,14,gen_random_uuid(),'{"balance":10000}')""")
        await conn.execute("""INSERT INTO paper_events
           (occurred_at,reference,kind,symbol,timeframe,balance,delta,fees,payload)
           VALUES(now(),'legacy','OPEN','BTCUSDT','1h',10000,0,0,'{}')""")
    db = PaperDatabase(dsn, AsyncMock())
    state, _, _ = await db.load(False)
    assert db.revision == 14 and state["balance"] == 10000
    now = datetime.now(UTC)
    first, second = (int(now.timestamp() * 1000) - k * HOUR for k in (2, 1))
    events = tuple(
        ("legacy", "FUNDING", PAIR, "1h", cash, -1, 0, encode({"effective_ms": ms}))
        for ms, cash in [(first, 9999), (second, 9998)]
    )
    await db.save(Checkpoint(now, '{"balance":9998}', None, events, None))
    with pytest.raises(RuntimeError):
        await db.save(Checkpoint(now, '{"balance":9997}', None, (events[-1],), None))
    await db.close()

    async with local_db() as target:
        f = io.BytesIO()
        await asyncio.to_thread(backup.create_archive, dsn, f)
        assert await asyncio.to_thread(backup.restore_archive, target, f) == 15
        reader = PaperDatabase(target, AsyncMock())
        restored, _, _ = await reader.load(False)
        assert restored["balance"] == 9998
        async with await psycopg.AsyncConnection.connect(target) as conn:
            rows = await (await conn.execute("SELECT kind,delta FROM paper_events ORDER BY seq")).fetchall()
            assert rows == [("OPEN", 0), ("FUNDING", -1), ("FUNDING", -1)]
            with pytest.raises(psycopg.errors.UniqueViolation):
                await conn.execute("""INSERT INTO paper_events
                  (occurred_at,reference,kind,symbol,timeframe,balance,delta,fees,payload)
                  VALUES(now(),'legacy','OPEN','BTCUSDT','1h',9998,0,0,'{}')""")
        await reader.close()


async def test_mark_falls_and_recovers_while_payment_is_pending_across_restart(dsn, offline, settlement):
    t = settlement["cut"]
    app = simulation(dsn, True, market="linear", order_pct=0.1, fake_capital_usdt=10000, futures_leverage=10)
    task = await boot(app)
    try:
        p = await open_simulated(app)
        settlement["rates"].clear()
        settlement["now"] = t + 10
        assert not await app.futures.sync()
        for dt, mark in [(20, 88), (30, 99.9)]:
            settlement["now"] = t + dt
            await app._on_mark_price(PAIR, mark, t + HOUR, t + dt)
        assert p.open and app.futures.pending_marks[p.reference][1] == t + 20
    finally:
        await stop(app, task)
    settlement["now"] = t + 4000
    settlement["rates"][t] = 0.001
    app = simulation(dsn)
    task = await boot(app)
    try:
        assert await app.futures.sync()
        rows = await ledger(app)
        assert [r["evento"] for r in rows] == ["OPEN", "FUNDING", "CLOSE"]
        assert rows[-1]["motivo"] == "LIQUIDATION" and float(rows[-1]["precio_marca"]) == 88
        assert app._paper_get_balance() == pytest.approx(9000 - 11.4 - 10)
    finally:
        await stop(app, task)


async def test_funding_before_reversal_never_belongs_to_the_new_side(dsn, offline, settlement):
    t = settlement["cut"]
    app = simulation(
        dsn, True, market="linear", trade_direction="BOTH", order_pct=0.1, fake_capital_usdt=10000, futures_leverage=2
    )
    task = await boot(app)
    try:
        await simulate_bar(app, "BUY", 100)
        settlement["now"] = t + 10
        await simulate_bar(app, "SELL", 100.1)
        rows = await ledger(app)
        assert [r["evento"] for r in rows] == ["OPEN", "FUNDING", "CLOSE", "OPEN"]
        assert rows[0]["posicion"] == rows[1]["posicion"] == rows[2]["posicion"] != rows[3]["posicion"]
        (p,) = app._get_open_positions_for_chat(ADMIN)
        assert p.side == "short" and p.meta["funding_usdt"] == 0 and p.meta["funding_next_ms"] == t + HOUR
        assert app._paper_get_balance() == pytest.approx(10000 + 2 - 2 - 200.1 * 20 * 0.0006)
        settlement["rates"][t + HOUR] = 0.001
        settlement["now"] += HOUR
        assert await app.futures.sync()
        final = await ledger(app)
        assert final[-1]["posicion"] == p.reference and float(final[-1]["resultado_tramo"]) > 0
    finally:
        await stop(app, task)


async def test_mark_liquidates_in_the_boundary_minute_of_a_long_outage(dsn, offline, settlement):
    t = settlement["cut"]
    app = simulation(dsn, True, market="linear", order_pct=0.1, fake_capital_usdt=10000, futures_leverage=10)
    task = await boot(app)
    try:
        await open_simulated(app)
        settlement["now"] = t + 14 * HOUR
        settlement["rates"][t + 13 * HOUR] = 0.001
        # Primer minuto del segundo lote. No se puede omitir al cambiar de ventana.
        settlement["bars"][t + 12 * HOUR - MINUTE] = Bar(100, 105, 87, 101)
        assert not await app.futures.sync()
        assert await app.futures.sync()
        rows = await ledger(app)
        assert [r["evento"] for r in rows] == ["OPEN", "FUNDING", "CLOSE"]
        assert rows[-1]["motivo"] == "LIQUIDATION"
    finally:
        await stop(app, task)


async def test_forced_reduction_and_funding_survive_restart(dsn, offline, settlement, monkeypatch):
    tiered = Contract(0.01, 0.001, 0.001, 150, 5, 100, (Tier(1000, 0.005, 0, 100), Tier(10000, 0.02, 15, 20)))
    monkeypatch.setattr(PublicFutures, "contract", AsyncMock(return_value=tiered))
    app = simulation(dsn, True, market="linear", order_qty=20, fake_capital_usdt=10000, futures_leverage=10)
    t = settlement["cut"]
    task = await boot(app)
    try:
        p = await open_simulated(app)
        await app._on_mark_price(PAIR, 90.8, t, t - 250)
        assert p.open and p.meta["qty_remain"] == 11.013 and p.meta["reductions"] == 1
    finally:
        await stop(app, task)
    settlement["now"] = t + 1000
    app = simulation(dsn)
    task = await boot(app)
    try:
        (pos,) = app._get_open_positions_for_chat(ADMIN)
        assert pos.meta["funding_usdt"] == pytest.approx(-1.1013)
        closed = await app.tg_close_position(ADMIN, PAIR, "1h", 99, t + 1500)
        rows = await ledger(app)
        assert [r["evento"] for r in rows] == ["OPEN", "LIQ_PARTIAL", "FUNDING", "CLOSE"]
        assert sum(float(r["resultado_tramo"]) for r in rows) == pytest.approx(closed["pnl_net"])
        assert sum(float(r["comision_tramo"]) for r in rows) == pytest.approx(closed["fees"])
        assert app._paper_get_balance() == pytest.approx(10000 + closed["pnl_net"])
    finally:
        await stop(app, task)


@pytest.mark.parametrize("side", ["long", "short"])
async def test_lazybear_exit_survives_a_restart(dsn, offline, side):
    """El stop acercado, el mejor precio y una salida pendiente se guardan con la posición."""
    sign = 1 if side == "long" else -1
    options = dict(market="linear", trade_direction="BOTH", futures_leverage=5)
    app = simulation(dsn, True, **options)
    task = await boot(app)
    try:
        await app._on_tick_price(PAIR, 100, None, None)
        signal = {"type": "BUY" if sign > 0 else "SELL", "symbol": PAIR, "price": 100.0, "atr": 1.0, "interval": "1h"}
        signal |= {"ema_slow_raw": 100.0 - sign, "closed_at": int(time.time() * 1000)}
        app.notifier.user_modes[ADMIN] = "BOTH"
        strat = app.strategies[(PAIR, "1h")]
        await app._notify_signal_to_users(PAIR, "1h", signal, [ADMIN], strat)
        pos = app._get_pm_for(ADMIN).get_open(PAIR, "1h")
        assert pos.side == side and pos.meta["trail_stop"] == pytest.approx(100 - 3 * sign)
        await app._on_tick_price(PAIR, 100 + 5 * sign, None, None)
        setattr(strat, f"weak_{side}_at", signal["closed_at"] + 1)
        strat.last_closed_at = signal["closed_at"] + 1  # El estado solo se vuelve a codificar al cerrar una vela.
        app._mark_exits(PAIR, "1h", strat)
        await app.paper.checkpoint()
        await app.tg_set_exit_mode("classic")
        await app.paper.checkpoint()
    finally:
        await stop(app, task)

    app = simulation(dsn, **options)
    task = await boot(app)
    try:
        assert app.cfg.exit_mode == "classic"
        assert getattr(app.strategies[(PAIR, "1h")], f"weak_{side}_at") == signal["closed_at"] + 1
        again = app._get_pm_for(ADMIN).get_open(PAIR, "1h")
        assert again.meta["exit_tight"] and again.meta["trail_stop"] == pytest.approx(100 + 4 * sign)
        await app._on_tick_price(PAIR, 100 + 4.1 * sign, None, None)
        assert again.open
        await app._on_tick_price(PAIR, 100 + 3.9 * sign, None, None)
        assert not again.open
        _, events = await app.paper.db.history(1, 5)
        assert events[0]["reason"] == "TRAIL_STOP" and events[0]["pnl_net"] > 0
    finally:
        await stop(app, task)


async def test_peak_progress_is_saved_without_blocking_ticks(dsn, offline):
    app = simulation(dsn, True)
    task = await boot(app)
    try:
        await app._on_tick_price(PAIR, 100, None, None)
        signal = {"type": "BUY", "symbol": PAIR, "price": 100.0, "atr": 1.0, "interval": "1h", "ema_slow_raw": 99.0}
        signal["closed_at"] = int(time.time() * 1000)
        await app._notify_signal_to_users(PAIR, "1h", signal, [ADMIN], app.strategies[(PAIR, "1h")])
        revision = app.paper.db.revision
        for n in range(50):
            await app._on_tick_price(PAIR, 100 + n / 100, None, None)
        assert app.paper.db.revision <= revision + 1
        async with asyncio.timeout(4):
            while app.paper.db.revision == revision:
                await asyncio.sleep(0.02)
    finally:
        await stop(app, task)


async def test_dashboard_restart_retains_confirmed_messages_and_closed_positions(dsn, offline, unused_tcp_port):
    cfg = dict(
        web_enabled=True,
        web_port=unused_tcp_port,
        telegram_webapp_url="https://monitor.example.org",
        order_pct=0.1,
        exit_mode="classic",
    )
    app = simulation(dsn, True, **cfg)
    first = await boot(app)
    try:
        await open_simulated(app)
        await app._on_tick_price(PAIR, 102.2, None, None)
        await app._on_tick_price(PAIR, 101.5, None, None)
        journal = app.dashboard.journal
        async with asyncio.timeout(5):
            while not journal.loaded:
                await asyncio.sleep(0.01)
        state = snapshot(app, journal)
        assert len(state["history"]) == 1 and not state["positions"]
        assert state["bot"]["journalStored"]
        for i in range(LIMIT + 3):
            msg = Message.model_validate(
                dict(
                    message_id=i + 1,
                    date=int(time.time()),
                    text=f"Envío {i} {TOKEN}",
                    chat={"id": ADMIN, "type": "private"},
                )
            )
            journal._record("Texto", [msg])
            if i == 2:
                while journal._pending:
                    await asyncio.sleep(0.01)
        assert len(journal.messages) == LIMIT
    finally:
        await stop(app, first)

    app = simulation(dsn, **cfg)
    second = await boot(app)
    try:
        journal = app.dashboard.journal
        async with asyncio.timeout(5):
            while not journal.loaded:
                await asyncio.sleep(0.01)
        assert snapshot(app, journal)["history"] == state["history"]
        assert len(journal.messages) == LIMIT and journal.messages[0]["text"] == f"Envío {LIMIT + 2} [oculto]"
        assert journal.messages[-1]["text"] == "Envío 3 [oculto]"
        async with await psycopg.AsyncConnection.connect(dsn) as conn:
            assert await (await conn.execute("SELECT COUNT(*) FROM web_telegram")).fetchone() == (LIMIT,)
        assert not app.cfg.execute_orders and app.paper._restored
    finally:
        await stop(app, second)
