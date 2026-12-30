import asyncio
import json
import math
import time
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock

import pytest

from bot.app import App
from bot.config import Config
from bot.paper.monitor import MarketWatch
from bot.paper.reports import format_report, month_bounds
from bot.paper.session import encode
from bot.paper.state import restore, restore_strategy, seed_session, snapshot, strategy_state
from bot.positions import exits
from bot.positions.manager import PositionManager
from bot.strategy.realtime import StrategyRT
from bot.ws.public import PublicMux

ADMIN = 42
PAIR = "BTCUSDT"
TOKEN = "123456:example-token"


def test_railway_forces_paper(monkeypatch):
    monkeypatch.setenv("RAILWAY_SERVICE_ID", "test")
    cfg = Config(execute_orders=True, bybit_api_key="secret", bybit_api_secret="secret")
    assert cfg.paper_only and not cfg.execute_orders and not cfg.bybit_api_key and not cfg.bybit_api_secret
    assert cfg.execution_blocker()
    app = App(cfg)
    assert app.trader is None and not app._execution_allowed


def test_persistent_session_requires_owner_and_private_mode():
    cfg = Config(paper_database_url="postgresql://not-a-real-url", telegram_token=TOKEN)
    with pytest.raises(ValueError, match="privado"):
        App(cfg)
    assert "not-a-real-url" not in repr(cfg)
    cfg.tg_admin_chat_id = ADMIN
    with pytest.raises(ValueError, match="automáticas"):
        App(cfg)


def test_persistent_session_keeps_identity_and_settings():
    app = App(Config(telegram_token=TOKEN, tg_admin_chat_id=ADMIN, auto_open_positions=True))
    seed = {
        "plans": [{"symbol": PAIR, "profile": "Intraday", "root": "1h"}],
        "alerts": [{"id": "test", "symbol": PAIR, "kind": "percent", "value": 2, "anchor_price": 105.0}],
    }
    state = seed_session(app, app.notifier, seed)
    assert state["subscriptions"] == [(PAIR, "12h"), (PAIR, "1h"), (PAIR, "4h")]
    assert state["alerts"][0]["anchor_price"] == 105.0
    assert TOKEN not in encode(state)
    for k, v in (("owner", 999), ("testnet", True), ("version", 300), ("bot", "foreign")):
        with pytest.raises(ValueError):
            restore(app, app.notifier, {**state, k: v})
    state["settings"]["execute_orders"] = True
    state["settings"]["bybit_api_key"] = "forged"
    restore(app, app.notifier, state)
    assert not app.cfg.execute_orders and not app.cfg.bybit_api_key
    pos = app._get_pm_for(ADMIN).add(PAIR, "long", None, None, {"live": True})
    with pytest.raises(ValueError):
        snapshot(app, app.notifier)
    pos.open = False


@pytest.mark.parametrize("period", [14, 9])
def test_exact_indicator_resume_across_annual_run(period):
    def bar(index):
        price = 100 + 4 * math.sin(index / 13) + 2 * math.cos(index / 19)
        return {
            "open": price,
            "high": price + 1,
            "low": price - 1,
            "close": price,
            "closed_at": (index + 1) * 3600000 - 1,
        }

    continuous = StrategyRT(PAIR, "1h", strict_entry_lb=True, chandelier_period=period)
    continuous.replay([bar(i) for i in range(8760)])
    restored = restore_strategy(PAIR, "1h", json.loads(encode(strategy_state(continuous))))
    assert strategy_state(restored) == strategy_state(continuous)
    for index in range(8759, 8800):
        assert continuous.on_candle_close(bar(index)) == restored.on_candle_close(bar(index))
        assert continuous.last_condition == restored.last_condition
    assert strategy_state(restored) == strategy_state(continuous)


def test_removed_closed_positions_and_bounded_threads():
    pm = PositionManager()
    app = App(Config(telegram_token=TOKEN))
    for k in range(3000):
        pos = pm.add(PAIR, "long", None, None, {"interval": "1h", "entry": 100, "qty": 1})
        event = pm.close(PAIR, "1h", 101)
        assert not pos.open and event["reference"] == pos.reference
        app.notifier._remember_thread(ADMIN, str(k), k)
    assert not pm.positions and pm.get_stats()[PAIR]["1h"]["long"]["pos"] == 3000
    assert len(app.notifier._last_msg_by_chat_thread[ADMIN]) == 256


def test_month_utc_and_mark_to_market_drawdown():
    start, end = month_bounds("2026-12")
    assert end == datetime(2027, 1, 1, tzinfo=UTC)
    for invalid in ("2026-13", "2026-00", "26-12", "2026-1", "<b>"):
        with pytest.raises(ValueError):
            month_bounds(invalid)
    text = format_report(
        "2026-12",
        [(start, 100, 100, 0), (start, 100, 125, 1), (start, 100, 90, 1), (start, 108, 110, 1)],
        (4, 3, 3, 2, 1, 8.0, 1.2),
        1,
    )
    assert "28.00%" in text and "+10.00%" in text and "66.7%" in text
    assert "1.2000 USDT" in text and "+2.0000 USDT" in text and "1 abierta al final" in text
    assert "Sin valoraciones" in format_report("2026-12", [], (0,) * 7, 0)


async def test_stalled_channel_repaired_once_and_recovery_only_once():
    app = App(Config(paper_stale_seconds=60))
    mux = MagicMock()
    mux.has_failed_task.return_value = False
    mux.refresh = AsyncMock()
    app._muxes["spot"] = mux
    app.ticker_workers[PAIR] = MagicMock(topic="tickers.BTCUSDT")
    app.ticker_workers[PAIR].get_status.return_value = {"last_message_ago": 1}
    watch = MarketWatch(app)
    assert await watch.check() is None
    watch.started["tickers.BTCUSDT"] -= 61
    assert PAIR in await watch.check()
    assert await watch.check() is None
    mux.refresh.assert_awaited_once()
    watch.ticks[PAIR] = time.monotonic()
    assert "vuelven" in await watch.check()
    assert await watch.check() is None
    assert watch.allow_entry(PAIR, "1m", int(time.time() * 1000))
    assert not watch.allow_entry(PAIR, "1m", int(time.time() * 1000) - 61_000)
    assert not watch.allow_entry(PAIR, "15m", int(time.time() * 1000))
    app.ticker_workers[PAIR].get_status.return_value = {"last_message_ago": 75}
    assert not watch.fresh(PAIR)
    mux.has_failed_task.return_value = True
    with pytest.raises(RuntimeError, match="lector"):
        await watch.check()


async def test_mux_refresh_only_stale_channel():
    mux = PublicMux("spot")
    mux._ws = AsyncMock()
    mux._connected.set()
    topic = "tickers.BTCUSDT"
    mux._callbacks = {topic: [AsyncMock()], "other": [AsyncMock()]}
    mux._pending = {"old": (topic, 0.0)}
    mux._confirmed = {topic, "other"}
    await mux.refresh({topic, "removed"})
    sent = [json.loads(c.args[0]) for c in mux._ws.send.await_args_list]
    assert [s["op"] for s in sent] == ["unsubscribe", "subscribe"]
    assert all(s["args"] == [topic] for s in sent)
    assert mux._confirmed == {"other"} and len(mux._pending) == 1
    assert not any(isinstance(c, asyncio.Task) for c in mux._consumers.values())


async def test_missing_candle_repaired_while_ws_is_silent(monkeypatch):
    app = App(
        Config(telegram_token=TOKEN, tg_admin_chat_id=ADMIN, paper_database_url="offline", auto_open_positions=True)
    )
    app.paper.ready.set()
    app.paper.watch.limit = 0.02
    app.paper.db.incident = AsyncMock()
    app.paper.checkpoint = AsyncMock()
    key = PAIR, "1h"
    strat = app.strategies[key] = StrategyRT(*key)
    candles = [{"open": 100, "high": 105, "low": 99, "close": 104, "closed_at": n * 3600000 - 1} for n in range(1, 6)]
    strat.replay(candles[:1])
    assert not await app._apply_closed_history(*key, [candles[1], candles[3]])
    assert strat.last_closed_at == candles[0]["closed_at"]
    q = asyncio.Queue()
    monkeypatch.setattr("bot.app.CLOSE_GRACE", 0.02)

    async def api(*args, limit, **kwargs):
        if limit > 3:  # La consulta corta detecta el hueco y la larga lo completa.
            q.put_nowait("next")
        return candles

    monkeypatch.setattr("bot.app.fetch_ohlcv", api)
    assert await asyncio.wait_for(app._wait_for_bar(*key, q), 2) == "next"
    assert strat.last_closed_at == candles[-1]["closed_at"]
    assert not app._get_open_positions_for_chat(ADMIN)
    app.paper.db.incident.assert_awaited_once()
    app.paper.checkpoint.assert_awaited_once()
    app.paper.ready.clear()
    await app.shutdown()


def test_healthcheck_needs_a_recent_service_heartbeat(tmp_path, monkeypatch):
    import os

    from bot.paper import health

    monkeypatch.setattr(health, "PROBE", tmp_path / "heartbeat")
    health.beat()
    assert not health.healthy()
    monkeypatch.setenv("RAILWAY_SERVICE_ID", "simulation")
    health.beat()
    assert health.healthy()
    stale = time.time() - 160
    os.utime(health.PROBE, (stale, stale))
    assert not health.healthy()


def offline_session():
    app = App(
        Config(
            paper_database_url="postgresql://not-used",
            telegram_token=TOKEN,
            tg_admin_chat_id=ADMIN,
            auto_open_positions=True,
            market="spot",
        )
    )
    saved = []

    async def save(data):
        await asyncio.sleep(0.05)
        saved.append(data)

    app.paper.db.save = save
    app.paper.ready.set()
    return app, saved


def held(app, interval="1h", **extra):
    meta = dict(interval=interval, entry=100.0, qty=1, qty_init=1, qty_remain=1, category="spot", fee_rate=0.001)
    meta |= exits.setup("long", 100.0, 1.0, stop_atr=3, tight_atr=1, signal_at=1) | extra
    return app._get_pm_for(ADMIN).add(PAIR, "long", None, None, meta)


async def test_recovered_exit_is_marked_before_any_other_save(monkeypatch):
    """La vela no puede constar como vista sin la salida que provoca."""
    app, _ = offline_session()
    key, hour = (PAIR, "1h"), 3600000
    strategy = app.strategies[key] = StrategyRT(*key)
    rise = [
        dict(open=100 + n, high=102 + n, low=99 + n, close=101 + n, closed_at=(n + 1) * hour - 1) for n in range(150)
    ]
    strategy.replay(rise)
    fall = [
        dict(open=250 - 9 * n, high=251 - 9 * n, low=240 - 9 * n, close=241 - 9 * n, closed_at=(150 + n) * hour - 1)
        for n in range(1, 16)
    ]
    position, seen = held(app), []

    async def incident(_):
        seen.append((strategy.last_closed_at, position.meta.get("exit_due") is not None))

    app.paper.db.incident = incident
    assert await app._apply_closed_history(*key, fall)
    assert strategy.close_long and seen == [(fall[-1]["closed_at"], True)]


async def test_peak_during_a_grouped_save_is_saved_too(monkeypatch):
    app, saved = offline_session()
    real = asyncio.sleep
    monkeypatch.setattr("bot.paper.session.asyncio.sleep", lambda seconds: real(0.01 if seconds == 1 else seconds))
    position = held(app)
    position.meta["peak"] = 101.0
    app.paper.save_soon()
    await real(0.03)
    position.meta["peak"] = 110.0
    app.paper.save_soon()
    await real(0.2)
    peaks = [json.loads(data.state)["positions"][0]["meta"]["peak"] for data in saved]
    assert peaks == [101.0, 110.0]


async def test_block_reason_added_after_the_candle_is_saved():
    app, saved = offline_session()
    strategy = app.strategies[(PAIR, "1h")] = StrategyRT(PAIR, "1h")
    strategy.last_condition = {"symbol": PAIR}
    await app.paper.checkpoint()
    strategy.last_condition["waiting_reasons"] = ["Reentrada"]
    await app.paper.checkpoint()
    stored = json.loads(saved[-1].strategies)[f"{PAIR}:1h"]
    assert len(saved) == 2 and stored["values"]["last_condition"]["waiting_reasons"] == ["Reentrada"]
