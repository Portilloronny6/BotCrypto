"""Salida por pérdida de fuerza de LazyBear, en largos, cortos y BOTH."""

import asyncio
import math
import random
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from bot.app import App
from bot.config import Config
from bot.notify.telegram import TelegramNotifier
from bot.paper.margin import Contract, Margin, Tier
from bot.positions import exits
from bot.positions.manager import PositionManager
from bot.strategy.realtime import StrategyRT

SYMBOL = "BTCUSDT"
SIDES = [("long", 1), ("short", -1)]


def follow(manager, side="long", tf="1h", stop_atr=3.0, leverage=None, **extra):
    """Posición con entrada en 100 y ATR de 1."""
    meta = dict(interval=tf, entry=100.0, qty=10, qty_init=10, qty_remain=10, category="linear", fee_rate=0.001)
    meta |= exits.setup(side, 100.0, 1.0, stop_atr=stop_atr, tight_atr=1.0, signal_at=1000, leverage=leverage)
    return manager.add(SYMBOL, side, tp=None, sl=None, meta=meta | extra)


def candle(**flags):
    names = "close_long close_short last_cond_long last_cond_short".split()
    base = dict.fromkeys(names, False) | {"last_condition": {}, "weak_long_at": None, "weak_short_at": None}
    return SimpleNamespace(**base | flags)


@pytest.mark.parametrize(("side", "sign"), SIDES)
def test_stop_follows_best_price_and_never_loosens(side, sign):
    pm = PositionManager()
    position = follow(pm, side)
    stops = []
    for move in (0, 2, 5, 4, 3, 2.5):
        assert not pm.on_price(SYMBOL, 100 + sign * move)
        stops.append(sign * (position.meta["trail_stop"] - 100))
    assert stops == pytest.approx([-3, -1, 2, 2, 2, 2])
    (event,) = pm.on_price(SYMBOL, 100 + sign * 2)
    assert event["type"] == "TRAIL_STOP" and event["qty"] == 10 and event["qty_remain"] == 0
    assert "tp1_done" not in position.meta


@pytest.mark.parametrize(("side", "sign"), SIDES)
def test_weakness_tightens_without_closing(side, sign):
    pm = PositionManager()
    position = follow(pm, side)
    pm.on_price(SYMBOL, 100 + sign * 4)
    assert not exits.on_weakness(position.meta, side, None)
    assert not exits.on_weakness(position.meta, side, 1000), "La vela de la señal no cuenta"
    assert exits.on_weakness(position.meta, side, 2000)
    assert position.meta["trail_stop"] == pytest.approx(100 + sign * 3)
    assert not exits.on_weakness(position.meta, side, 3000)
    # Una falsa alarma deja que la operación siga ganando.
    assert not pm.on_price(SYMBOL, 100 + sign * 3.5)
    assert not pm.on_price(SYMBOL, 100 + sign * 8)
    (event,) = pm.on_price(SYMBOL, 100 + sign * 6.9)
    assert event["type"] == "TRAIL_STOP"


@pytest.mark.parametrize(("side", "sign"), SIDES)
def test_stop_uses_the_executable_side_of_the_book(side, sign):
    pm = PositionManager()
    follow(pm, side)
    book = {"bid": 97.0, "ask": 97.4} if sign > 0 else {"bid": 102.6, "ask": 103.0}
    assert pm.on_price(SYMBOL, 100 - sign * 2.8, **book)[0]["type"] == "TRAIL_STOP"


def test_mode_selection_and_unusable_atr():
    assert exits.resolve("auto", "15m") == "classic" and exits.resolve("auto", "1m") == "classic"
    assert {exits.resolve("auto", tf) for tf in ("1h", "2h", "4h", "12h", "1d")} == {"lazybear"}
    assert exits.resolve("lazybear", "5m") == "lazybear" and exits.resolve("classic", "1d") == "classic"
    for atr in (None, 0, float("nan"), -1):
        assert exits.setup("long", 100, atr, stop_atr=3, tight_atr=1, signal_at=0) == {}
    with pytest.raises(ValueError):
        Config(exit_mode="other").validate()
    with pytest.raises(ValueError):
        Config(exit_stop_atr=1, exit_tight_atr=2).validate()


@pytest.mark.parametrize(("side", "sign"), SIDES)
def test_initial_stop_stays_inside_isolated_liquidation(side, sign):
    wide = exits.setup(side, 100, 5, stop_atr=3, tight_atr=1, signal_at=0, leverage=10)
    assert wide["trail_stop"] == pytest.approx(100 - sign * 8)
    pm = PositionManager()
    meta = dict(interval="4h", entry=100.0, qty=1, category="linear") | wide
    position = pm.add(SYMBOL, side, tp=None, sl=None, meta=meta)
    pm.on_price(SYMBOL, 100 + sign)
    assert position.meta["trail_stop"] == pytest.approx(100 - sign * 8), "El límite no se aleja después"
    assert exits.setup("long", 100, 50, stop_atr=3, tight_atr=1, signal_at=0)["trail_stop"] > 0


@pytest.mark.parametrize(("side", "sign"), SIDES)
@pytest.mark.parametrize(("leverage", "rate"), [(10, 0.02), (20, 0.01), (50, 0.005), (100, 0.005)])
def test_stop_acts_before_liquidation_with_real_maintenance(side, sign, leverage, rate):
    contract = Contract(0.01, 0.001, 0.001, 150, 5, 125, (Tier(300000, rate, 0, 125),))
    liquidation = Margin(side, 1, 100.0, 100.0, leverage, 0.0006, 0, contract).projected_price()
    meta = {"entry": 100.0} | exits.setup(side, 100, 3, stop_atr=3, tight_atr=1, signal_at=0, leverage=leverage)
    exits.keep_clear(meta, side, liquidation)
    assert 0 < (100 - meta["trail_stop"]) * sign < (100 - liquidation) * sign
    known = exits.setup(side, 100, 3, stop_atr=3, tight_atr=1, signal_at=0, leverage=leverage, maintenance=rate)
    assert 0 < (100 - known["trail_stop"]) * sign < (100 - liquidation) * sign


def test_maintenance_rate_follows_the_instrument():
    assert exits.maintenance_rate({"leverageFilter": {"maxLeverage": "100.00"}}) == pytest.approx(0.005)
    assert exits.maintenance_rate({"leverageFilter": {"maxLeverage": "25"}}) == pytest.approx(0.02)
    assert exits.maintenance_rate({}) == exits.maintenance_rate(None) == 0.01


def test_strategy_marks_weakness_symmetrically():
    rng = random.Random(7)
    up, down = StrategyRT(SYMBOL, "1h"), StrategyRT(SYMBOL, "1h")
    price, seen = 1000.0, set()
    for n in range(1, 500):
        opened, price = price, price + rng.gauss(0, 4)
        high, low = max(opened, price) + rng.random(), min(opened, price) - rng.random()
        t = n * 3600000 - 1
        up.on_candle_close({"open": opened, "high": high, "low": low, "close": price, "closed_at": t})
        mirror = {"open": 2000 - opened, "high": 2000 - low, "low": 2000 - high, "close": 2000 - price, "closed_at": t}
        down.on_candle_close(mirror)
        color = (up.last_condition or {}).get("lb_color")
        if up.weak_long_at == t or up.weak_short_at == t:
            assert (up.weak_long_at == t) != (up.weak_short_at == t)
            seen.add((up.weak_long_at == t, color))
        assert (up.weak_long_at, up.weak_short_at) == (down.weak_short_at, down.weak_long_at)
    assert len(seen) == 4 and len({color for _, color in seen}) == 4


async def enter(app, monkeypatch, kind="BUY", tf="1h", closed_at=1000):
    monkeypatch.setattr("bot.app.fetch_instrument_info", AsyncMock(return_value={"lotSizeFilter": {}}))
    signal = dict(symbol=SYMBOL, type=kind, price=100, atr=1.0, ema_slow=99, interval=tf, closed_at=closed_at)
    await app._notify_signal_to_users(SYMBOL, tf, signal, [0], None)
    return app.pm.get_open(SYMBOL, tf)


@pytest.mark.parametrize(("side", "sign"), SIDES)
async def test_both_mode_protects_gain_before_the_opposite_signal(side, sign, monkeypatch):
    app = App(Config(market="linear", trade_direction="BOTH", auto_open_positions=True, fake_capital_usdt=1000))
    position = await enter(app, monkeypatch, "BUY" if side == "long" else "SELL")
    assert position.side == side and position.meta["exit_mode"] == "lazybear"
    await app._on_tick_price(SYMBOL, 100 + sign * 6, None, None)
    assert position.meta["qty_remain"] == position.meta["qty_init"]
    strat = candle(**{f"weak_{side}_at": 2000})
    await app._notify_close_to_users(SYMBOL, "1h", 100 + sign * 5.5, 2000, strat)
    assert position.open and position.meta["exit_tight"]
    await app._on_tick_price(SYMBOL, 100 + sign * 4.9, None, None)
    assert not position.open
    assert app.pm.get_stats()[SYMBOL]["1h"][side]["pos"] == 1
    assert app._paper_get_balance() > 1000


@pytest.mark.parametrize(("side", "sign"), SIDES)
async def test_trend_flip_still_closes_a_losing_position(side, sign, monkeypatch):
    app = App(Config(market="linear", trade_direction="BOTH", auto_open_positions=True))
    position = await enter(app, monkeypatch, "BUY" if side == "long" else "SELL")
    await app._notify_close_to_users(SYMBOL, "1h", 100 - sign, 2000, candle(**{f"close_{side}": True}))
    assert not position.open


async def test_spot_flip_closes_with_lazybear_and_waits_with_classic(monkeypatch):
    for mode, still_open in (("lazybear", False), ("classic", True)):
        app = App(Config(market="spot", auto_open_positions=True, order_usd=50, exit_mode=mode))
        position = await enter(app, monkeypatch)
        await app._notify_close_to_users(SYMBOL, "1h", 99, 2000, candle(close_long=True))
        assert position.open == still_open


async def test_minutes_keep_classic_exit_and_open_positions_keep_theirs(monkeypatch):
    app = App(Config(market="linear", auto_open_positions=True))
    minutes = await enter(app, monkeypatch, tf="15m")
    assert "exit_mode" not in minutes.meta
    hourly = await enter(app, monkeypatch, tf="1h")
    assert await app.tg_set_exit_mode("classic") == "classic"
    assert await app.tg_set_exit_mode("nonsense") == "classic"
    assert exits.is_momentum(hourly.meta)
    assert not exits.is_momentum((await enter(app, monkeypatch, tf="4h")).meta)
    settings = await app.tg_get_current_settings()
    assert settings["exit_mode"] == "classic" and settings["exit_stop_atr"] == 3


async def test_exit_survives_missing_data_and_runs_at_next_price(monkeypatch):
    app = App(Config(market="linear", auto_open_positions=True))
    position = follow(app.pm)
    app.futures.sync = AsyncMock(return_value=False)
    monkeypatch.setattr(type(app.futures), "active", property(lambda self: True))
    await app._notify_close_to_users(SYMBOL, "1h", 99, 2000, candle(close_long=True))
    await app._on_tick_price(SYMBOL, 99, None, None)
    assert position.open and position.meta["exit_due"]["close_long"]
    app.futures.sync.return_value = True
    await app._on_tick_price(SYMBOL, 98.5, None, None)
    assert not position.open and "exit_due" not in position.meta


async def test_pending_exit_is_dropped_when_the_next_candle_recovers():
    app = App(Config(market="linear"))
    position = follow(app.pm)
    app._mark_exits(SYMBOL, "1h", candle(close_long=True))
    assert "exit_due" in position.meta
    app._mark_exits(SYMBOL, "1h", candle())
    assert "exit_due" not in position.meta


async def test_exit_from_recovered_history_uses_current_price():
    app = App(Config(market="linear", auto_open_positions=True))
    key = SYMBOL, "1h"
    strat = app.strategies[key] = StrategyRT(*key)
    bars = [
        {"open": 100 + n, "high": 102 + n, "low": 99 + n, "close": 101 + n, "closed_at": (n + 1) * 3600000 - 1}
        for n in range(150)
    ]
    strat.replay(bars)
    position = follow(app.pm, stop_atr=90)
    last = bars[-1]["closed_at"]
    fall = [
        {"open": 250 - 9 * n, "high": 251 - 9 * n, "low": 240 - 9 * n, "close": 241 - 9 * n}
        | {"closed_at": last + n * 3600000}
        for n in range(1, 16)
    ]
    assert await app._apply_closed_history(*key, fall)
    assert position.open and position.meta["exit_due"]["close_long"], "El histórico no cierra a un precio pasado"
    await app._on_tick_price(SYMBOL, 120, None, None)
    assert not position.open


async def test_slow_telegram_does_not_delay_prices_nor_lose_order(monkeypatch):
    app = App(
        Config(telegram_token="123456:example-token", tg_admin_chat_id=0, market="linear", auto_open_positions=True)
    )
    release, sent = asyncio.Event(), []

    def slow(name):
        async def send(self, *args, **kwargs):
            await release.wait()
            sent.append(name)

        return send

    monkeypatch.setattr(TelegramNotifier, "create_and_send_candle_chart", slow("apertura"))
    monkeypatch.setattr(TelegramNotifier, "create_and_send_close_album", slow("cierre"))
    app._get_pm_for(0)
    app.notifier.user_modes[0] = "BOTH"
    monkeypatch.setattr("bot.app.fetch_instrument_info", AsyncMock(return_value={}))
    signal = dict(symbol=SYMBOL, type="BUY", price=100, atr=1.0, ema_slow=99, interval="1h", closed_at=1000)
    async with asyncio.timeout(1):
        await app._notify_signal_to_users(SYMBOL, "1h", signal, [0], None)
        position = app._get_pm_for(0).get_open(SYMBOL, "1h")
        await app._on_tick_price(SYMBOL, 96, None, None)
    assert not position.open and not sent
    release.set()
    assert await app.outbox.drain(1)
    assert sent == ["apertura", "cierre"]
    assert not await stuck(app)


async def stuck(app):
    """Un envío bloqueado no puede impedir el cierre del proceso."""
    app.outbox.post("demo", asyncio.Event().wait)
    start = time.monotonic()
    done = await app.outbox.drain(0.05)
    assert time.monotonic() - start < 1
    return done


async def test_late_candle_is_requested_and_processed_as_current(monkeypatch):
    app = App(Config(market="linear", auto_open_positions=True))
    key = SYMBOL, "1h"
    strat = app.strategies[key] = StrategyRT(*key)
    hour = 3600000
    now = int(time.time() * 1000) // hour * hour
    strat.replay([{"open": 100, "high": 101, "low": 99, "close": 100, "closed_at": now - hour - 1}])
    closed = {"open": 100, "high": 103, "low": 98, "close": 102, "closed_at": now - 1}
    monkeypatch.setattr("bot.app.CLOSE_GRACE", 0.01)
    monkeypatch.setattr("bot.app.fetch_ohlcv", AsyncMock(return_value=[closed]))
    app.watch.limit = 7200
    item = await asyncio.wait_for(app._wait_for_bar(*key, asyncio.Queue()), 2)
    assert item == (SYMBOL, "60", 100, 103, 98, 102, now - 1)


async def test_wait_checks_the_real_clock_and_does_not_repair_early(monkeypatch):
    """El reloj del temporizador se detiene con el equipo suspendido. La hora real no."""
    app = App(Config(market="linear", auto_open_positions=True))
    key = SYMBOL, "12h"
    app.strategies[key] = StrategyRT(*key)
    half = 12 * 3600000
    now = [half + 3600.0]
    app.strategies[key].last_closed_at = half * 1000 - 1
    app.watch.limit = 0.02
    monkeypatch.setattr("bot.app.time.time", lambda: now[0])
    repair = AsyncMock(side_effect=lambda sym, tf, code, queue: queue.put_nowait("vela"))
    monkeypatch.setattr(app, "_repair_bar", repair)
    waiting = asyncio.create_task(app._wait_for_bar(*key, asyncio.Queue()))
    await asyncio.sleep(0.1)
    assert not waiting.done() and not repair.called and not app._repairs
    now[0] += half / 1000
    assert await asyncio.wait_for(waiting, 1) == "vela"


@pytest.mark.parametrize("delay", [1, 70])
async def test_recovered_candle_enters_at_the_current_price(monkeypatch, delay):
    app = App(Config(market="linear", auto_open_positions=True, warmup_enabled=False))
    key = SYMBOL, "1h"
    strat = app.strategies[key] = StrategyRT(*key)
    hour, real, entries = 3600000, time.time, []
    closed = int(real() * 1000) // hour * hour - 1
    monkeypatch.setattr("bot.app.time.time", lambda: closed / 1000 + delay)
    signal = dict(symbol=SYMBOL, interval="1h", type="BUY", price=100.0, atr=1.0, ema_slow=99.0, closed_at=closed)
    monkeypatch.setattr(strat, "on_candle_close", lambda ohlc: signal)
    monkeypatch.setattr(app.watch, "fresh", lambda symbol: True)
    monkeypatch.setattr(app, "_deps", lambda *_: [])
    monkeypatch.setattr(app, "_is_reentry_blocked", lambda *_: False)
    monkeypatch.setattr(app, "_mtf_pick_entry_tf", lambda *_: "1h")
    monkeypatch.setattr(app, "_mtf_gate_check", lambda *_: (True, []))
    monkeypatch.setattr(app, "_resolve_subscribers", lambda *_: [0])
    monkeypatch.setattr(app, "_notify_signal_to_users", AsyncMock(side_effect=lambda *a: entries.append(a[2]["price"])))
    app.last_prices[SYMBOL] = 106.0
    queue = asyncio.Queue()
    queue.put_nowait((SYMBOL, "60", 100, 101, 99, 100, closed))
    task = asyncio.create_task(app._consume_kline(*key, queue))
    await asyncio.wait_for(queue.join(), 2)
    task.cancel()
    assert entries == [106.0 if delay > 5 else 100.0]


async def test_simultaneous_closes_wait_for_the_larger_candle():
    app = App(Config())
    root, parent = StrategyRT(SYMBOL, "1h"), StrategyRT(SYMBOL, "4h")
    app.strategies |= {(SYMBOL, "1h"): root, (SYMBOL, "4h"): parent}
    app.get_dependencies_for_symbol = lambda sym: {"1h": ["4h"]}
    at = 8 * 3600000 - 1
    parent.last_closed_at = 4 * 3600000 - 1
    waiting = asyncio.create_task(app._parents_ready(SYMBOL, "1h", at))
    await asyncio.sleep(0.05)
    assert not waiting.done()
    parent.last_closed_at = at
    assert await asyncio.wait_for(waiting, 1)
    assert await app._parents_ready(SYMBOL, "1h", at + 3600000)


def test_messages_describe_the_active_exit():
    for side, word in (("long", "verde claro"), ("short", "rojo claro")):
        meta = dict(entry=100.0, category="linear", leverage=10) | exits.setup(
            side, 100.0, 1.0, stop_atr=3, tight_atr=1, signal_at=0
        )
        text = TelegramNotifier.fmt_open_setup({"side": side, "price": 100, "meta": meta})
        assert word in text and "TP1:" not in text and ("97" if side == "long" else "103") in text
    assert math.isclose(meta["trail_stop"], 103)
