import asyncio
from unittest.mock import AsyncMock

import pytest

from bot.app import App
from bot.config import Config
from bot.positions.manager import PositionManager

SYMBOL = "BTCUSDT"


def open_position(manager, side="long", tf="15m", **overrides):
    meta = dict(
        interval=tf,
        entry=100,
        qty=10,
        qty_init=10,
        category="linear",
        fee_rate=0.001,
        tp1_pct=0.01,
        tp2_pct=0.02,
        tp1_frac=0.6,
        tp2_frac=0.2,
        trail_pct=0.01,
    )
    return manager.add(SYMBOL, side, tp=None, sl=None, meta=meta | overrides)


def events(manager, price):
    return [ev for ev in manager.on_price(SYMBOL, price) if ev["type"] != "TRAIL_UPDATE"]


@pytest.mark.parametrize(("side", "sign"), [("long", 1), ("short", -1)])
def test_net_profit_uses_original_quantity_and_fees_once(side, sign):
    pm = PositionManager()
    pos = open_position(pm, side, funding_usdt=-0.25)
    (first,) = events(pm, 100 + sign)
    assert first["qty"] == 6 and first["qty_remain"] == 4 and first["label"] == "TP1"
    assert pos.meta["be_locked"]
    (second,) = events(pm, 100 + 2 * sign)
    assert second["qty"] == 2 and second["qty_remain"] == 2 and second["label"] == "TP2"
    assert not events(pm, 100 + 2 * sign)
    (stop,) = events(pm, 100)
    assert stop["type"] == "TRAIL_STOP" and stop["qty"] == 2
    closed = pm.close(SYMBOL, "15m", 100)
    fees = (100 * 10 + (100 + sign) * 6 + (100 + 2 * sign) * 2 + 100 * 2) * 0.001
    assert closed["fees"] == pytest.approx(fees)
    assert closed["pnl_net"] == pytest.approx(10 - fees - 0.25)
    assert closed["qty_closed"] == 2 and not pos.open
    assert pm.close(SYMBOL, "15m", 100) is None
    stats = pm.get_stats()[SYMBOL]["15m"][side]
    assert stats["pos"] == 1 and stats["pnl"] == closed["pnl_net"]


def test_separate_intervals_and_full_exit_at_tp2():
    pm = PositionManager()
    first = open_position(pm, tp2_frac=0.4)
    other = open_position(pm, tf="1h")
    output = events(pm, 103)
    assert [ev["meta"]["interval"] for ev in output] == ["15m", "15m", "1h", "1h"]
    assert other.meta["qty"] == 2 and first.meta["qty"] == 0
    close = pm.close(SYMBOL, "15m", 200)
    assert close["qty_closed"] == 0
    assert close["pnl_net"] == pytest.approx(30 - 2.03)
    assert pm.list_open() == [other]


def test_reduce_filled_at_different_quantity_and_price():
    pm = PositionManager()
    position = open_position(pm, fees_open=0.9)
    (first,) = events(pm, 101)
    first["order"] = {"executed": True, "qty": 5.5, "price": 101.5, "fee_close": 0.4}
    pm.reconcile_partial(first)
    assert position.meta["qty"] == 4.5 and first["qty_remain"] == 4.5
    assert first["pnl_part_bruto"] == pytest.approx(8.25)
    (second,) = events(pm, 102)
    second["order"] = {"executed": False}
    pm.reconcile_partial(second)
    assert position.meta["qty"] == 4.5 and position.meta["partial_count"] == 1
    assert position.meta["partial_qty_filled"] == 5.5
    position.meta["fees_close"] = 0.3
    closed = pm.close(SYMBOL, "15m", 99)
    assert closed["pnl_net"] == pytest.approx(8.25 - 4.5 - 0.9 - 0.4 - 0.3)


def test_spot_does_not_trigger_before_first_tp():
    pm = PositionManager()
    open_position(pm, category="spot")
    assert not events(pm, 80)
    assert not events(pm, float("nan"))
    assert not events(pm, 0)
    assert pm.has_open(SYMBOL, "15m")


async def test_concurrent_ticker_and_trade_paper_balance():
    app = App(Config(market="linear", fake_capital_usdt=1000))
    open_position(app.pm)
    for price in (101, 102, 100):
        await asyncio.gather(app._on_tick_price(SYMBOL, price, None, None), app._on_trade_price(SYMBOL, price))
    assert not app.pm.list_open()
    assert app._paper_get_balance() == pytest.approx(1007.99)
    wallet = await app.tg_get_wallet_overview()
    assert wallet["accountType"] == "DRY" and wallet["available"] == pytest.approx(1007.99)


async def test_whole_paper_position_closes_once_on_two_targets():
    app = App(Config())
    open_position(app.pm, category="spot", tp2_frac=0.4)
    await app._on_trade_price(SYMBOL, 103)
    await app._on_trade_price(SYMBOL, 95)
    assert not app.pm.list_open()
    assert app._paper_get_balance() == pytest.approx(1027.97)


async def test_paper_cannot_turn_into_live_position():
    cfg = Config(execute_orders=True, bybit_api_key="fake", bybit_api_secret="fake", bybit_testnet=True)
    app = App(cfg)
    await app.tg_set_execute_orders(False)
    open_position(app.pm)
    assert not await app.tg_set_execute_orders(True)
    assert app.trader is None
    live = open_position(app.pm, tf="1h", live=True)
    await app._on_trade_price(SYMBOL, 80)
    assert live.open and live.meta["qty"] == 10
    with pytest.raises(ValueError, match="modo"):
        await app.tg_close_position(0, SYMBOL, "1h", 80, 1234)


async def test_signal_paper_setup_and_manual_close(monkeypatch):
    cfg = Config(order_pct=0.02, fake_capital_usdt=1000, auto_open_positions=True, market="linear", futures_leverage=5)
    app = App(cfg)
    instrument = AsyncMock(return_value={"priceFilter": {"tickSize": "0.001"}})
    monkeypatch.setattr("bot.app.fetch_instrument_info", instrument)
    sig = dict(symbol=SYMBOL, type="BUY", price=100, ema_slow=98, interval="15m", closed_at=1200)
    await app._notify_signal_to_users(SYMBOL, "15m", sig, [0], None)
    position = app.pm.get_open(SYMBOL, "15m")
    assert position.meta["qty_init"] == 1
    assert position.meta["margin_initial_usdt"] == 20
    assert position.meta["price_scale"] == 3 and not position.meta["live"]
    closed = await app.tg_close_position(0, SYMBOL, "ALL", 102, 1300)
    assert closed["pnl_net"] == pytest.approx(2 - 202 * 0.0006)
    assert app._paper_get_balance() == pytest.approx(1000 + closed["pnl_net"])


async def test_chandelier_preserves_precision_and_freezes_at_entry():
    from bot.strategy.realtime import StrategyRT

    app = App(Config(trailing_type="chandelier", auto_open_positions=True))
    strategy = StrategyRT(SYMBOL, "15m")
    app.strategies[(SYMBOL, "15m")] = strategy
    for i in range(20):
        strategy.update_only(
            {"open": 0.2, "high": 0.2 + i * 0.0001, "low": 0.19999, "close": 0.2, "closed_at": 1000 + i}
        )
    signal = dict(symbol=SYMBOL, type="BUY", price=0.2, atr=0)
    first = app._entry_metadata(SYMBOL, "15m", signal, {}, {}, 123)
    assert 0 < first["atr"] < 0.005
    assert first["chandelier_period"] == 14
    assert await app.tg_set_chandelier_period(5) == 5
    second = app._entry_metadata(SYMBOL, "15m", signal, {}, {}, 124)
    assert second["chandelier_period"] == 5 and second["atr"] != first["atr"]
    assert first["atr"] == strategy.atr.value
