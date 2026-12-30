"""Órdenes reales rechazadas, inciertas o ya cerradas. Todo contra un cliente simulado."""

import asyncio
import time
from unittest.mock import AsyncMock, MagicMock

import pytest
from pybit.exceptions import FailedRequestError, InvalidRequestError

from bot.app import App
from bot.config import Config
from bot.positions import exits
from bot.rest.bybit_trader import BybitTrader, OrderNotSent, OrderUncertain

SYMBOL = "BTCUSDT"
TF = "1h"
ENTRY = {"symbol": SYMBOL, "interval": TF, "type": "BUY", "price": 100.0, "atr": 1.0, "ema_slow": 99, "closed_at": 1000}


def ack(oid):
    return {"retCode": 0, "result": {"orderId": oid}}


def refused(code=110007):
    return InvalidRequestError("", "demo", code, "", {})


@pytest.fixture
def app(monkeypatch):
    config = Config(
        market="linear",
        order_qty=1,
        execute_orders=True,
        bybit_api_key="dummy",
        bybit_api_secret="dummy",
        bybit_testnet=True,
        auto_open_positions=True,
        trade_direction="BOTH",
    )
    app = App(config)
    app.trader = MagicMock()
    app.trader.get_symbol_filters.return_value = {
        "lotSizeFilter": {"qtyStep": "0.001", "minOrderQty": "0.001", "minNotionalValue": "10"}
    }
    app.trader.place_market_order.return_value = ack("A")
    app.trader.place_reduce_only_market.return_value = ack("B")
    app.trader.get_order_status.return_value = {}
    app.trader.find_order.return_value = {}
    app.trader.get_position.return_value = None
    app.notifier.send_text = AsyncMock()
    monkeypatch.setattr("bot.app.fetch_instrument_info", AsyncMock(return_value={}))
    return app


async def filled(app, oid, qty="1", price="100", execution="1"):
    row = dict(orderId=oid, execId=execution, execQty=qty, execPrice=price, execFee="0.04", category="linear")
    row |= dict(symbol=SYMBOL, isMaker=False, feeCurrency="USDT")
    await app._on_private_exec({"topic": "execution", "data": [row]})


async def opened(app):
    await filled(app, "A")
    order = await app._validate_and_place(SYMBOL, ENTRY)
    await app._notify_signal_to_users(SYMBOL, TF, ENTRY | {"order": app._build_order_msg(order)}, [0], None)
    app.notifier.send_text.reset_mock()
    return app.pm.get_open(SYMBOL, TF)


def history(oid, status="Filled", qty="1", price="97"):
    return {
        "orderId": oid,
        "orderStatus": status,
        "cumExecQty": qty,
        "avgPrice": price,
        "cumFeeDetail": {"USDT": "0.05"},
    }


def due(app):
    """Adelanta el reloj de la consulta sin esperar de verdad."""
    app._x_lock[SYMBOL]["unsure"]["next"] = 0


def texts(app):
    return [call.args[0] for call in app.notifier.send_text.await_args_list]


@pytest.mark.parametrize("error", [refused(), OrderNotSent("ReadTimeout"), ValueError("size")])
async def test_refused_stop_is_retried_and_warned_once(app, error):
    position = await opened(app)
    app.trader.place_reduce_only_market.side_effect = error
    await app._on_tick_price(SYMBOL, 96, None, None)
    await app._on_tick_price(SYMBOL, 95.9, None, None)
    app.trader.place_reduce_only_market.assert_called_once()
    assert position.open and not position.meta.get("execution_unconfirmed")
    assert app._x_lock[SYMBOL]["state"] == "open" and len(texts(app)) == 1
    position.meta["exit_retry_at"] = 0
    app.trader.place_reduce_only_market.side_effect = None
    await filled(app, "B", price="95.5")
    await app._on_tick_price(SYMBOL, 95.8, None, None)
    assert not position.open and SYMBOL not in app._x_lock


async def test_retry_delay_grows_up_to_a_minute():
    meta = {}
    waits = []
    for n in range(1, 9):
        assert exits.postpone(meta) == n
        waits.append(round(meta["exit_retry_at"] - time.monotonic()))
    assert waits == [2, 4, 8, 16, 32, 60, 60, 60] and exits.on_hold(meta)


async def test_rejected_entry_leaves_the_symbol_available(app):
    app.trader.place_market_order.side_effect = refused()
    result = await app._validate_and_place(SYMBOL, ENTRY)
    assert result["reason"] == "order_rejected" and "110007" in result["details"][0]
    assert SYMBOL not in app._x_lock
    app.trader.place_market_order.side_effect = None
    await filled(app, "A")
    assert (await app._validate_and_place(SYMBOL, ENTRY))["executed"]


async def test_uncertain_close_is_settled_from_order_history(app):
    position = await opened(app)
    app.trader.place_reduce_only_market.side_effect = OrderUncertain("link")
    await app._on_tick_price(SYMBOL, 96.9, None, None)
    await app._on_tick_price(SYMBOL, 90, None, None)
    app.trader.place_reduce_only_market.assert_called_once()
    assert position.open and position.meta["execution_unconfirmed"]
    await app.recovery.run()
    app.trader.find_order.assert_not_called()
    due(app)
    app.trader.find_order.return_value = history("B")
    await app.recovery.run()
    assert app.trader.find_order.call_args.kwargs == {"order_id": None, "link_id": "link"}
    assert not position.open and SYMBOL not in app._x_lock
    assert app.pm.get_stats()[SYMBOL][TF]["long"]["pnl"] == pytest.approx(-3 - 0.04 - 0.05)


async def test_uncertain_close_that_never_arrived_is_managed_again(app):
    position = await opened(app)
    app.trader.place_reduce_only_market.side_effect = OrderUncertain("link")
    await app._on_tick_price(SYMBOL, 96, None, None)
    app.trader.get_positions_map.return_value = {"long": {"size": 1.0}, "short": None}
    due(app)
    await app.recovery.run()
    assert position.meta["execution_unconfirmed"], "No encontrarla enseguida no demuestra nada"
    due(app)
    app._x_lock[SYMBOL]["unsure"]["since"] -= 60
    await app.recovery.run()
    assert position.open and "execution_unconfirmed" not in position.meta and app._x_lock[SYMBOL]["state"] == "open"
    position.meta["exit_retry_at"] = 0
    app.trader.place_reduce_only_market.side_effect = None
    await filled(app, "B", price="95")
    await app._on_tick_price(SYMBOL, 95, None, None)
    assert not position.open and app.trader.place_reduce_only_market.call_count == 2


async def test_missing_order_with_changed_inventory_is_not_assumed_flat(app):
    position = await opened(app)
    app.trader.place_reduce_only_market.side_effect = OrderUncertain("link")
    await app._on_tick_price(SYMBOL, 96, None, None)
    app.trader.get_positions_map.return_value = {"long": None, "short": None}
    app._x_lock[SYMBOL]["unsure"]["since"] -= 400
    due(app)
    await app.recovery.run()
    assert position.open and position.meta["execution_unconfirmed"]
    assert "Revisa la posición en Bybit" in texts(app)[-1]


async def test_partial_close_books_the_fill_and_keeps_the_rest(app):
    position = await opened(app)
    app.trader.place_reduce_only_market.return_value = ack("B")
    app.trader.get_order_status.return_value = history("B", "PartiallyFilledCanceled", qty="0.4", price="96")
    await app._on_tick_price(SYMBOL, 96, None, None)
    assert position.meta["execution_unconfirmed"]
    due(app)
    await app.recovery.run()
    assert position.open and position.meta["qty_remain"] == pytest.approx(0.6)
    assert position.meta["partial_pnl_bruto"] == pytest.approx(-1.6)
    assert position.meta["partial_fees_close"] == pytest.approx(0.05), "La comisión es la de Bybit, no la estimada"
    app.trader.place_reduce_only_market.return_value = ack("C")
    await filled(app, "C", qty="0.6", price="95")
    await app._on_tick_price(SYMBOL, 95, None, None)
    assert not position.open and app.trader.place_reduce_only_market.call_args.args == (SYMBOL, "SELL", 0.6)


async def test_late_entry_is_adopted_with_its_exit(app, monkeypatch):
    monkeypatch.setattr("bot.app.asyncio.sleep", AsyncMock())
    app._resolve_subscribers = lambda sym, tf: [0]
    result = await app._validate_and_place(SYMBOL, ENTRY)
    assert result["reason"] == "execution_unconfirmed" and not app.pm.list_open()
    due(app)
    app.trader.find_order.return_value = history("A", price="100.5")
    await app.recovery.run()
    position = app.pm.get_open(SYMBOL, TF)
    assert position.meta["entry"] == 100.5 and position.meta["live"] and exits.is_momentum(position.meta)
    assert app._x_lock[SYMBOL]["state"] == "open" and "unsure" not in app._x_lock[SYMBOL]


async def test_late_entry_without_execution_releases_the_symbol(app, monkeypatch):
    monkeypatch.setattr("bot.app.asyncio.sleep", AsyncMock())
    await app._validate_and_place(SYMBOL, ENTRY)
    due(app)
    app.trader.find_order.return_value = history("A", "Cancelled", qty="0")
    await app.recovery.run()
    assert SYMBOL not in app._x_lock and not app.pm.list_open()


@pytest.mark.parametrize("flat", [True, False])
async def test_position_closed_outside_the_bot(app, flat):
    position = await opened(app)
    app.trader.place_reduce_only_market.return_value = None
    app.trader.is_flat.return_value = flat
    await app._on_tick_price(SYMBOL, 96, None, None)
    assert position.open != flat and (SYMBOL in app._x_lock) != flat
    if not flat:
        assert "below_minimum" in texts(app)[-1]


async def test_exit_due_in_real_mode_waits_and_closes(app):
    position = await opened(app)
    position.meta["exit_due"] = dict(close_long=True, close_short=False, cond_long=False, cond_short=True)
    app.trader.place_reduce_only_market.side_effect = OrderNotSent("ReadTimeout")
    await app._on_tick_price(SYMBOL, 101, None, None)
    assert position.open and "exit_due" in position.meta
    app.trader.place_reduce_only_market.side_effect = None
    position.meta["exit_retry_at"] = 0
    await filled(app, "B", price="101")
    await app._on_tick_price(SYMBOL, 101, None, None)
    assert not position.open


async def test_reversal_continues_if_a_price_closed_first(app):
    position = await opened(app)
    tracked = app._x_lock[SYMBOL]
    await filled(app, "B", price="96")
    await app._on_tick_price(SYMBOL, 96, None, None)
    assert not position.open
    app.trader.place_market_order.return_value = ack("C")
    await filled(app, "C", price="96")
    signal, held = ENTRY | {"type": "SELL", "price": 96.0}, {"side": "BUY", "size": 1, "sides": {"BUY"}}
    result = await app._execute_signal(SYMBOL, TF, signal, 96, 2000, "BOTH", "linear", held, tracked)
    assert result["order"]["executed"] and result["order"]["side"] == "SELL"


async def test_cancelled_caller_does_not_lose_a_sent_order(app):
    position = await opened(app)
    await filled(app, "B", price="96")

    def slow(*args):
        time.sleep(0.1)
        return ack("B")

    app.trader.place_reduce_only_market.side_effect = slow
    task = asyncio.create_task(app._on_tick_price(SYMBOL, 96, None, None))
    await asyncio.sleep(0.03)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    assert position.open and app._critical
    await asyncio.wait(set(app._critical), timeout=2)
    assert not position.open and SYMBOL not in app._x_lock


def slow_close(app, seconds=0.1):
    def close(*args):
        time.sleep(seconds)
        return ack("B")

    app.trader.place_reduce_only_market.side_effect = close


def candle(leaving):
    flags = dict(weak_long_at=None, weak_short_at=None, last_condition={}, last_cond_long=False, last_cond_short=False)
    return MagicMock(close_long=leaving, close_short=False, **flags)


async def test_new_candle_during_the_order_does_not_leave_a_ghost_position(app):
    position = await opened(app)
    app._mark_exits(SYMBOL, TF, candle(True))
    await filled(app, "B", price="101")
    slow_close(app)
    task = asyncio.create_task(app._on_tick_price(SYMBOL, 101, None, None))
    await asyncio.sleep(0.03)
    app._mark_exits(SYMBOL, TF, candle(False))
    await task
    assert not position.open and SYMBOL not in app._x_lock and len(texts(app)) == 1


@pytest.mark.parametrize("mode", ["lazybear", "classic"])
async def test_touched_stop_stays_pending_after_a_rebound(app, mode):
    app.cfg.exit_mode = mode
    position = await opened(app)
    app.trader.place_reduce_only_market.side_effect = refused()
    await app._on_tick_price(SYMBOL, 96, None, None)
    assert position.open and position.meta["stop_hit"]
    position.meta["exit_retry_at"] = 0
    app.trader.place_reduce_only_market.side_effect = None
    await filled(app, "B", price="99")
    await app._on_tick_price(SYMBOL, 99, None, None)
    assert not position.open


async def test_a_new_incident_warns_again(app):
    position = await opened(app)
    app.trader.place_reduce_only_market.side_effect = refused()
    for _ in range(2):
        app._mark_exits(SYMBOL, TF, candle(True))
        await app._on_tick_price(SYMBOL, 101, None, None)
        assert position.meta["exit_tries"] == 1
        app._mark_exits(SYMBOL, TF, candle(False))
        assert "exit_tries" not in position.meta and not exits.on_hold(position.meta)
    assert len(texts(app)) == 2


async def test_manual_close_does_not_hold_the_stop_while_asking_for_funding(app):
    position = await opened(app)
    position.meta["entry_at"] -= 3600
    await filled(app, "B", price="96")
    app.trader.get_funding_fees.side_effect = lambda *a: time.sleep(0.4) or {"total": 0, "items": []}
    manual = asyncio.create_task(app.tg_close_position(0, SYMBOL, TF, 99.0, int(time.time())))
    await asyncio.sleep(0.05)
    async with asyncio.timeout(0.25):
        await app._on_tick_price(SYMBOL, 96, None, None)
    assert not position.open
    with pytest.raises(ValueError):
        await manual
    app.trader.place_reduce_only_market.assert_called_once()


async def test_close_confirmed_during_shutdown_is_notified(app):
    position = await opened(app)
    await filled(app, "B", price="96")
    slow_close(app)
    task = asyncio.create_task(app._on_tick_price(SYMBOL, 96, None, None))
    await asyncio.sleep(0.03)
    task.cancel()
    await app.settle_orders()
    assert not position.open and len(texts(app)) == 1


async def test_small_lot_keeps_the_trailing_stop(app):
    app.cfg.exit_mode = "classic"
    app.cfg.order_qty = 0.001
    app.trader.get_symbol_filters.return_value["lotSizeFilter"]["minNotionalValue"] = "0"
    await filled(app, "A", qty="0.001")
    order = await app._validate_and_place(SYMBOL, ENTRY)
    await app._notify_signal_to_users(SYMBOL, TF, ENTRY | {"order": app._build_order_msg(order)}, [0], None)
    position = app.pm.get_open(SYMBOL, TF)
    await app._on_tick_price(SYMBOL, 102, None, None)
    app.trader.place_reduce_only_market.assert_not_called()
    assert position.meta["tp1_held"] and position.meta["qty_remain"] == pytest.approx(0.001)
    await filled(app, "B", qty="0.001", price="101")
    await app._on_tick_price(SYMBOL, 101, None, None)
    assert not position.open


@pytest.fixture
def trader(monkeypatch):
    sdk = MagicMock()
    monkeypatch.setattr("bot.rest.bybit_trader.HTTP", lambda **kwargs: sdk)
    client = BybitTrader("demo", "demo", testnet=True, category="linear")
    lot = {"qtyStep": "0.001", "minOrderQty": "0.001", "basePrecision": "0.001"}
    item = {"symbol": SYMBOL, "status": "Trading", "lotSizeFilter": lot}
    sdk.get_instruments_info.return_value = {"retCode": 0, "result": {"list": [item]}}
    leg = {"symbol": SYMBOL, "side": "Buy", "size": "1", "positionIdx": 0, "avgPrice": "100"}
    sdk.get_positions.return_value = {"retCode": 0, "result": {"list": [leg]}}
    return client


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (TimeoutError(), OrderUncertain),
        (refused(10016), OrderUncertain),
        (FailedRequestError("", "demo", 502, "", {}), OrderUncertain),
        (FailedRequestError("", "demo", 400, "", {}), OrderNotSent),
        (refused(110007), InvalidRequestError),
    ],
)
def test_only_an_explicit_rejection_counts_as_not_executed(trader, error, expected):
    trader._http.place_order.side_effect = error
    for send in (
        lambda: trader.place_reduce_only_market(SYMBOL, "SELL", 1),
        lambda: trader.place_market_order(SYMBOL, "BUY", 1),
    ):
        with pytest.raises(expected) as info:
            send()
        if expected is OrderUncertain:
            assert info.value.link_id == trader._http.place_order.call_args.kwargs["orderLinkId"]


def test_failure_before_sending_is_not_uncertain(trader):
    trader._http.get_positions.side_effect = TimeoutError()
    for send in (trader.place_reduce_only_market, trader.place_market_order):
        with pytest.raises(OrderNotSent):
            send(SYMBOL, "SELL", 1)
    trader._http.place_order.assert_not_called()


def test_close_uses_known_limits_without_another_request(trader):
    trader.get_symbol_filters(SYMBOL)
    key = next(iter(trader._instrument_cache))
    trader._instrument_cache[key] = (time.monotonic() - 5000, trader._instrument_cache[key][1])
    calls = trader._http.get_instruments_info.call_count
    trader._http.place_order.return_value = ack("B")
    trader.place_reduce_only_market(SYMBOL, "SELL", 1)
    assert trader._http.get_instruments_info.call_count == calls


@pytest.mark.parametrize(("wallet", "locked", "flat"), [("0", "0", True), ("1", "1", False)])
def test_spot_inventory_sold_elsewhere_is_told_apart_from_locked(trader, wallet, locked, flat):
    trader.category = "spot"
    coin = {"coin": "BTC", "walletBalance": wallet, "locked": locked}
    trader._http.get_wallet_balance.return_value = {"retCode": 0, "result": {"list": [{"coin": [coin]}]}}
    assert trader.place_spot_market_sell(SYMBOL, 1) is None
    trader._http.place_order.assert_not_called()
    assert trader.is_flat(SYMBOL, "BUY", 1) == flat


def test_find_order_looks_at_recent_orders_first(trader):
    trader._http.get_open_orders.return_value = {
        "retCode": 0,
        "result": {"list": [{"orderLinkId": "x", "orderId": "1"}]},
    }
    assert trader.find_order(SYMBOL, "linear", link_id="x")["orderId"] == "1"
    trader._http.get_order_history.assert_not_called()
    with pytest.raises(ValueError):
        trader.find_order(SYMBOL, "linear")


def test_rate_limit_is_a_clear_rejection():
    codes = BybitTrader("dummy", "dummy", testnet=True, category="linear")._http.retry_codes
    assert 10006 not in codes and 10002 in codes
