import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

from bot.app import App
from bot.config import Config
from bot.rest.executions import quote_fees, record_fill

SYMBOL = "BTCUSDT"
ENTRY = {"symbol": SYMBOL, "interval": "15m", "type": "BUY", "price": 100}
EXIT = {"type": "CLOSE", "interval": "15m"}


def ack(oid="A"):
    return {"retCode": 0, "result": {"orderId": oid}}


def fill(oid="A", **kwargs):
    return (
        dict(
            orderId=oid,
            execId="1",
            execQty="1",
            execPrice="100",
            execFee="0.04",
            category="linear",
            symbol=SYMBOL,
            isMaker=False,
            feeCurrency="USDT",
        )
        | kwargs
    )


def enabled(market="linear"):
    config = Config(
        market=market,
        order_qty=1,
        execute_orders=True,
        bybit_api_key="dummy",
        bybit_api_secret="dummy",
        bybit_testnet=True,
        auto_open_positions=True,
    )
    app = App(config)
    app.trader = MagicMock()
    app.trader.get_symbol_filters.return_value = {"lotSizeFilter": {"qtyStep": "0.001", "minNotionalValue": "10"}}
    app.trader.place_market_order.return_value = ack()
    app.trader.place_reduce_only_market.return_value = ack("B")
    app.trader.place_spot_market_sell.return_value = ack("B")
    app.trader.get_order_status.return_value = {}
    return app


def test_non_trade_events_and_corrupted_messages():
    cache = {}
    for invalid in [{"execType": "Funding"}, {"execQty": "nan"}, {"execPrice": "-4"}, {"orderId": ""}, {"execId": ""}]:
        assert record_fill(cache, fill(**invalid)) is None
    assert not cache
    assert quote_fees(SYMBOL, 100, {"BTC": ".0001", "USDT": "0.01"}) == pytest.approx((0.02, 0.0001))
    assert quote_fees(SYMBOL, 100, {"OTHER": "1"}) == (None, 0)


async def test_two_partial_fills_aggregate_and_deduplicate():
    app = enabled()
    p = app.pm.add(SYMBOL, "long", None, None, meta={"entry_order_id": "A", "qty_init": 1})
    first = fill(execQty=".25", execPrice="99", isMaker=True, execFee=".01")
    second = fill(execId="2", execQty=".75", execPrice="101", isMaker=False, execFee=".02")
    await app._on_private_exec({"topic": "execution", "data": [first, second, first]})
    await app._on_private_exec({"topic": "execution", "data": second})
    result = await app._market_result(ack(), SYMBOL, "BUY", 1, "linear", "OPEN")
    assert result["executed"] and result["qty"] == 1 and result["price"] == 100.5
    assert result["liquidity"] == "mixed" and result["fee_open"] == pytest.approx(0.03)
    assert app._build_order_msg(result)["order_id"] == "A" and p.meta["fees_open"] == pytest.approx(0.03)
    app.trader.get_order_status.assert_not_called()


async def test_concurrent_entries_only_send_one_order():
    app = enabled()
    await app._on_private_exec({"topic": "execution", "data": [fill()]})
    first, second = await asyncio.gather(*(app._validate_and_place(SYMBOL, ENTRY) for _ in range(2)))
    assert first["executed"] and second["reason"] == "locked_wait_close"
    app.trader.place_market_order.assert_called_once_with(SYMBOL, "BUY", 1)
    wrong = await app._validate_and_place(SYMBOL, EXIT | {"interval": "1h"})
    assert not wrong["executed"]
    app.trader.place_reduce_only_market.assert_not_called()
    await app._on_private_exec({"topic": "execution", "data": [fill("B", execPrice="103")]})
    closed = await app._validate_and_place(SYMBOL, EXIT | {"qty": 5})
    app.trader.place_reduce_only_market.assert_called_once_with(SYMBOL, "SELL", 1)
    assert closed["executed"] and SYMBOL not in app._x_lock
    assert not (await app._validate_and_place(SYMBOL, EXIT))["executed"]
    app.trader.flatten_position.assert_not_called()


async def test_ack_is_not_a_fill_or_a_retry(monkeypatch):
    app = enabled()
    monkeypatch.setattr("bot.app.asyncio.sleep", AsyncMock())
    result = await app._validate_and_place(SYMBOL, ENTRY)
    assert not result["executed"] and result["reason"] == "execution_unconfirmed"
    assert result["order_id"] == "A" and app._x_lock[SYMBOL]["state"] == "pending"
    assert not (await app._validate_and_place(SYMBOL, ENTRY))["executed"]
    assert not (await app._validate_and_place(SYMBOL, EXIT))["executed"]
    app.trader.place_market_order.assert_called_once()
    app.trader.place_reduce_only_market.assert_not_called()
    assert app.trader.get_order_status.call_count == 2


async def test_timeout_does_not_repeat_open():
    app = enabled()
    app.trader.place_market_order.side_effect = TimeoutError()
    failed = await app._validate_and_place(SYMBOL, ENTRY)
    assert not failed["executed"] and failed["reason"] == "execution_unconfirmed"
    await app._validate_and_place(SYMBOL, ENTRY)
    app.trader.place_market_order.assert_called_once()


async def test_rejection_and_history_decline_release_lock(monkeypatch):
    app = enabled()
    monkeypatch.setattr("bot.app.asyncio.sleep", AsyncMock())
    app.trader.place_market_order.side_effect = [{"retCode": 123}, ack()]
    assert (await app._validate_and_place(SYMBOL, ENTRY))["reason"] == "order_rejected"
    app.trader.get_order_status.return_value = {"orderStatus": "Cancelled", "cumExecQty": "0"}
    assert (await app._validate_and_place(SYMBOL, ENTRY))["reason"] == "order_not_filled"
    assert SYMBOL not in app._x_lock


async def test_spot_uses_net_quantity_and_incomplete_close_is_blocked(monkeypatch):
    app = enabled("spot")
    monkeypatch.setattr("bot.app.asyncio.sleep", AsyncMock())
    app.trader.get_order_status.side_effect = [
        {"orderStatus": "Filled", "cumExecQty": "1", "avgPrice": "100", "cumFeeDetail": {"BTC": "0.001"}},
        {
            "orderStatus": "PartiallyFilledCanceled",
            "cumExecQty": ".8",
            "avgPrice": "103",
            "cumFeeDetail": {"USDT": "0.08"},
        },
    ]
    assert not (await app._validate_and_place(SYMBOL, EXIT | {"qty": 1}))["executed"]
    assert not (await app._validate_and_place(SYMBOL, ENTRY | {"type": "SELL"}))["executed"]
    app.trader.place_spot_market_sell.assert_not_called()
    opened = await app._validate_and_place(SYMBOL, ENTRY)
    assert opened["executed"] and opened["position_qty"] == 0.999 and opened["fee_open"] == 0.1
    closed = await app._validate_and_place(SYMBOL, EXIT)
    assert not closed["executed"] and closed["reason"] == "partial_close"
    assert closed["remaining"] == pytest.approx(0.199)
    await app._validate_and_place(SYMBOL, EXIT)
    app.trader.place_spot_market_sell.assert_called_once_with(SYMBOL, 0.999)


async def test_automatic_signal_does_not_change_external_position():
    app = enabled()
    position = {"side": "SELL", "size": 1, "sides": {"SELL"}}
    assert app._has_open_position_linear(SYMBOL, "SELL", position)
    assert not app._has_open_position_linear(SYMBOL, "BUY", position)
    result = await app._execute_signal(SYMBOL, "15m", dict(ENTRY), 100, 1, "BOTH", "linear", position)
    assert result["order"]["reason"] == "external_position"
    app.trader.flatten_position.assert_not_called()
    app.trader.place_market_order.assert_not_called()


async def test_no_reverse_if_close_fails(monkeypatch):
    app = enabled()
    monkeypatch.setattr("bot.app.asyncio.sleep", AsyncMock())
    await app._on_private_exec({"topic": "execution", "data": [fill()]})
    await app._validate_and_place(SYMBOL, ENTRY)
    signal = ENTRY | {"type": "SELL"}
    result = await app._execute_signal(SYMBOL, "15m", signal, 101, 2, "BOTH", "linear", {"side": "BUY", "size": 1})
    assert not result["order"]["executed"] and result["order"]["action"] == "CLOSE"
    app.trader.place_market_order.assert_called_once()
    app.trader.place_reduce_only_market.assert_called_once()


async def test_failed_real_partial_is_not_booked_or_repeated(monkeypatch):
    app = enabled()
    monkeypatch.setattr("bot.app.fetch_instrument_info", AsyncMock(return_value={}))
    monkeypatch.setattr("bot.app.asyncio.sleep", AsyncMock())
    await app._on_private_exec({"topic": "execution", "data": [fill()]})
    order = await app._validate_and_place(SYMBOL, ENTRY)
    await app._notify_signal_to_users(SYMBOL, "15m", ENTRY | {"order": app._build_order_msg(order)}, [0], None)
    position = app.pm.get_open(SYMBOL, "15m")
    assert position.meta["live"] and position.meta["entry_order_id"] == "A"
    await app._on_tick_price(SYMBOL, 102, None, None)
    await app._on_trade_price(SYMBOL, 98)
    assert position.open and position.meta["execution_unconfirmed"]
    assert position.meta["qty"] == pytest.approx(1)
    assert position.meta["partial_count"] == 0 and position.meta["partial_pnl_bruto"] == pytest.approx(0)
    app.trader.place_reduce_only_market.assert_called_once_with(SYMBOL, "SELL", 0.6)
    app.trader.flatten_position.assert_not_called()


async def test_manual_whole_account_close_needs_confirmation():
    app = enabled()
    app.trader.flatten_position.side_effect = [{"remaining": 0.2}, {"remaining": 0}]
    assert "⚠️" in await app.tg_bybit_close_symbol(SYMBOL)
    assert "✅" in await app.tg_bybit_close_symbol(SYMBOL)


async def test_invalid_order_avoids_order_call():
    app = enabled()
    app.cfg.order_qty = 0.099
    assert (await app._validate_and_place(SYMBOL, ENTRY))["reason"] == "size_invalid"
    assert (await app._validate_and_place(SYMBOL, ENTRY | {"price": float("inf")}))["reason"] == "invalid_price"
    app.trader.place_market_order.assert_not_called()


@pytest.mark.parametrize("remaining", [None, {"side": "BUY", "size": 0.01}])
async def test_reversal_requires_flat_position_after_confirmed_fill(remaining, monkeypatch):
    app = enabled()
    app.trader.get_position.return_value = remaining
    app.trader.place_market_order.side_effect = [ack("A"), ack("C")]
    monkeypatch.setattr("bot.app.fetch_instrument_info", AsyncMock(return_value={}))
    await app._on_private_exec({"topic": "execution", "data": [fill(), fill("B", execPrice="102"), fill("C")]})
    order = await app._validate_and_place(SYMBOL, ENTRY)
    await app._notify_signal_to_users(SYMBOL, "15m", ENTRY | {"order": app._build_order_msg(order)}, [0], None)
    result = await app._execute_signal(
        SYMBOL, "15m", ENTRY | {"type": "SELL"}, 101, 2, "BOTH", "linear", {"side": "BUY", "size": 1}
    )
    assert app.pm.get_stats()[SYMBOL]["15m"]["long"]["pnl"] == pytest.approx(1.92)
    assert not app.pm.list_open()
    if remaining:
        assert result["order"]["reason"] == "position_not_flat"
        assert app.trader.place_market_order.call_count == 1
    else:
        assert result["order"]["executed"] and result["order"]["side"] == "SELL"
        assert app.trader.place_market_order.call_count == 2


async def test_manual_flatten_retires_only_live_records():
    app = enabled()
    p = app.pm.add(SYMBOL, "long", None, None, meta={"interval": "15m", "live": True, "category": "linear", "qty": 1})
    paper = app.pm.add(SYMBOL, "short", None, None, meta={"interval": "1h", "category": "linear", "qty": 2})
    app.trader.flatten_position.return_value = {"remaining": 0}
    assert "✅" in await app.tg_bybit_close_symbol(SYMBOL)
    assert not p.open and paper.open and not app.pm.get_stats()


async def test_no_private_calls_when_paused():
    app = enabled()
    app.cfg.execute_orders = False
    await app.tg_get_unified_balances()
    await app.tg_get_wallet_overview()
    await app.tg_get_last_fills("spot")
    await app.get_spot_trades_text()
    await app.get_live_trades_text()
    await app.tg_bybit_close_all()
    await app.tg_spot_sell_base(SYMBOL, 1)
    assert not app.trader.mock_calls


async def test_manual_spot_sale_is_serialized_and_reports_actual_fill():
    app = enabled("spot")
    app._order_locks[SYMBOL] = asyncio.Lock()
    async with app._order_locks[SYMBOL]:
        assert (await app.tg_spot_sell_base(SYMBOL, 1))["reason"] == "order_in_progress"
    app._x_lock[SYMBOL] = {"market": "spot", "state": "open"}
    assert (await app.tg_spot_sell_base(SYMBOL, 1))["reason"] == "managed_spot_position"
    app.trader.place_spot_market_sell.assert_not_called()
    app._x_lock.clear()
    app.trader.get_order_status.return_value = {"orderStatus": "Filled", "cumExecQty": "0.5", "avgPrice": "112"}
    result = await app.tg_spot_sell_base(SYMBOL, 1)
    assert result["executed"] and result["qty"] == 0.5 and result["price"] == 112
    app.trader.place_spot_market_sell.side_effect = TimeoutError("private-data")
    result = await app.tg_spot_sell_base(SYMBOL, 1)
    assert result["reason"] == "execution_unconfirmed" and "private-data" not in repr(result)
    app._closed = True
    assert (await app.tg_spot_sell_base(SYMBOL, 1))["reason"] == "EXEC_DISABLED"
    assert app.trader.place_spot_market_sell.call_count == 2


async def test_margin_and_account_settings_are_confirmed_before_mutating_configuration():
    app = enabled()
    app.trader.get_account_profile.return_value = {"marginMode": "REGULAR_MARGIN"}
    app.trader.margin_switch_scope.return_value = "account"
    settings = await app.tg_get_current_settings()
    assert settings["futures_margin_actual"] == "cross" and settings["futures_margin_mode"] == "isolated"
    with pytest.raises(RuntimeError):
        await app.tg_set_margin_mode("cross", "paper")
    app.trader.set_account_margin_mode.assert_not_called()
    app.trader.get_account_profile.return_value = {"marginMode": "ISOLATED_MARGIN"}
    with pytest.raises(RuntimeError):
        await app.tg_set_margin_mode("cross", "account")
    assert app.cfg.futures_margin_mode == "isolated"
    app.trader.get_account_profile.return_value = {"marginMode": "REGULAR_MARGIN"}
    assert await app.tg_set_margin_mode("cross", "account") == "cross"
    app.trader.set_account_margin_mode.assert_called_with("REGULAR_MARGIN")
    app.trader.switch_margin_mode.assert_not_called()
    app.cfg.execute_orders = False
    with pytest.raises(RuntimeError):
        await app.tg_set_margin_mode("isolated", "account")
    assert await app.tg_set_margin_mode("isolated", "paper") == "isolated"
    assert app.trader.set_account_margin_mode.call_count == 2


async def test_switch_market_requires_no_streams_and_updates_private_category():
    app = enabled("spot")
    app._market_symbols = AsyncMock(return_value=[SYMBOL])
    app._private_exec_worker = AsyncMock()
    app.last_prices[SYMBOL] = 100
    app.stream_refs[(SYMBOL, "1h")] = 1
    with pytest.raises(ValueError):
        await app.tg_set_market_and_leverage("linear", None)
    app.trader.set_category.assert_not_called()
    app.stream_refs.clear()
    assert await app.tg_set_market_and_leverage("linear", None) == ("linear", app.cfg.futures_leverage)
    assert not app.last_prices
    app.trader.set_category.assert_called_once_with("linear")
    app._private_exec_worker.set_category.assert_awaited_once_with("linear")
    app.trader.set_leverage.assert_not_called()
    app.trader.set_leverage.return_value = {"retCode": 0}
    assert await app.tg_set_market_and_leverage("linear", 5) == ("linear", 5)
    app.trader.set_leverage.assert_called_once_with(SYMBOL, 5)
    app.trader.set_leverage.return_value = {"retCode": 10001}
    with pytest.raises(ValueError, match="parcial"):
        await app.tg_set_market_and_leverage("linear", 20)
    assert app.cfg.futures_leverage == 5


@pytest.mark.parametrize("connected", [True, False])
async def test_execution_requires_acknowledged_private_session(monkeypatch, connected):
    app = enabled()
    trader = app.trader
    app.trader = None
    worker = MagicMock()
    worker.stop = AsyncMock()
    worker.run = AsyncMock()
    worker.wait_connected = AsyncMock(return_value=connected)
    worker.is_connected.return_value = connected
    monkeypatch.setattr("bot.app.PrivateExecWorker", MagicMock(return_value=worker))
    monkeypatch.setattr("bot.app.BybitTrader", MagicMock(return_value=trader))
    assert await app.tg_set_execute_orders(True) == connected
    assert app.cfg.execute_orders == connected
    worker.wait_connected.assert_awaited_once_with(timeout=app.cfg.ws_ping_timeout)
    if connected:
        assert app.trader is trader
        await app.tg_set_execute_orders(False)
    assert app.trader is None and app._private_exec_task is None
    worker.stop.assert_awaited_once()
    trader.close.assert_called_once()


async def test_manual_close_paused_during_funding_keeps_live_inventory():
    app = enabled()
    position = app.pm.add(
        SYMBOL, "long", None, None, meta={"interval": "15m", "entry_at": 200, "entry": 100, "live": True}
    )

    def pause(*args):
        app.cfg.execute_orders = False
        return {"total": 0.02, "items": []}

    app.trader.get_funding_fees.side_effect = pause
    with pytest.raises(ValueError, match="sesión"):
        await app.tg_close_position(0, SYMBOL, "15m", 100, 500)
    assert position.open and not app.pm.get_stats()
    app.trader.place_reduce_only_market.assert_not_called()


async def test_two_partial_executions_before_render(monkeypatch):
    app = enabled()
    fetch = AsyncMock()
    monkeypatch.setattr("bot.app.fetch_instrument_info", fetch)
    app.trader.get_symbol_filters.return_value["priceFilter"] = {"tickSize": "0.001"}
    app.trader.place_reduce_only_market.side_effect = [ack("B"), ack("C")]
    await app._on_private_exec(
        {
            "topic": "execution",
            "data": [fill(), fill("B", execQty="0.6", execPrice="102.1"), fill("C", execQty="0.2", execPrice="101.9")],
        }
    )
    order = await app._validate_and_place(SYMBOL, ENTRY)
    await app._notify_signal_to_users(SYMBOL, "15m", ENTRY | {"order": app._build_order_msg(order)}, [0], None)
    fetch.assert_not_awaited()
    position = app.pm.get_open(SYMBOL, "15m")
    assert position.meta["price_scale"] == 3
    rendered = []

    async def render(cid, symbol, event):
        rendered.append((app.trader.place_reduce_only_market.call_count, event["label"], event["qty_remain"]))

    app._notify_trade_event = render
    await app._on_tick_price(SYMBOL, 102, None, None)
    assert rendered == [(2, "TP1", 0.4), (2, "TP2", 0.2)]
    assert position.meta["qty_remain"] == pytest.approx(0.2)
    assert position.meta["partial_pnl_bruto"] == pytest.approx(1.64)
    assert app._x_lock[SYMBOL]["qty"] == pytest.approx(0.2)


async def test_failed_signal_skips_presentation_data_and_position(monkeypatch):
    app = enabled()
    fetch = AsyncMock()
    monkeypatch.setattr("bot.app.fetch_instrument_info", fetch)
    app.notifier.send_text = AsyncMock()
    await app._notify_signal_to_users(
        SYMBOL, "15m", ENTRY | {"order": {"executed": False, "reason": "execution_unconfirmed"}}, [0], None
    )
    assert not app.pm.list_open()
    assert "Verifica Bybit" in app.notifier.send_text.await_args.args[0]
    fetch.assert_not_awaited()
