from unittest.mock import AsyncMock

import pytest

from bot.alerts.liquidations import LiquidationManager
from bot.alerts.manager import AlertManager


async def test_price_alerts_share_one_subscription():
    send, retain, release = AsyncMock(), AsyncMock(), AsyncMock()
    alerts = AlertManager(["CUSTOMUSDT"], send, retain, release)
    symbol = "CUSTOMUSDT"
    await alerts.add_percent(9, symbol, 5, repeat=False)
    await alerts.add_absolute(9, symbol, 105, "up", repeat=False)
    third = await alerts.add_absolute(7, symbol, 90, "down")
    retain.assert_awaited_once_with(symbol)
    for value in (100, float("nan"), 106, 113):
        await alerts.on_price(symbol, value)
    assert send.await_count == 2
    assert {call.args[0] for call in send.await_args_list} == {9}
    await alerts.remove_all_for_chat(9)
    release.assert_not_awaited()
    assert await alerts.remove(7, third.id)
    assert not await alerts.remove(7, third.id)
    release.assert_awaited_once_with(symbol)
    assert not alerts._symbol_refs and not alerts.rules_by_chat


async def test_invalid_alerts_do_not_start_streams():
    retain = AsyncMock()
    alerts = AlertManager(["BTCUSDT"], AsyncMock(), retain, AsyncMock())
    for invalid in [0, -5, float("inf"), float("nan")]:
        with pytest.raises(ValueError):
            await alerts.add_absolute(1, "BTCUSDT", invalid)
        with pytest.raises(ValueError):
            await alerts.add_percent(1, "BTCUSDT", invalid)
    with pytest.raises(ValueError):
        await alerts.add_absolute(1, "NOTALLOWED", 100)
    retain.assert_not_awaited()


async def test_liquidation_per_symbol_and_only_subscribed_chats():
    mux, send = AsyncMock(), AsyncMock()
    manager = LiquidationManager(["BTCUSDT"], send, mux=mux)
    for chat in [1, 1, 2]:
        await manager.subscribe(chat, "btcusdt")
    mux.subscribe.assert_awaited_once()
    topic, callback = mux.subscribe.await_args.args
    assert topic == "allLiquidation.BTCUSDT"
    assert await manager.unsubscribe(1, "BTCUSDT")
    mux.unsubscribe.assert_not_awaited()
    await callback({"topic": topic, "data": [{"S": "Buy", "s": "BTCUSDT", "p": "100", "v": "1"}]})
    assert send.await_args.args[0] == 2 and "BTCUSDT" in send.await_args.args[1]
    await manager.shutdown()
    mux.unsubscribe.assert_awaited_once_with(topic, callback)
    assert not manager.list_for_chat(2)
