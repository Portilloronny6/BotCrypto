from decimal import Decimal
from unittest.mock import MagicMock

import pytest
from pybit.exceptions import InvalidRequestError

from bot.rest.bybit_trader import BybitTrader, OrderUncertain

SYMBOL = "BTCUSDT"
LOT = {"qtyStep": "0.1", "minOrderQty": "0.1", "maxMktOrderQty": "50", "minNotionalValue": "10"}
SPOT = {"basePrecision": "0.001", "minOrderAmt": "5", "maxMarketOrderQty": "10"}
LONG = {"side": "Buy", "size": "2.2", "avgPrice": "100", "positionIdx": 1, "symbol": SYMBOL}
SHORT = {"side": "Sell", "size": "3", "avgPrice": "97", "positionIdx": 2, "symbol": SYMBOL}


def page(*items, cursor=""):
    return {"retCode": 0, "result": {"list": list(items), "nextPageCursor": cursor}}


@pytest.fixture
def trader(monkeypatch):
    sdk = MagicMock()
    monkeypatch.setattr("bot.rest.bybit_trader.HTTP", lambda **kwargs: sdk)
    client = BybitTrader("fake", "fake", testnet=True)
    sdk.get_instruments_info.return_value = page({"symbol": SYMBOL, "lotSizeFilter": LOT})
    sdk.place_order.return_value = {"retCode": 0, "result": {"orderId": "ack"}}
    return client


def test_step_then_notional_and_bounds():
    assert BybitTrader.market_quantity(LOT, 0.259, 50) == Decimal("0.2")
    assert BybitTrader.market_quantity(SPOT, 0.0069, 1000) == Decimal(".006")
    for lot, qty, price in [
        (LOT, 0.199, 60),
        (SPOT, 0.00499, 1100),
        (LOT, 51, 100),
        (SPOT, 11, 100),
        ({}, 1, 100),
        (LOT, 0, 100),
        (LOT, float("nan"), 100),
        (LOT, 1, float("inf")),
    ]:
        with pytest.raises(ValueError):
            BybitTrader.market_quantity(lot, qty, price)


def test_linear_reads_paginate_both_coins_and_filter_empty(trader):
    api = trader._http
    api.get_positions.side_effect = [page(LONG, cursor="abc"), page(SHORT), page({"size": "0", "side": ""})]
    assert trader.list_linear_positions() == [LONG, SHORT]
    assert [c.kwargs for c in api.get_positions.call_args_list] == [
        {"category": "linear", "settleCoin": "USDT", "limit": 200},
        {"category": "linear", "settleCoin": "USDT", "limit": 200, "cursor": "abc"},
        {"category": "linear", "settleCoin": "USDC", "limit": 200},
    ]


def test_bidirectional_positions_and_hedge_orders(trader):
    api = trader._http
    api.get_positions.return_value = page(LONG, SHORT)
    pos = trader.get_position("btcusdt")
    assert pos["side"] == "BUY" and pos["size"] == 2.2 and pos["sides"] == {"BUY", "SELL"}
    trader.place_market_order(SYMBOL, "SELL", 0.39)
    trader.place_reduce_only_market(SYMBOL, "SELL", 6)
    trader.place_reduce_only_market(SYMBOL, "BUY", 0.29)
    calls = [c.kwargs for c in api.place_order.call_args_list]
    assert [(c["qty"], c["side"], c["positionIdx"], c.get("reduceOnly")) for c in calls] == [
        ("0.3", "Sell", 2, None),
        ("2.2", "Sell", 1, True),
        ("0.2", "Buy", 2, True),
    ]
    assert len({c["orderLinkId"] for c in calls}) == 3
    api.get_instruments_info.assert_called_once_with(category="linear", symbol=SYMBOL)


def test_never_retry_uncertain_market_request(trader):
    api = trader._http
    api.get_positions.return_value = page(LONG)
    api.place_order.side_effect = TimeoutError()
    with pytest.raises(OrderUncertain) as error:
        trader.place_reduce_only_market(SYMBOL, "SELL", 1)
    api.place_order.assert_called_once()
    assert error.value.link_id == api.place_order.call_args.kwargs["orderLinkId"]


def test_explicit_reduce_rejection_rechecks_size(trader):
    api = trader._http
    api.get_positions.side_effect = [page(LONG), page()]
    api.place_order.side_effect = InvalidRequestError("", "reduce", 110017, "", {})
    assert trader.place_reduce_only_market(SYMBOL, "SELL", 1) is None
    assert api.get_positions.call_count == 2 and api.place_order.call_count == 1


@pytest.mark.parametrize(
    "error", [{"retCode": 10001}, page({"size": "nan", "side": "Buy"}), page({"size": "1", "side": ""})]
)
def test_unreadable_position_is_not_closed(trader, error):
    trader._http.get_positions.return_value = error
    with pytest.raises((ValueError, RuntimeError)):
        trader.flatten_position(SYMBOL, poll=0)
    trader._http.place_order.assert_not_called()


def test_flatten_verifies_result_without_cancelling_other_orders(trader):
    api = trader._http
    api.get_positions.side_effect = [page(LONG), page(LONG), page()]
    result = trader.flatten_position(SYMBOL, poll=0)
    assert result["remaining"] == 0 and result["retries"] == 1
    api.cancel_order.assert_not_called()
    api.get_positions.side_effect = None
    api.get_positions.return_value = page(SHORT)
    result = trader.flatten_position(SYMBOL, max_retries=1, poll=0)
    assert result["remaining"] == 3


def test_spot_sell_caps_inventory_without_mutating_active_market(trader):
    api = trader._http
    api.get_instruments_info.return_value = page({"symbol": SYMBOL, "lotSizeFilter": SPOT})
    wallet = {
        "coin": "BTC",
        "walletBalance": "2.3459",
        "locked": "0.1",
        "bonus": "0.2",
        "spotBorrow": ".01",
        "availableToWithdraw": "50",
    }
    api.get_wallet_balance.return_value = page({"coin": [wallet]})
    trader.place_spot_market_sell("btcusdt", 3)
    assert trader.category == "linear"
    api.get_wallet_balance.assert_called_once_with(accountType="UNIFIED", coin="BTC")
    call = api.place_order.call_args.kwargs
    assert call["category"] == "spot" and call["marketUnit"] == "baseCoin"
    assert call["qty"] == "2.035" and call["side"] == "Sell"
    api.cancel_order.assert_not_called()
    with pytest.raises(ValueError):
        trader.place_spot_market_sell(SYMBOL, 0)
    assert api.place_order.call_count == 1


def test_order_lookup_and_wallet(trader):
    api = trader._http
    api.get_open_orders.return_value = page()
    api.get_order_history.return_value = page({"orderId": "another"}, {"orderId": "id", "orderStatus": "Filled"})
    assert trader.get_order_status(SYMBOL, "spot", "id")["orderStatus"] == "Filled"
    api.get_wallet_balance.return_value = page({"totalEquity": "55", "totalAvailableBalance": "44"})
    assert trader.get_wallet_overview() == {"total": 55.0, "available": 44.0, "accountType": "UNIFIED"}
    trader.close()
    api.client.close.assert_called_once()


def test_settlement_funding_windows_sign_and_cursor(trader):
    api = trader._http
    week = 7 * 86400000
    api.get_transaction_log.side_effect = [
        page(
            {"symbol": SYMBOL, "transactionTime": "60", "funding": "-0.8", "cashFlow": "123"},
            {"symbol": "ETHUSDT", "transactionTime": "60", "funding": "54"},
            cursor="p2",
        ),
        page(
            {"symbol": SYMBOL, "transactionTime": "90", "funding": "0.2"},
            {"symbol": SYMBOL, "transactionTime": "93", "cashFlow": "8"},
        ),
        page({"symbol": SYMBOL, "transactionTime": str(week + 23), "funding": "0.3"}),
    ]
    fees = trader.get_funding_fees(SYMBOL, 0, week + 24)
    assert fees["total"] == pytest.approx(-0.3)
    assert [row["amount"] for row in fees["items"]] == [-0.8, 0.2, 0.3]
    first, second, third = [c.kwargs for c in api.get_transaction_log.call_args_list]
    assert first["type"] == "SETTLEMENT" and first["endTime"] == week - 1
    assert second["cursor"] == "p2" and third["startTime"] == week and "cursor" not in third


def test_history_uses_v5_parameters_only(trader):
    api = trader._http
    api.get_executions.return_value = page({"execId": "one"})
    api.get_closed_pnl.return_value = page({"orderId": "two"})
    assert trader.get_trade_history("spot", 1000) == [{"execId": "one"}]
    assert trader.get_trade_history("linear", 5, closed=True) == [{"orderId": "two"}]
    api.get_executions.assert_called_once_with(category="spot", limit=100)
    api.get_closed_pnl.assert_called_once_with(category="linear", limit=5)


@pytest.mark.parametrize("status", [3, 4, 5, 6])
def test_unified_margin_changes_must_explicitly_target_account(trader, status):
    api = trader._http
    api.get_account_info.return_value = {
        "retCode": 0,
        "result": {"unifiedMarginStatus": str(status), "marginMode": "REGULAR_MARGIN"},
    }
    assert trader.margin_switch_scope() == "account"
    with pytest.raises(RuntimeError):
        trader.set_isolated(SYMBOL, 5)
    api.set_margin_mode.assert_not_called()
    api.switch_margin_mode.assert_not_called()
    api.set_margin_mode.return_value = {"retCode": 0, "result": {"reasons": []}}
    trader.set_account_margin_mode("cross")
    api.set_margin_mode.assert_called_once_with(setMarginMode="REGULAR_MARGIN")
    api.set_margin_mode.return_value = {"retCode": 0, "result": {"reasons": [{"reasonCode": "3400000"}]}}
    with pytest.raises(RuntimeError):
        trader.set_account_margin_mode("isolated")


@pytest.mark.parametrize("response", [{"retCode": 10001}, {}, {"retCode": 0, "result": {"unifiedMarginStatus": 8}}])
def test_unknown_account_never_falls_back_to_symbol(trader, response):
    api = trader._http
    api.get_account_info.return_value = response
    with pytest.raises(RuntimeError):
        trader.set_cross(SYMBOL, 5)
    api.set_margin_mode.assert_not_called()
    api.switch_margin_mode.assert_not_called()


def test_leverage_noop_and_rejection(trader):
    api = trader._http
    api.set_leverage.side_effect = [
        InvalidRequestError("", "unchanged", 110043, "", {}),
        {"retCode": 10001},
        {"retCode": 0},
    ]
    assert trader.set_leverage(SYMBOL, 5)["ok"]
    with pytest.raises(RuntimeError):
        trader.set_leverage(SYMBOL, 5)
    assert trader.set_leverage(SYMBOL, 5)["retCode"] == 0
    api.set_leverage.assert_called_with(category="linear", symbol=SYMBOL, buyLeverage="5", sellLeverage="5")
