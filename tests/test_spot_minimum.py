"""Entradas spot por importe, inventario neto y parciales pequeños. No accede a Bybit."""

from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock

import pytest

from bot.app import App
from bot.config import Config
from bot.notify.telegram import TelegramNotifier
from bot.positions.manager import PositionManager
from bot.rest.bybit_trader import BybitTrader
from bot.spot import entry_usdt, partial_sale
from bot.utils.helpers import DEPENDENCY_PROFILES

SYMBOL = "BTCUSDT"
LOT = {
    "minOrderAmt": "5",
    "maxOrderAmt": "100000",
    "quotePrecision": "0.0000001",
    "basePrecision": "0.000001",
    "minOrderQty": "0.000001",
}
ROOTS = [(p, tf) for p, rules in DEPENDENCY_PROFILES.items() for tf in rules]
SIGNAL = {"symbol": SYMBOL, "interval": "15m", "type": "BUY", "price": 100.0, "ema_slow_raw": 99.0}


@pytest.mark.parametrize(("profile", "tf"), ROOTS)
@pytest.mark.parametrize("direction", ["BUY", "SELL", "BOTH"])
def test_same_spot_minimum_for_all_profiles_and_directions(profile, tf, direction):
    app = App(
        Config(
            dependency_profile=profile, trade_direction=direction, market="spot", fake_capital_usdt=240, order_pct=0.01
        )
    )
    sig = SIGNAL | {"interval": tf, "type": "SELL" if direction == "SELL" else "BUY", "price": 93127.31}
    meta = app._entry_metadata(SYMBOL, tf, sig, {"spot_lot": LOT}, {}, 123)
    assert meta["qty"] * sig["price"] == pytest.approx(10)
    assert meta["quote_usdt"] == 10
    assert meta["spot_lot"] == LOT


@pytest.mark.parametrize(
    ("cfg", "expected"),
    [
        ({"order_qty": 0.02, "order_usd": 70}, 10),
        ({"order_qty": 0.26, "order_usd": 70}, 26),
        ({"order_usd": 2.5, "order_pct": 0.1}, 10),
        ({"order_usd": 20.25}, 20.25),
        ({"order_pct": 0.001}, 10),
        ({"order_pct": 0.02}, 20),
        ({"order_pct": 0}, 0),
        ({"fake_capital_usdt": 9.99}, 0),
        ({"fake_capital_usdt": 10}, 10),
        ({"fake_capital_usdt": 0}, 0),
    ],
)
def test_floor_respects_positive_size_precedence_and_insufficient_paper_funds(cfg, expected):
    app = App(Config(market="spot", **cfg))
    assert app._compute_order_qty(SYMBOL, 100) * 100 == pytest.approx(expected)
    assert app._compute_order_qty(SYMBOL, None) == 0
    assert app._compute_order_qty(SYMBOL, float("nan")) == 0


def test_minimum_does_not_change_futures_or_convert_other_quote_currencies():
    for m, s in [("linear", SYMBOL), ("spot", "ETHBTC")]:
        app = App(Config(market=m, order_usd=1))
        assert app._order_size(s, 100) == (0.01, None)
    app = App(Config(market="linear", fake_capital_usdt=100, order_pct=0.01, futures_leverage=3))
    assert app._order_size(SYMBOL, 100) == (0.03, None)


def test_quote_precision_and_larger_exchange_restrictions():
    assert entry_usdt(0.01, LOT) == 10
    assert entry_usdt(12.1299, LOT | {"quotePrecision": ".01"}) == Decimal("12.12")
    assert entry_usdt(5, LOT | {"quotePrecision": ".03"}) == Decimal("10.02")
    for value, patch in [
        (0, {}),
        (-1, {}),
        (float("nan"), {}),
        (float("inf"), {}),
        (1, {"minOrderAmt": "15"}),
        (201, {"maxOrderAmt": "200"}),
        (1, {"quotePrecision": "0"}),
        (10, {"quotePrecision": "abc"}),
    ]:
        with pytest.raises(ValueError):
            entry_usdt(value, LOT | patch)


def test_spot_uses_quote_amount_and_sells_by_base(monkeypatch):
    client = MagicMock()
    monkeypatch.setattr("bot.rest.bybit_trader.HTTP", lambda **kwargs: client)
    trader = BybitTrader("fake", "fake", testnet=True, category="spot")
    client.get_instruments_info.return_value = {
        "retCode": 0,
        "result": {"list": [{"symbol": SYMBOL, "lotSizeFilter": LOT}]},
    }
    client.place_order.return_value = {"retCode": 0, "result": {"orderId": "ack"}}
    trader.place_market_order(SYMBOL, "BUY", 0.000107, quote_amount=Decimal("9.999"))
    sent = client.place_order.call_args.kwargs
    assert sent["marketUnit"] == "quoteCoin" and Decimal(sent["qty"]) == 10 and sent["isLeverage"] == 0
    trader.place_market_order(SYMBOL, "SELL", 0.00006)
    sale = client.place_order.call_args.kwargs
    assert sale["marketUnit"] == "baseCoin" and Decimal(sale["qty"]) == Decimal(".00006")
    with pytest.raises(ValueError):
        trader.place_market_order(SYMBOL, "SELL", 0.00009, quote_amount=Decimal("10"))
    with pytest.raises(ValueError):
        trader.place_market_order(SYMBOL, "BUY", 0.00009)
    assert client.place_order.call_count == 2


def live(**settings):
    cfg = Config(
        market="spot",
        bybit_testnet=True,
        bybit_api_key="dummy",
        bybit_api_secret="dummy",
        auto_open_positions=True,
        execute_orders=True,
        **settings,
    )
    app = App(cfg)
    app.trader = MagicMock()
    app.trader.get_symbol_filters.return_value = {"lotSizeFilter": LOT}
    app.trader.get_wallet_overview.return_value = {"total": 100.0, "available": 100.0}
    app.trader.place_market_order.return_value = {"retCode": 0, "result": {"orderId": "buy"}}
    return app


@pytest.mark.parametrize("cfg", [dict(order_qty=0.01), dict(order_usd=2), dict(order_pct=0.01)])
async def test_real_route_checks_quote_filled_and_keeps_real_net_inventory(cfg, monkeypatch):
    app = live(**cfg)
    monkeypatch.setattr("bot.app.asyncio.sleep", AsyncMock())
    await app._on_private_exec(
        {
            "topic": "execution",
            "data": [
                {
                    "category": "spot",
                    "orderId": "buy",
                    "execId": "1",
                    "symbol": SYMBOL,
                    "execQty": "0.1",
                    "execPrice": "99",
                    "execFee": "0.0001",
                    "feeCurrency": "BTC",
                }
            ],
        }
    )
    # El primer fill ya alcanza la cantidad base estimada, pero solo suma 9.90 USDT.
    app.trader.get_order_status.return_value = {
        "orderStatus": "Filled",
        "cumExecQty": ".101",
        "avgPrice": "99.00990099",
        "cumFeeDetail": {"BTC": ".000101"},
    }
    actual = await app._validate_and_place(SYMBOL, SIGNAL)
    assert actual["executed"] and actual["quote_usdt"] == 10
    app.trader.get_order_status.assert_called_once()
    app.trader.place_market_order.assert_called_once_with(SYMBOL, "BUY", 0.1, quote_amount=Decimal("10"))
    assert actual["position_qty"] == 0.100899
    await app._notify_signal_to_users(SYMBOL, "15m", SIGNAL | {"order": app._build_order_msg(actual)}, [0], None)
    position = app.pm.get_open(SYMBOL, "15m")
    assert position.meta["spot_lot"] == LOT and position.meta["qty_init"] == 0.100899
    await app._on_trade_price(SYMBOL, 101.0)
    assert position.meta["tp1_held"] and position.meta["tp2_held"]
    app.trader.place_spot_market_sell.assert_not_called()
    app.trader.place_spot_market_sell.return_value = {"retCode": 0, "result": {"orderId": "sale"}}
    app.trader.get_order_status.return_value = {"orderStatus": "Filled", "cumExecQty": ".100899", "avgPrice": "100.5"}
    await app._on_trade_price(SYMBOL, 100.5)
    app.trader.place_spot_market_sell.assert_called_once_with(SYMBOL, 0.100899)
    assert not position.open and SYMBOL not in app._x_lock


async def test_partial_fill_under_floor_is_never_topped_up(monkeypatch):
    app = live(order_usd=2)
    monkeypatch.setattr("bot.app.asyncio.sleep", AsyncMock())
    app.trader.get_order_status.return_value = {
        "orderStatus": "PartiallyFilledCanceled",
        "cumExecQty": ".08",
        "avgPrice": "100",
    }
    actual = await app._validate_and_place(SYMBOL, SIGNAL)
    assert actual["executed"] and actual["quote_usdt"] == 10 and actual["position_qty"] == 0.08
    assert (await app._validate_and_place(SYMBOL, SIGNAL))["reason"] == "locked_wait_close"
    assert app.trader.place_market_order.call_count == 1


async def test_paper_skip_small_sales_and_total_close(monkeypatch):
    app = App(Config(market="spot", auto_open_positions=True, fake_capital_usdt=500))
    monkeypatch.setattr("bot.app.fetch_instrument_info", AsyncMock(return_value={"lotSizeFilter": LOT}))
    await app._notify_signal_to_users(SYMBOL, "15m", SIGNAL, [0], None)
    position = app.pm.get_open(SYMBOL, "15m")
    assert position.meta["qty_init"] == 0.1 and position.meta["quote_usdt"] == 10
    await app._on_trade_price(SYMBOL, 100.7)
    assert position.meta["tp1_held"] and position.meta["tp2_held"] and position.meta["be_locked"]
    assert position.meta["qty_remain"] == 0.1 and not position.meta.get("partial_count")
    assert app._paper_get_balance() == 500
    await app._on_trade_price(SYMBOL, 100.3)
    assert not position.open
    assert app._paper_get_balance() == pytest.approx(500 + 0.03 - 0.02003)
    assert app.trader is None


async def test_insufficient_cash_or_disabled_sizing_never_opens_paper_position(monkeypatch):
    monkeypatch.setattr("bot.app.fetch_instrument_info", AsyncMock(return_value={"lotSizeFilter": LOT}))
    for cfg in [{"fake_capital_usdt": 9.99}, {"order_pct": 0}]:
        app = App(Config(market="spot", auto_open_positions=True, **cfg))
        await app._notify_signal_to_users(SYMBOL, "15m", SIGNAL, [0], None)
        assert not app.pm.list_open()


def test_no_sale_that_creates_dust_and_larger_sizes_still_split():
    assert partial_sale(LOT, 0.1, 0.1, 0.6, 100.4, 100) is None
    assert partial_sale(LOT, 0.1, 0.1, 0.2, 100.6, 100) is None
    assert partial_sale(LOT, 0.1, 0.1, 0.5, 100.4, 100) == (0.05, 0.05)
    assert partial_sale(LOT, 0.1, 0.1, 1, 100.4, 100) == (0.1, 0.0)
    assert partial_sale(LOT, 0.3, 0.3, 0.6, 100.4, 100) == (0.18, 0.12)
    assert partial_sale(LOT, 0.3, 0.12, 0.2, 100.6, 100) == (0.06, 0.06)
    assert partial_sale(LOT, 0.10001, 0.10001, 0.5, 100.4, 100) == (0.050005, 0.050005)
    assert partial_sale(LOT | {"minOrderQty": ".08"}, 0.12, 0.12, 0.5, 100.4, 100) is None
    assert partial_sale(LOT | {"basePrecision": ".1"}, 0.15, 0.15, 0.6, 100.4, 100) is None


@pytest.mark.parametrize(("notional", "partials"), [(10, 0), (15, 1), (24, 1), (25, 2), (50, 2)])
def test_crossing_two_targets_and_remaining_value(notional, partials):
    pm = PositionManager()
    q = notional / 100.0
    meta = dict(
        entry=100.0,
        qty=q,
        qty_init=q,
        spot_lot=LOT,
        category="spot",
        interval="15m",
        tp1_pct=0.003,
        tp2_pct=0.005,
        tp1_frac=0.6,
        tp2_frac=0.2,
        trail_pct=0.003,
    )
    position = pm.add(SYMBOL, "long", None, None, meta)
    result = [ev for ev in pm.on_price(SYMBOL, 101) if ev["type"] == "TP_PARTIAL"]
    assert len(result) == partials
    assert sum(x["qty"] for x in result) + position.meta["qty_remain"] == pytest.approx(q)
    assert position.meta["qty_remain"] * 100 >= 5 - 1e-10
    assert not [ev for ev in pm.on_price(SYMBOL, 101) if ev["type"] == "TP_PARTIAL"]


def test_telegram_setup_explains_minimum_and_skips():
    app = App(Config(order_usd=3, market="spot"))
    meta = app._entry_metadata(SYMBOL, "15m", SIGNAL, {"spot_lot": LOT}, {}, 123)
    msg = TelegramNotifier.fmt_open_setup({"symbol": SYMBOL, "side": "long", "price": 100, "meta": meta})
    assert "10 USDT" in msg and "5 USDT" in msg and "seguimiento" in msg
