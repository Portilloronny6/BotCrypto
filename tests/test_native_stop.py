"""Cierres hechos fuera del bot y stop de respaldo en Bybit, contra una cuenta simulada en memoria."""

import asyncio
import itertools
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pybit.exceptions import FailedRequestError, InvalidRequestError

from bot.app import App
from bot.config import Config
from bot.notify.telegram import TelegramNotifier, close_reason
from bot.positions import exits
from bot.rest.bybit_trader import BybitTrader
from bot.rest.executions import reduction

SYMBOL = "BTCUSDT"
TF = "1h"
FEE = 0.0005
SIDES = pytest.mark.parametrize("side", ["BUY", "SELL"])


def refused(code):
    return InvalidRequestError("", "demo", code, "", {})


def ok(**result):
    return {"retCode": 0, "result": result}


class FakeBybit:
    """Cuenta en modo unidireccional. Reproduce lo que el bot consulta a través del SDK de pybit."""

    def __init__(self):
        self.price, self.net, self.stop, self.liquidation = 100.0, 0.0, "", ""
        self.online = True
        self.app = self.loop = None
        self.executions, self.orders, self.sent, self.stops, self.unpublished = [], {}, [], [], []
        self.before_order = self.stop_error = self.place_error = None
        self.wallet = 0.0
        self._ids = itertools.count(1)

    def trade(self, side, qty, price=None, *, category="linear", split=1, **extra):
        """Ejecuta en el libro y prepara el aviso del canal privado."""
        price, order_id = price or self.price, extra.pop("orderId", None) or f"X{next(self._ids)}"
        sign = 1 if side == "Buy" else -1
        for _ in range(split):
            part = qty / split
            closed = min(part, abs(self.net)) if self.net * sign < 0 else 0.0
            self.net = round(self.net + sign * part, 9)
            if category == "spot":
                self.wallet = round(self.wallet + sign * part, 9)
            row = {
                "symbol": SYMBOL,
                "side": side,
                "orderId": order_id,
                "execId": f"E{next(self._ids)}",
                "execQty": str(part),
                "execPrice": str(price),
                "execFee": str(part * price * FEE),
                "feeCurrency": "USDT",
                "execType": "Trade",
                "execTime": str(int(time.time() * 1000) + next(self._ids)),
                "closedSize": str(closed) if category == "linear" else "",
                "isMaker": False,
                "createType": "CreateByUser",
                **extra,
            }
            self.executions.insert(0, row)
            self.unpublished.append({**row, "category": category})
        if not self.net:
            self.stop = ""
        return order_id

    def move(self, price):
        """Cambia el precio de marca y dispara el stop de Bybit si corresponde."""
        self.price = price
        if self.stop and self.net and (price - float(self.stop)) * (1 if self.net > 0 else -1) <= 0:
            origin = {"createType": "CreateByStopLoss", "stopOrderType": "StopLoss"}
            self.trade("Sell" if self.net > 0 else "Buy", abs(self.net), **origin)

    async def publish(self):
        rows, self.unpublished = self.unpublished, []
        if rows and self.online:
            await self.app._on_private_exec({"topic": "execution", "data": rows})

    # --- Métodos de pybit que usa el bot, llamados desde otro hilo ---

    def place_order(self, **req):
        self.sent.append(req)
        if self.before_order:
            hook, self.before_order = self.before_order, None
            hook()
        if self.place_error:
            raise self.place_error
        order_id, qty = f"B{next(self._ids)}", float(req["qty"])
        sign = 1 if req["side"] == "Buy" else -1
        filled = min(qty, abs(self.net)) if req.get("reduceOnly") and self.net * sign < 0 else qty
        if req.get("reduceOnly") and self.net * sign >= 0:
            filled = 0.0
        if filled:
            self.trade(req["side"], filled, orderId=order_id, category=req["category"])
        self.orders[order_id] = {
            "orderId": order_id,
            "orderLinkId": req["orderLinkId"],
            "orderStatus": "Filled" if filled == qty else "Cancelled",
            "cumExecQty": str(filled),
            "avgPrice": str(self.price) if filled else "",
            "cumFeeDetail": {"USDT": str(filled * self.price * FEE)},
        }
        # Bybit publica la ejecución antes de que llegue el acuse por REST.
        asyncio.run_coroutine_threadsafe(self.publish(), self.loop).result(2)
        return ok(orderId=order_id)

    def set_trading_stop(self, **req):
        if self.stop_error:
            raise self.stop_error
        if not self.net:
            raise refused(10001)
        if (self.price - float(req["stopLoss"])) * (1 if self.net > 0 else -1) <= 0:
            raise refused(10001)
        if self.stop and float(self.stop) == float(req["stopLoss"]):
            raise refused(34040)
        self.stop = req["stopLoss"]
        self.stops.append(req)
        return ok()

    def get_positions(self, **req):
        leg = {
            "symbol": SYMBOL,
            "side": "Buy" if self.net > 0 else "Sell" if self.net < 0 else "",
            "size": str(abs(self.net)),
            "avgPrice": "100",
            "positionIdx": 0,
            "liqPrice": self.liquidation,
            "stopLoss": self.stop,
        }
        return ok(list=[leg])

    def get_executions(self, **req):
        return ok(list=[dict(row) for row in self.executions], nextPageCursor="")

    def get_open_orders(self, **req):
        key = "orderId" if "orderId" in req else "orderLinkId"
        return ok(list=[row for row in self.orders.values() if row[key] == req.get(key)])

    get_order_history = get_open_orders

    def get_instruments_info(self, **req):
        lot = {"qtyStep": "0.001", "basePrecision": "0.001", "minOrderQty": "0.001"}
        return ok(list=[{"symbol": SYMBOL, "lotSizeFilter": lot, "priceFilter": {"tickSize": "0.1"}}])

    def get_wallet_balance(self, **req):
        return ok(list=[{"coin": [{"coin": "BTC", "walletBalance": str(self.wallet)}]}])


def settings(**changes):
    values = dict(
        market="linear",
        order_qty=1,
        execute_orders=True,
        bybit_api_key="dummy",
        bybit_api_secret="dummy",
        bybit_testnet=True,
        auto_open_positions=True,
        trade_direction="BOTH",
        native_stop_pct=0.005,
    )
    return Config(**(values | changes))


@pytest.fixture
def start(monkeypatch):
    """Crea el bot conectado a la cuenta simulada."""

    def build(**changes):
        bybit = FakeBybit()
        monkeypatch.setattr("bot.rest.bybit_trader.HTTP", lambda **kwargs: bybit)
        app = App(settings(**changes))
        app.trader = BybitTrader("dummy", "dummy", testnet=True, category=app.cfg.market)
        app.notifier.send_text = AsyncMock()
        bybit.app, bybit.loop = app, asyncio.get_running_loop()
        return app, bybit

    monkeypatch.setattr("bot.app.fetch_instrument_info", AsyncMock(return_value={}))
    return build


async def enter(app, side="BUY"):
    signal = dict(symbol=SYMBOL, interval=TF, type=side, price=100.0, atr=1.0, ema_slow=100, closed_at=1000)
    order = await app._validate_and_place(SYMBOL, signal)
    assert order["executed"]
    await app._notify_signal_to_users(SYMBOL, TF, signal | {"order": app._build_order_msg(order)}, [0], None)
    app.notifier.send_text.reset_mock()
    return app.pm.get_open(SYMBOL, TF)


async def tick(app, *, times=1):
    """Una vuelta del vigilante, con los plazos ya vencidos."""
    for _ in range(times):
        for tracked in app._x_lock.values():
            for name in ("check", "unsure", "guard"):
                if name in tracked:
                    tracked[name]["next"] = 0
        await app.recovery.run()
        await app.native_stop.run()


async def price(app, bybit, value):
    bybit.move(value)
    await app._on_tick_price(SYMBOL, value, None, None)


def texts(app):
    return [call.args[0] for call in app.notifier.send_text.await_args_list]


def away(side, distance):
    """Precio a favor de la posición si la distancia es positiva."""
    return 100 + distance if side == "BUY" else 100 - distance


def closing(side):
    return "Sell" if side == "BUY" else "Buy"


def closes(bybit):
    return [req for req in bybit.sent if req.get("reduceOnly")]


def pnl(app, side):
    return app.pm.get_stats()[SYMBOL][TF]["long" if side == "BUY" else "short"]["pnl"]


# --- Cierres hechos fuera del bot ---


@SIDES
@pytest.mark.parametrize("split", [1, 4])
async def test_close_from_the_bybit_app_is_booked_once_with_real_costs(start, side, split):
    app, bybit = start()
    position = await enter(app, side)
    exit_price = away(side, 2)
    bybit.trade(closing(side), 1, exit_price, split=split)
    await bybit.publish()
    assert position.open, "El canal privado solo anota. La posición se consulta antes de decidir"
    await tick(app, times=3)
    assert not position.open and SYMBOL not in app._x_lock and not app.pm.list_open()
    assert pnl(app, side) == pytest.approx(2 - 100 * FEE - exit_price * FEE)
    assert position.meta["fees_close"] == pytest.approx(exit_price * FEE)
    assert len(texts(app)) == 1 and "EXTERNAL_FILL" in texts(app)[0]
    assert not closes(bybit), "Solo se registra. No se envía ninguna orden"
    assert (await enter(app, side)).open, "El símbolo queda libre para otra entrada"


async def test_a_reduction_waits_for_its_last_execution(start):
    app, bybit = start()
    await enter(app)
    bybit.trade("Sell", 0.5, 99)
    await bybit.publish()
    await app.recovery.run()
    assert not texts(app) and app._x_lock[SYMBOL]["qty"] == 1


@SIDES
async def test_partial_external_reduction_keeps_managing_the_rest(start, side):
    app, bybit = start()
    position = await enter(app, side)
    bybit.trade(closing(side), 0.4, away(side, 1))
    await bybit.publish()
    await tick(app)
    assert position.open and app._x_lock[SYMBOL]["qty"] == pytest.approx(0.6)
    assert position.meta["qty_remain"] == pytest.approx(0.6)
    assert position.meta["partial_pnl_bruto"] == pytest.approx(0.4)
    assert position.meta["partial_fees_close"] == pytest.approx(0.4 * away(side, 1) * FEE)
    assert len(texts(app)) == 1
    await price(app, bybit, away(side, -3.1))
    assert not position.open and float(closes(bybit)[0]["qty"]) == pytest.approx(0.6)
    assert pnl(app, side) == pytest.approx(0.4 - 0.6 * 3.1 - position.meta["fees_total"])


async def test_executions_that_arrive_during_the_check_are_not_lost(start):
    app, bybit = start()
    position = await enter(app)
    bybit.trade("Sell", 0.4, 99)
    await bybit.publish()
    missing = app.recovery._missing

    async def slow(sym, tracked):
        result = await missing(sym, tracked)
        app.recovery._missing = missing
        bybit.trade("Sell", 0.6, 98)
        await bybit.publish()
        return result

    app.recovery._missing = slow
    await tick(app)
    assert position.meta["qty_remain"] == pytest.approx(0.6)
    await tick(app)
    assert not position.open and SYMBOL not in app._x_lock
    # El reparto entre los dos avisos puede variar. El resultado total es exacto.
    assert pnl(app, "BUY") == pytest.approx(-0.4 * 1 - 0.6 * 2 - 100 * FEE - (0.4 * 99 + 0.6 * 98) * FEE)


async def test_reducing_a_manual_addition_is_not_a_bot_close(start):
    app, bybit = start()
    position = await enter(app)
    bybit.trade("Buy", 1, 101)
    bybit.trade("Sell", 1, 102)
    await bybit.publish()
    await tick(app, times=4)
    assert position.open and app._x_lock[SYMBOL]["qty"] == 1 and not texts(app)
    assert "check" not in app._x_lock[SYMBOL]
    bybit.trade("Sell", 1, 97)
    await bybit.publish()
    await tick(app)
    assert not position.open and pnl(app, "BUY") == pytest.approx(-3 - 197 * FEE)


async def test_order_that_flips_the_side_only_counts_up_to_zero(start):
    app, bybit = start()
    position = await enter(app)
    bybit.trade("Sell", 3, 99)
    await bybit.publish()
    await tick(app)
    assert not position.open and position.meta["fees_close"] == pytest.approx(99 * FEE)
    assert not closes(bybit) and bybit.net == -2, "La posición manual contraria no se toca"


async def test_own_partial_target_is_not_taken_for_an_external_close(start):
    app, bybit = start(exit_mode="classic")
    position = await enter(app)
    await price(app, bybit, 100.4)
    assert position.meta["tp1_done"] and app._x_lock[SYMBOL]["qty"] == pytest.approx(0.4)
    count = len(texts(app))
    await tick(app, times=4)
    assert app._x_lock[SYMBOL]["qty"] == pytest.approx(0.4) and len(texts(app)) == count
    assert "check" not in app._x_lock[SYMBOL]


async def test_own_orders_never_explain_an_external_close(start):
    """Bybit aún no lista el cierre ajeno. La venta de TP1 es la única conocida y no puede ocupar su lugar."""
    app, bybit = start(exit_mode="classic")
    position = await enter(app)
    await price(app, bybit, 100.4)
    listed = list(bybit.executions)
    bybit.online = False
    bybit.trade("Sell", 0.4, 98)
    await bybit.publish()
    complete, bybit.executions = bybit.executions, listed
    app.recovery.check(app._x_lock[SYMBOL], always=True)
    await tick(app, times=2)
    assert position.open
    bybit.executions = complete
    await tick(app)
    assert not position.open and position.meta["fees_close"] == pytest.approx((0.6 * 100.4 + 0.4 * 98) * FEE)


async def test_rejected_close_after_an_own_partial_still_warns(start):
    app, bybit = start(exit_mode="classic")
    position = await enter(app)
    await price(app, bybit, 100.4)
    app.notifier.send_text.reset_mock()
    bybit.place_error = refused(110007)
    await app._on_tick_price(SYMBOL, 99, None, None)
    assert position.open and len(texts(app)) == 1 and "no aceptó el cierre" in texts(app)[0]


async def test_missing_executions_end_in_an_estimate(start):
    app, bybit = start()
    position = await enter(app)
    app.last_prices[SYMBOL] = 98.0
    bybit.net = 0.0
    app.recovery.check(app._x_lock[SYMBOL], always=True)
    await tick(app, times=3)
    assert position.open, "Bybit puede tardar en publicar las ejecuciones"
    app._x_lock[SYMBOL]["check"]["short_since"] -= 60
    await tick(app)
    assert not position.open and "EXTERNAL_CLOSE" in texts(app)[-1]


@SIDES
async def test_entry_listed_late_is_not_closed_with_an_older_trade(start, side):
    """Bybit puede tardar en listar la entrada. El cierre anterior del mismo símbolo no es el de la nueva."""
    app, bybit = start()
    first = await enter(app, side)
    bybit.trade(closing(side), 1, away(side, -10))
    await bybit.publish()
    await tick(app, times=4)
    assert not first.open
    older = [{**row, "execTime": str(int(row["execTime"]) - 60_000)} for row in bybit.executions]
    second = await enter(app, side)
    with pytest.MonkeyPatch.context() as late:
        late.setattr(bybit, "get_positions", lambda **req: ok(list=[]))
        late.setattr(bybit, "get_executions", lambda **req: ok(list=older, nextPageCursor=""))
        await tick(app, times=4)
    await tick(app, times=4)
    assert second.open and SYMBOL in app._x_lock and not texts(app)
    assert bybit.stop, "Con la posición ya visible se coloca el stop de respaldo"


async def test_unreadable_position_is_never_assumed_closed(start):
    app, bybit = start()
    position = await enter(app)
    bybit.trade("Sell", 1, 97)
    await bybit.publish()
    readable = bybit.get_positions
    bybit.get_positions = lambda **req: {"retCode": 10001}
    await tick(app, times=5)
    assert position.open and SYMBOL in app._x_lock and not texts(app)
    bybit.get_positions = readable
    await tick(app)
    assert not position.open


async def test_external_close_without_a_managed_position_is_still_told(start):
    app, bybit = start(auto_open_positions=False)
    assert await enter(app) is None
    bybit.trade("Sell", 1, 97)
    await bybit.publish()
    await tick(app)
    assert SYMBOL not in app._x_lock and len(texts(app)) == 1 and "fuera del bot" in texts(app)[0]


async def test_spot_inventory_sold_from_the_app(start):
    app, bybit = start(market="spot", trade_direction="BUY")
    bybit.wallet = 0.5  # Inventario previo del usuario, que el bot no gestiona.
    held = app.pm.add(SYMBOL, "long", None, None, meta=dict(interval=TF, entry=100.0, qty=1.0, live=True))
    app._x_lock[SYMBOL] = {"state": "open", "side": "BUY", "interval": TF, "market": "spot", "qty": 1.0}
    bybit.trade("Buy", 1, 100, category="spot", orderId="IN")
    app._x_lock[SYMBOL]["order_id"] = "IN"
    bybit.trade("Sell", 0.5, 101, category="spot")
    await bybit.publish()
    await tick(app, times=4)
    assert held.open and app._x_lock[SYMBOL]["qty"] == 1
    bybit.trade("Sell", 1, 102, category="spot")
    await bybit.publish()
    await tick(app)
    assert not held.open and held.meta["fees_close"] == pytest.approx(102 * FEE)
    assert not bybit.stops, "El stop de respaldo es solo para futuros"


# --- Stop de respaldo ---


@SIDES
async def test_native_stop_is_placed_beyond_the_bot_stop(start, side):
    app, bybit = start()
    position = await enter(app, side)
    assert not bybit.stops
    await app.native_stop.run()
    request = bybit.stops[0]
    expected = {"category": "linear", "symbol": SYMBOL, "positionIdx": 0, "tpslMode": "Full"}
    assert request | expected | {"slTriggerBy": "MarkPrice", "slOrderType": "Market"} == request
    own, native = position.meta["trail_stop"], float(request["stopLoss"])
    assert own == pytest.approx(away(side, -3)) and native == pytest.approx(96.5 if side == "BUY" else 103.6)
    assert (own - native) * (1 if side == "BUY" else -1) > 0
    assert not texts(app)


@SIDES
async def test_native_stop_follows_the_bot_with_a_limited_frequency(start, side):
    app, bybit = start()
    position = await enter(app, side)
    await app.native_stop.run()
    for distance in (4, 5, 6):
        await price(app, bybit, away(side, distance))
        await app.native_stop.run()
    assert len(bybit.stops) == 1, "Los avances seguidos se agrupan"
    await tick(app)
    assert len(bybit.stops) == 2
    own, native = position.meta["trail_stop"], float(bybit.stop)
    assert own == pytest.approx(away(side, 3)) and 0.4 < abs(own - native) < 0.7
    await price(app, bybit, away(side, 5))
    await tick(app, times=3)
    assert len(bybit.stops) == 2, "Si el stop del bot no se mueve no hay nada que enviar"


async def test_the_watchdog_runs_both_tasks(start):
    app, bybit = start()
    position = await enter(app)
    watchdog = asyncio.create_task(app._watch_market())
    await asyncio.sleep(1.2)
    assert bybit.stop == "96.5"
    bybit.trade("Sell", 1, 99)
    await bybit.publish()
    app._x_lock[SYMBOL]["check"]["next"] = 0
    await asyncio.sleep(1)
    app._closed = True
    await asyncio.wait([watchdog], timeout=2)
    assert not position.open and len(texts(app)) == 1


@pytest.mark.parametrize("changes", [{"native_stop_pct": 0.0}, {"auto_open_positions": False}])
async def test_native_stop_is_optional(start, changes):
    app, bybit = start(**changes)
    await enter(app)
    await tick(app, times=3)
    assert not bybit.stops


def test_native_stop_is_off_by_default_and_validated(monkeypatch):
    assert Config().native_stop_pct == 0 and Config().native_stop_blocker()
    assert settings().native_stop_blocker() is None
    for changes in ({"market": "spot"}, {"execute_orders": False}, {"auto_open_positions": False}):
        assert settings(**changes).native_stop_blocker()
    for value in ("0.5", "-0.1", "nan"):
        monkeypatch.setenv("NATIVE_STOP_PCT", value)
        with pytest.raises(ValueError, match="NATIVE_STOP_PCT"):
            Config()


@SIDES
async def test_native_stop_acts_during_an_outage_and_is_found_on_reconnect(start, side):
    app, bybit = start()
    position = await enter(app, side)
    worker = SimpleNamespace(last_connect_at=1.0, is_connected=lambda: bybit.online)
    app._private_exec_worker = worker
    await tick(app, times=4)
    bybit.online = False
    bybit.move(away(side, -5))
    await bybit.publish()
    await tick(app, times=2)
    assert not bybit.net and position.open, "Sin canal privado el bot todavía no lo sabe"
    bybit.online, worker.last_connect_at = True, 2.0
    await app.recovery.run()
    await tick(app)
    assert not position.open and SYMBOL not in app._x_lock
    assert pnl(app, side) == pytest.approx(-5 - 100 * FEE - away(side, -5) * FEE)
    assert len(texts(app)) == 1 and "BYBIT_STOP" in texts(app)[0] and not closes(bybit)


@SIDES
@pytest.mark.parametrize("online", [True, False])
async def test_race_won_by_bybit_before_the_bot_reads_the_position(start, side, online):
    """El mismo salto toca los dos stops. El bot encuentra la posición vacía y no estima el precio."""
    app, bybit = start()
    position = await enter(app, side)
    await tick(app)
    bybit.move(away(side, -4))
    bybit.online = online
    await bybit.publish()
    await app._on_tick_price(SYMBOL, away(side, -6), None, None)
    await tick(app, times=3)
    assert not position.open and not closes(bybit)
    assert pnl(app, side) == pytest.approx(-4 - 100 * FEE - away(side, -4) * FEE)
    assert len(texts(app)) == 1 and "BYBIT_STOP" in texts(app)[0]


@SIDES
@pytest.mark.parametrize("rejected", [True, False])
async def test_race_won_by_bybit_while_the_bot_order_travels(start, side, rejected):
    """La posición existía al leerla. Bybit rechaza la orden del bot o la cancela sin ejecutar."""
    app, bybit = start()
    position = await enter(app, side)
    await tick(app)

    def overtake():
        bybit.move(away(side, -4))
        if rejected:
            bybit.place_error = refused(110017)

    bybit.before_order = overtake
    await app._on_tick_price(SYMBOL, away(side, -4), None, None)
    if rejected:
        await bybit.publish()
    await tick(app, times=3)
    assert not position.open and SYMBOL not in app._x_lock and not bybit.net
    assert pnl(app, side) == pytest.approx(-4 - 100 * FEE - away(side, -4) * FEE)
    assert len(texts(app)) == 1 and "BYBIT_STOP" in texts(app)[0], "Un solo aviso, sin un falso rechazo"


@SIDES
@pytest.mark.parametrize("path", ["candle", "signal", "manual"])
async def test_every_exit_uses_the_real_price_of_a_bybit_close(start, side, path):
    app, bybit = start()
    position = await enter(app, side)
    await tick(app)
    bybit.move(away(side, -4))
    late, now = away(side, -6), int(time.time())
    if path == "candle":
        position.meta["exit_due"] = dict(close_long=True, close_short=True, cond_long=False, cond_short=False)
        await app._deliver(SYMBOL, await app._close_due(SYMBOL, late, now))
    elif path == "signal":
        await app._close_from_signal(SYMBOL, TF, late, now, "OPPOSITE_CONDITION")
    else:
        event = await app.tg_close_position(0, SYMBOL, TF, late, now)
        assert event["reason"] == "BYBIT_STOP" and event["exit"] == away(side, -4)
    await tick(app, times=2)
    assert not position.open and SYMBOL not in app._x_lock and not closes(bybit)
    assert pnl(app, side) == pytest.approx(-4 - 100 * FEE - away(side, -4) * FEE)
    if path != "manual":  # Telegram responde al botón con el resultado.
        assert len(texts(app)) == 1 and "BYBIT_STOP" in texts(app)[0]


@SIDES
async def test_race_won_by_the_bot(start, side):
    app, bybit = start()
    position = await enter(app, side)
    await tick(app)
    await app._on_tick_price(SYMBOL, away(side, -3.2), None, None)
    assert not position.open and len(closes(bybit)) == 1
    bybit.move(away(side, -5))
    await bybit.publish()
    await tick(app, times=3)
    assert not bybit.net and len(texts(app)) == 1 and "TRAIL_STOP" in texts(app)[0]


async def test_native_stop_closes_while_the_bot_order_is_unknown(start):
    """El bot pierde la red al enviar su cierre. La orden no llega y Bybit ejecuta el respaldo."""
    app, bybit = start()
    position = await enter(app)
    await tick(app)
    bybit.place_error, bybit.online = TimeoutError(), False
    await app._on_tick_price(SYMBOL, 96.9, None, None)
    assert position.meta["execution_unconfirmed"] and "unsure" in app._x_lock[SYMBOL]
    bybit.move(96)
    await bybit.publish()
    await tick(app, times=2)
    assert position.open, "Bybit puede tardar en listar la orden"
    app._x_lock[SYMBOL]["unsure"]["since"] -= 60
    await tick(app)
    assert not position.open and SYMBOL not in app._x_lock
    assert pnl(app, "BUY") == pytest.approx(-4 - 196 * FEE) and "BYBIT_STOP" in texts(app)[-1]


@SIDES
async def test_rejected_native_stop_warns_once_and_the_bot_keeps_control(start, side):
    app, bybit = start()
    position = await enter(app, side)
    bybit.stop_error = refused(110060)
    await tick(app, times=4)
    assert not bybit.stops and len(texts(app)) == 1
    assert "110060" in texts(app)[0] and "sin protección" in texts(app)[0]
    await price(app, bybit, away(side, -3.1))
    assert not position.open and len(closes(bybit)) == 1


async def test_native_stop_reports_when_it_recovers_or_stays_behind(start):
    app, bybit = start()
    await enter(app)
    bybit.stop_error = refused(10001)
    await tick(app)
    bybit.stop_error = None
    await tick(app)
    assert "✅" in texts(app)[-1] and bybit.stop == "96.5"
    await price(app, bybit, 104)
    bybit.stop_error = refused(10001)
    await tick(app)
    assert "continúa el anterior, en 96.5" in texts(app)[-1]


@pytest.mark.parametrize("error", [TimeoutError(), FailedRequestError("", "demo", 502, "", {})])
async def test_network_failures_are_retried_quietly_at_first(start, error):
    app, bybit = start()
    await enter(app)
    bybit.stop_error = error
    await tick(app, times=2)
    assert not texts(app)
    await app.native_stop.run()
    assert app._x_lock[SYMBOL]["guard"]["tries"] == 2, "Entre intentos hay una espera"
    await tick(app)
    assert len(texts(app)) == 1 and app._x_lock[SYMBOL]["state"] == "open"


async def test_slow_native_stop_does_not_hold_the_bot_exit(start):
    app, bybit = start()
    position = await enter(app)
    place = bybit.set_trading_stop
    bybit.set_trading_stop = lambda **req: time.sleep(0.4) or place(**req)
    placing = asyncio.create_task(app.native_stop.run())
    await asyncio.sleep(0.05)
    async with asyncio.timeout(0.3):
        await app._on_tick_price(SYMBOL, 96.9, None, None)
    assert not position.open
    await placing
    assert len(texts(app)) == 1, "El rechazo posterior al cierre no interesa a nadie"


async def test_native_stop_gives_way_when_the_classic_stop_moves_back(start):
    app, bybit = start(exit_mode="classic", ema55_trail_init_pct=0.005, ema55_trail_pre_tp1_pct=0.02)
    position = await enter(app)
    await tick(app)
    assert bybit.stop == "99.0"
    await price(app, bybit, 99.9)
    await tick(app)
    assert position.meta["trail_stop"] == pytest.approx(98) and bybit.stop == "97.5"


# --- Cliente REST ---


@pytest.fixture
def trader(monkeypatch):
    bybit = FakeBybit()
    monkeypatch.setattr("bot.rest.bybit_trader.HTTP", lambda **kwargs: bybit)
    return BybitTrader("dummy", "dummy", testnet=True, category="linear"), bybit


@SIDES
def test_native_stop_stays_before_the_liquidation(trader, side):
    client, bybit = trader
    bybit.net = 1 if side == "BUY" else -1
    bybit.liquidation = str(away(side, -3.4))
    placed = client.protect_position(SYMBOL, side, away(side, -3), 0.005)
    assert 3 < abs(placed - 100) < 3.4, "Más lejos que el stop del bot y antes de la liquidación"
    bybit.liquidation = ""
    assert client.protect_position(SYMBOL, side, away(side, -3), 0.005) == pytest.approx(
        96.5 if side == "BUY" else 103.6
    )


@SIDES
def test_tighter_stop_set_by_the_user_is_respected(trader, side):
    client, bybit = trader
    bybit.net = 1 if side == "BUY" else -1
    first = client.protect_position(SYMBOL, side, away(side, -3), 0.005)
    bybit.stop = str(away(side, -1))
    kept = client.protect_position(SYMBOL, side, away(side, -2), 0.005, first)
    assert kept == first and float(bybit.stop) == away(side, -1) and len(bybit.stops) == 1
    bybit.price = away(side, 9)
    assert client.protect_position(SYMBOL, side, away(side, 5), 0.005, kept) != kept
    assert len(bybit.stops) == 2


def test_native_stop_already_set_or_without_position(trader):
    client, bybit = trader
    assert client.protect_position(SYMBOL, "BUY", 97, 0.005) is None
    bybit.net = 1
    assert client.protect_position(SYMBOL, "BUY", 97, 0.005) == client.protect_position(SYMBOL, "BUY", 97, 0.005)
    assert client.protect_position(SYMBOL, "SELL", 97, 0.005) is None and len(bybit.stops) == 1
    for stop, margin in ((0, 0.005), (float("nan"), 0.005), (97, 0)):
        with pytest.raises(ValueError):
            client.protect_position(SYMBOL, "BUY", stop, margin)
    client.category = "spot"
    with pytest.raises(ValueError):
        client.protect_position(SYMBOL, "BUY", 97, 0.005)


def test_reductions_stop_at_the_entry_and_follow_pages(trader):
    client, bybit = trader
    rows = [{"orderId": name, "side": side} for name, side in zip("dcbEa", "SBSBS", strict=True)]
    rows = [row | {"side": {"S": "Sell", "B": "Buy"}[row["side"]]} for row in rows]
    pages = {None: rows[:2], "p2": rows[2:]}
    asked = []

    def read(**req):
        asked.append(req)
        cursor = req.get("cursor")
        return ok(list=pages[cursor], nextPageCursor="" if cursor else "p2")

    bybit.get_executions = read
    assert [row["orderId"] for row in client.get_reductions(SYMBOL, "BUY", "E")] == ["d", "b"]
    assert len(asked) == 2 and asked[0]["category"] == "linear"
    assert len(client.get_reductions(SYMBOL, "BUY")) == 3


@pytest.mark.parametrize(
    ("extra", "reason"),
    [
        ({}, "EXTERNAL_FILL"),
        ({"createType": "CreateByClosing"}, "EXTERNAL_FILL"),
        ({"stopOrderType": "StopLoss"}, "BYBIT_STOP"),
        ({"createType": "CreateByStopLoss", "stopOrderType": "UNKNOWN"}, "BYBIT_STOP"),
        ({"createType": "CreateByLiq"}, "BYBIT_LIQUIDATION"),
        ({"execType": "BustTrade"}, "BYBIT_LIQUIDATION"),
        ({"execType": "AdlTrade"}, "BYBIT_ADL"),
    ],
)
def test_cause_of_a_reduction_has_its_own_label(extra, reason):
    row = dict(symbol=SYMBOL, orderId="o", execId="e", execQty="2", execPrice="50", execFee="0.1", closedSize="1")
    fill = reduction(row | extra, "linear")
    assert fill["reason"] == reason and fill["qty"] == 1 and fill["fee"] == pytest.approx(0.05)
    assert close_reason(reason, {}) and reason != "LIQUIDATION", "Esa clave es de la simulación y exige una marca"


@pytest.mark.parametrize("reason", ["EXTERNAL_FILL", "BYBIT_STOP", "BYBIT_LIQUIDATION", "BYBIT_ADL"])
async def test_real_closes_are_readable_in_telegram(reason):
    notifier = TelegramNotifier("123456:TEST", admin_chat_id=1)
    meta = {"interval": TF, "live": True, "category": "linear", "entry": 100.0, "entry_at": 1000, "exit_at": 2000}
    event = {"type": "CLOSE", "symbol": SYMBOL, "side": "long", "entry": 100.0, "exit": 97.0, "pnl": -3.0}
    event |= {"pnl_net": -3.1, "qty": 1.0, "fees": 0.1, "outcome": "NEG", "reason": reason, "meta": meta}
    assert close_reason(reason, meta) in notifier.fmt_close(event)
    notifier.record_trade(1, event)
    text, _ = await notifier._render_history_page(1, 1)
    assert close_reason(reason, meta) in text
    partial = {"type": "TP_PARTIAL", "label": "EXTERNO", "price": 99.0, "qty": 0.4, "qty_remain": 0.6}
    text = notifier.fmt_tp_sl(event | partial)
    assert "Reducción fuera del bot" in text and "TP Parcial" not in text


def test_events_that_do_not_close_anything_are_ignored():
    row = dict(symbol=SYMBOL, orderId="o", execId="e", execQty="1", execPrice="50", execFee="0")
    assert reduction(row | {"execType": "Funding"}, "linear") is None
    assert reduction(row | {"execQty": "nan"}, "linear") is None
    assert reduction(row | {"closedSize": "0"}, "linear")["qty"] == 0
    assert reduction(row | {"closedSize": "0"}, "spot")["qty"] == 1


def test_momentum_exit_is_the_reference_in_these_tests():
    assert exits.resolve(settings().exit_mode, TF) == exits.LAZYBEAR
