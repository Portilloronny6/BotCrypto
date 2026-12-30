"""Perpetuos USDT. Ninguna prueba requiere acceso a Bybit ni una clave de cuenta."""

from dataclasses import replace
from unittest.mock import AsyncMock

import pytest

from bot.app import App
from bot.config import Config
from bot.paper.margin import Account, Contract, Margin, Tier, funding_amount
from bot.paper.market import HOUR, MINUTE, MissingData, PublicFutures, contract_from
from bot.ws.ticker_worker import TickerWorker

BTC = "BTCUSDT"
ETH = "ETHUSDT"
T = 500_000 * HOUR
INFO = {
    "symbol": BTC,
    "status": "Trading",
    "contractType": "LinearPerpetual",
    "settleCoin": "USDT",
    "priceFilter": {"tickSize": "0.10"},
    "leverageFilter": {"maxLeverage": "100"},
    "lotSizeFilter": {"qtyStep": "0.001", "maxMktOrderQty": "100", "minOrderQty": "0.001", "minNotionalValue": "5"},
}
LIMIT = {
    "symbol": BTC,
    "riskLimitValue": "100000",
    "maintenanceMargin": "0.005",
    "maxLeverage": "100",
    "mmDeduction": "",
    "isLowestRisk": 1,
}
NEXT = dict(LIMIT, isLowestRisk=0, riskLimitValue="300000", maintenanceMargin="0.01", maxLeverage="50")
CONTRACT = Contract(0.01, 0.001, 0.001, 150, 5, 100, (Tier(300000, 0.005, 0, 100),))


def simulated(cash=10000, cross=False):
    app = App(
        Config(
            paper_only=True,
            market="linear",
            execute_orders=True,
            bybit_api_key="not-used",
            bybit_api_secret="not-used",
            fake_capital_usdt=cash,
            futures_margin_mode="cross" if cross else "isolated",
        )
    )
    assert app.futures.active and app.trader is None and not app.cfg.execute_orders and not app.cfg.bybit_api_key
    app.notifier.send_text = AsyncMock()
    return app


def position(app, symbol=BTC, side="long", qty=10, entry=100, fee=0.0006, leverage=10, contract=CONTRACT):
    app.futures.book.contracts[symbol] = contract
    app.futures._refresh[symbol] = T + HOUR
    app.futures.through_ms = T - 100
    return app.pm.add(
        symbol,
        side,
        None,
        None,
        {
            "entry": entry,
            "interval": "1h",
            "entry_at_ms": T - 100,
            "entry_at": T // 1000 - 1,
            "qty": qty,
            "qty_init": qty,
            "qty_remain": qty,
            "fee_rate": fee,
            "category": "linear",
            "leverage": leverage,
            "margin": app.cfg.futures_margin_mode,
            "qty_step": contract.step,
            "funding_next_ms": T,
            "live": False,
        },
    )


def test_bybit_isolated_example_and_rollover_of_tiers():
    c = contract_from(BTC, INFO, [NEXT, LIMIT])
    assert c.tiers[1].deduction == 500
    r = Margin("long", 1, 40000, 40000, 50, 0.00055, 3000, c)
    assert r.initial(False) == pytest.approx(3821.56)
    assert r.maintenance == pytest.approx(221.56)
    assert r.isolated_price() == pytest.approx(36380.25, abs=0.01)
    assert replace(r, entry=60000, extra=0).bankruptcy() == 58800
    r = replace(r, qty=3, extra=0, leverage=2)
    assert r.tier == c.tiers[1]
    assert r.maintenance == pytest.approx(1200 - 500 + r.closing_fee)
    assert r.projected_price() == pytest.approx(20000 / 0.995)
    assert replace(r, mark=r.projected_price()).breached
    assert replace(r, mark=r.projected_price() + 0.01).breached is False


@pytest.mark.parametrize(("side", "price"), [("long", 90.1), ("short", 110.0)])
def test_bankruptcy_rounds_towards_entry(side, price):
    c = replace(CONTRACT, tick=0.1)
    risk = Margin(side, 1, 100.01, 100.01, 10, 0.0006, 0, c)
    assert risk.bankruptcy() == pytest.approx(price)
    adjusted = replace(risk, extra=-0.2)
    assert (adjusted.bankruptcy() - price) * risk.sign > 0
    assert (adjusted.isolated_price() - risk.isolated_price()) * risk.sign > 0
    assert replace(risk, entry=100, leverage=1, side="long").isolated_price() == 0


@pytest.mark.parametrize(("rate", "long"), [(0.01, -2.0), (-0.002, 0.4), (0, 0)])
def test_cash_flow_sign_in_both_directions(rate, long):
    assert funding_amount("long", 2, 100, rate) == long
    assert funding_amount("short", 2, 100, rate) == -long
    assert funding_amount("long", 0.205, 48599.5, 0.00004068) == -0.40529067


@pytest.mark.parametrize(
    "info,rows",
    [
        (INFO, []),
        (INFO, [NEXT]),
        (INFO, [LIMIT, LIMIT]),
        (INFO, [dict(LIMIT, maintenanceMargin="nan")]),
        (INFO, [dict(LIMIT, mmDeduction="-5")]),
        (INFO, [dict(LIMIT, symbol=ETH)]),
        (dict(INFO, settleCoin="USDC"), [LIMIT]),
        (dict(INFO, contractType="LinearFutures"), [LIMIT]),
        (dict(INFO, status="Closed"), [LIMIT]),
        (dict(INFO, lotSizeFilter={}), [LIMIT]),
    ],
)
def test_no_fabricated_risk_limits(info, rows):
    with pytest.raises(MissingData):
        contract_from(BTC, info, rows)


def test_lots_contract_limits_and_fee_reserve():
    c = contract_from(BTC, INFO, [LIMIT, NEXT])
    assert c.entry(0.051999, 100, 100, 10)[0] == 0.051
    assert not c.entry(0.049, 100, 100, 10)[0]
    assert not c.entry(101, 100, 100, 10)[0]
    assert not c.entry(2.5, 50000, 50000, 51)[0]
    assert not c.entry(7, 50000, 50000, 10)[0]
    assert c.entry(2.5, 50000, 50000, 50)[0] == 2.5
    app = simulated(100)
    app.futures.book.contracts[BTC] = c
    from bot.paper.futures import now_ms

    app.futures.update(BTC, 100, now_ms() + HOUR, now_ms())
    assert app.futures.entry_size(BTC, "long", {"entry": 100, "leverage": 10, "fee_rate": 0.0006}, 10) == 0


async def test_public_rates_are_settled_only_paged_and_sorted(monkeypatch):
    queries = []

    async def data(endpoint, params, testnet, session):
        assert testnet is True and session is None
        assert endpoint == "funding/history" and params["category"] == "linear"
        start, end = int(params["startTime"]), int(params["endTime"])
        assert end - start < 7 * 24 * HOUR
        queries.append((start, end))
        return [
            {"symbol": BTC, "fundingRateTimestamp": str(t), "fundingRate": "-0.0001"}
            for t in range(T + 8 * 24 * HOUR, T - 1, -HOUR)
            if start <= t <= end
        ], T + 9 * 24 * HOUR

    monkeypatch.setattr("bot.paper.market._market_data", data)
    rates = await PublicFutures(True, None).rates(BTC, T + 1, T + 8 * 24 * HOUR)
    assert set(rates.values()) == {-0.0001}
    assert list(rates) == list(range(T + HOUR, T + 8 * 24 * HOUR + 1, HOUR))
    assert len(queries) == 2


async def test_no_projected_funding_or_last_price_substitution(monkeypatch):
    api = PublicFutures(False, None)
    projected = [{"symbol": BTC, "lastPrice": "500", "fundingRate": "0.4", "nextFundingTime": str(T + HOUR)}]
    mock = AsyncMock(return_value=(projected, T))
    monkeypatch.setattr("bot.paper.market._market_data", mock)
    with pytest.raises(MissingData):
        await api.ticker(BTC)
    projected[0]["markPrice"] = "101.2"
    quote = await api.ticker(BTC)
    assert quote.mark == 101.2 and quote.next_ms == T + HOUR and not hasattr(quote, "fundingRate")
    mock.return_value = ([], 0)
    with pytest.raises(MissingData):
        await api.rates(BTC, T - 1, T)
    mock.return_value = ([], T)
    assert await api.rates(BTC, T - 1, T) == {}
    mock.return_value = ([{"symbol": BTC, "fundingRateTimestamp": T, "fundingRate": "nan"}], T)
    with pytest.raises(MissingData):
        await api.rates(BTC, T - 1, T)
    mock.return_value = ([[str(T), "100", "105", "93", "103"]], T)
    assert (await api.bars(BTC, T, T))[T].opening == 100
    with pytest.raises(MissingData):
        await api.bars(BTC, T - MINUTE, T)
    assert mock.call_args.args[0] == "mark-price-kline"
    mock.return_value = ([[str(T), "100", "1", "99", "100"]], T)
    with pytest.raises(MissingData):
        await api.bars(BTC, T, T)


async def test_ticker_passes_mark_without_last_trade_and_before_strategy():
    actions = []

    async def mark(*args):
        actions.append(("mark", *args))

    async def last(*args):
        actions.append(("last", *args))

    worker = TickerWorker("linear", BTC, last, 20, 20, mark_callback=mark)
    await worker._on_msg(
        {"topic": worker.topic, "ts": T, "data": {"markPrice": "90.2", "nextFundingTime": str(T + HOUR)}}
    )
    assert actions == [("mark", BTC, 90.2, T + HOUR, T)]
    await worker._on_msg({"topic": worker.topic, "ts": T + 1, "data": {"markPrice": "90.1", "lastPrice": "102"}})
    assert actions[1:] == [("mark", BTC, 90.1, 0, T + 1), ("last", BTC, 102, None, None)]
    await worker._on_msg({"topic": worker.topic, "data": {"markPrice": "nan"}})
    assert len(actions) == 3


def test_cross_account_uses_unrealized_pnl_and_shared_maintenance():
    a = Margin("long", 10, 100, 85, 10, 0.0006, 0, CONTRACT)
    b = replace(a, side="short", mark=90)
    account = Account.evaluate(250, [a, b], True)
    assert account.equity == pytest.approx(250 - 150 + 100 - 1.2)
    assert account.maintenance == pytest.approx((850 + 900) * 0.005 + 1.2)
    assert account.available == pytest.approx(account.equity - 175 - 1.2)
    assert a.breached and not account.breached
    app = simulated(250, True)
    position(app)
    position(app, ETH, "short")
    book = app.futures.book
    assert not book.liquidate({BTC: 85, ETH: 90}, T)
    # El margen compartido se agota cuando ETH deja de compensar la caída.
    closed = book.liquidate({BTC: 75, ETH: 101}, T + 1)
    assert len(closed) == 2 and all(e["reason"] == "LIQUIDATION" for e in closed)
    assert not app.pm.list_open()
    assert 0 <= app._paper_get_balance() < 0.21
    assert app._paper_get_balance() == pytest.approx(250 + sum(ev["meta"]["paper_delta"] for ev in closed))


def test_cross_releases_only_necessary_risk_and_stops():
    app = simulated(250, True)
    position(app, fee=0)
    position(app, ETH, "short", fee=0)
    events = app.futures.book.liquidate({BTC: 76, ETH: 100.2}, T)
    assert len(events) == 1 and events[0]["symbol"] == BTC
    assert app.pm.list_open()[0].symbol == ETH
    assert not app.futures.book.account({ETH: 100.2}).breached


def test_tier_reduction_precedes_full_isolated_liquidation():
    c = replace(CONTRACT, tiers=(Tier(1000, 0.005, 0, 100), Tier(10000, 0.02, 15, 20)))
    app = simulated()
    p = position(app, qty=20, contract=c)
    events = app.futures.book.liquidate({BTC: 90.8}, T)
    assert len(events) == 1 and events[0]["type"] == "LIQ_PARTIAL"
    assert p.open and p.meta["qty_remain"] == 11.013
    assert not app.futures.book.margin(p, 90.8).breached
    assert p.meta.get("tp1_done") is None
    final = app.futures.book.liquidate({BTC: 89}, T + 1000)
    assert final[0]["exit"] == 90 and final[0]["reason"] == "LIQUIDATION"
    assert app._paper_get_balance() == pytest.approx(10000 + final[0]["pnl_net"])
    assert not app.pm.list_open()


def test_funding_moves_isolated_threshold_only_after_using_free_cash():
    app = simulated(102)
    p = position(app)
    book = app.futures.book
    before = book.margin(p, 100)
    (first,) = book.settle({BTC: 0.0005}, {BTC: 100}, T)
    assert first["funding"] == -0.5 and p.meta.get("extra_margin", 0) == 0
    assert book.margin(p, 100).isolated_price() == before.isolated_price()
    (second,) = book.settle({BTC: 0.001}, {BTC: 100}, T + HOUR)
    assert second["funding"] == -1 and p.meta["extra_margin"] == pytest.approx(-0.64)
    assert book.margin(p, 100).isolated_price() > before.isolated_price()
    assert not book.settle({BTC: 0.001}, {BTC: 100}, T + HOUR)
    p.meta["tp1_frac"] = 0.6
    app.pm.on_price(BTC, 103)
    assert p.meta["extra_margin"] == pytest.approx(-0.64 * 0.4)


def test_timestamp_at_entry_is_excluded_and_closed_positions_do_not_pay():
    app = simulated()
    p = position(app)
    p.meta["entry_at_ms"] = T
    assert app.futures.book.settle({BTC: 0.0001}, {BTC: 100}, T) == []
    app.pm.close(BTC, "1h", 101, T + 1000)
    assert app.futures.book.settle({BTC: 0.0001}, {BTC: 100}, T + HOUR) == []
    assert app._paper_get_balance() == 10000


def test_low_price_does_not_move_bankruptcy_one_extra_tick():
    risk = Margin("long", 50, 0.1, 0.1, 10, 0.0006, 0, CONTRACT)
    assert risk.bankruptcy() == 0.09
    assert replace(risk, side="short").bankruptcy() == 0.11
    q, reason = replace(CONTRACT, maximum=50000).entry(54899.8, 0.182, 0.182, 10)
    assert q == 0 and "50000" in reason


def test_long_reports_keep_position_html_together():
    from bot.notify.telegram import _paper_pages

    text = "\n\n".join(f"<pre>Posición {i}\n" + "x" * 260 + "</pre>" for i in range(17))
    pages = _paper_pages(text)
    assert len(pages) > 1 and all(len(p) < 4096 for p in pages)
    assert all(p.count("<pre>") == p.count("</pre>") for p in pages)
    assert sum(p.count("</pre>") for p in pages) == 17


def test_full_year_eight_hour_funding_exactly_once():
    app = simulated()
    p = position(app, qty=20, leverage=2)
    seen = set()
    for i in range(365 * 3):
        at = T + i * 8 * HOUR
        rate = -0.00005 if i % 3 == 2 else 0.0001
        (event,) = app.futures.book.settle({BTC: rate}, {BTC: 100}, at)
        seen.add((event["reference"], event["effective_ms"]))
        assert not app.futures.book.settle({BTC: rate}, {BTC: 100}, at)
    assert p.meta["funding_count"] == len(seen) == 1095
    assert p.meta["funding_usdt"] == -109.5
    close = app.pm.close(BTC, "1h", 100, T + 365 * 24 * HOUR)
    app._paper_apply_for_event(close)
    assert close["pnl_net"] == -111.9 and app._paper_get_balance() == 9888.1


@pytest.mark.parametrize("cross", [False, True])
def test_open_message_displays_margin_and_next_settlement(monkeypatch, cross):
    from bot.notify.telegram import TelegramNotifier

    monkeypatch.setattr("bot.paper.futures.now_ms", lambda: T - 500)
    app = simulated(cross=cross)
    app.futures.book.contracts[BTC] = CONTRACT
    app.futures.update(BTC, 100, T, T - 500)
    meta = app._entry_metadata(BTC, "1h", {"price": 100, "type": "BUY"}, {}, {}, T // 1000 - 1)
    message = TelegramNotifier.fmt_open_setup({"symbol": BTC, "side": "long", "price": 100, "meta": meta})
    assert "financiación" in message and "UTC" in message
    assert ("Margen cruzado" if cross else "Margen aislado") in message
    assert ("/estado" if cross else "Liquidación estimada por marca") in message
