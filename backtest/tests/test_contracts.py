import numpy as np
import pytest

from backtest import contracts as ct
from backtest import execution as e
from backtest import portfolio as p
from backtest.spec import BASE_SLIP, DAY, INITIAL, START


def market(events=()):
    return p.Market(
        np.array([[10.0]]),
        np.array(events, dtype=float).reshape(-1, 2),
        np.array([0, len(events)], dtype=np.int64),
        np.array([[5.0, 0.1, 0.1]]),
        ({"maxMktOrderQty": "10000"},),
    )


def trade(i, px, sign=1):
    a = np.zeros(ct.WIDTH)
    a[e.RAW] = a[ct.REFERENCE] = px
    a[e.PRICE] = px * (1 + sign * BASE_SLIP)
    a[e.LAST] = px
    a[e.T1] = a[e.T2] = a[ct.TOUCH] = -1
    a[e.DIR] = sign
    a[e.DECISION] = a[e.ENTER] = START + i
    a[e.WHY], a[e.EXIT] = e.PRETRAIL, START + i + 2
    a[e.A0] = 24
    a[e.A1] = a[e.A2] = np.nan
    return a


def evaluate(rows, policy="tres_tramos", **kw):
    rows = np.stack(rows)
    seq = ct.candidates(rows, "BOTH", "completo", "actual")
    return ct.run_book(rows, seq, market(**kw), START, START + DAY, 1, policy)


def test_contract_qty_minimum_step_and_reductions():
    # Lotes de 0,001 BTC. El valor nocional mínimo se exige al abrir.
    lot = np.array([5.0, 0.001, 0.001, 100.0])
    assert ct.split_lots(10.0, 60000.0, 60000.0, lot) == (0, 0, 0)
    assert ct.split_lots(100.0, 60000.0, 60000.0, lot) == (1, 0, 0)
    assert ct.split_lots(300.0, 60000.0, 60000.0, lot) == (5, 3, 1)
    assert ct.split_lots(299.99, 60000.0, 60000.0, lot) == (4, 2, 0)
    assert ct.split_lots(5.0, 1000.0, 999.0, lot) == (0, 0, 0)
    assert ct.split_lots(1000.0, 1.0, 1.0, lot) == (0, 0, 0)


def test_contract_rejection_does_not_block_a_later_signal():
    a = trade(1, 200)
    b = trade(2, 50)
    c = trade(3, 10)
    d = trade(4, 10)
    f = trade(8, 10)
    book, stats = evaluate([a, b, c, d, f])
    assert stats["rechazo_entrada"] == stats["rechazo_tramos"] == 1
    assert stats["ocupada"] == stats["reentrada"] == 1
    assert stats["entradas"] == 1 and book.trades[0, e.ENTER] == c[e.ENTER]
    book, stats = evaluate([a, b, c, d, f], "retener")
    assert stats["entradas"] == 1 and book.trades[0, e.ENTER] == b[e.ENTER]
    assert stats["ocupada"] == 2 and stats["reentrada"] == 1


@pytest.mark.parametrize("side", [1, -1])
def test_contract_funding_is_charged_on_actual_remaining_lots(side):
    a = trade(2, 13, side)
    a[e.T1], a[e.P1] = START + 3, 13.0 + side * 0.04
    a[e.T2], a[e.P2] = START + 4, 13.0 + side * 0.08
    a[e.WHY] = e.POSTTRAIL
    book, stat = evaluate([a], events=[(START + 2, 1.0), (START + 3, 0.01), (START + 4, 0.02)])
    assert book.metrics[0, p.PART1] == pytest.approx(4 / 7)
    assert book.metrics[0, p.PART2] == pytest.approx(1 / 7)
    assert stat["financiacion"] == pytest.approx(-side * (0.7 * 0.01 + 0.3 * 0.02))
    assert stat["neto"] == pytest.approx(book.balance[-1] - INITIAL)


def test_retained_partial_is_not_debited_and_remains_exposed():
    a = trade(1, 50)
    a[e.T1], a[e.P1] = START + 1, 50.2
    a[e.T2], a[e.P2] = START + 2, 50.4
    a[e.WHY] = e.POSTTRAIL
    _, stats = evaluate([a], "retener", events=[(START + 3, 0.1)])
    assert stats["ventas_tp1"] == 1 and stats["ventas_tp2"] == 0
    assert stats["financiacion"] == pytest.approx(-0.1 * 0.1)
    assert stats["retenidas_tp2"] == 1
    # Rechazar por tamaño debe depender únicamente de la apertura, incluso sin TP.
    assert evaluate([a])[1]["entradas"] == 0
    assert evaluate([trade(1, 50)])[1]["entradas"] == 0


def test_contract_sizing_includes_closed_cash_but_excludes_future_pnl():
    a, b = trade(1, 10), trade(9, 10)
    b[ct.TOUCH] = START + 7
    book, _ = evaluate([a, b])
    assert book.metrics[:, p.STAKE] == pytest.approx(np.array([10.0, 9.0]) * (1 + BASE_SLIP))
    b[e.LAST] = 30
    changed, _ = evaluate([a, b])
    np.testing.assert_array_equal(changed.metrics[:, p.STAKE], book.metrics[:, p.STAKE])


def test_contract_filter_uses_all_confirmations_and_rejects_bad_allocations():
    a, b = trade(1, 10), trade(5, 10, -1)
    a[e.A2] = 23
    b[e.A0] = 34.0
    rows = np.array([a, b])
    assert ct.candidates(rows, "BOTH", "completo", "actual").tolist() == [1]
    assert ct.candidates(rows, "BUY", "completo", "sin_rango").tolist() == [0]
    assert ct.candidates(rows, "BOTH", "prueba", "actual").size == 0
    with pytest.raises(ValueError):
        p.account(rows, market(), START, START + DAY, 0, 0, allocation=np.array([[1.0, 0.0, 1.0]] * 2))
