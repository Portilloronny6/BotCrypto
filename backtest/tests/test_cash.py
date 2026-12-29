import numpy as np
import pytest

from backtest import execution as e
from backtest import portfolio as p
from backtest.cash import CashReplay, available_signals
from backtest.evaluate import filter_counts
from backtest.spec import DAY, FEES, START


def signal(t):
    return [START + t, 1, 99.0, -1.0, 24.0, 34.0, np.nan, 1, 100, 1]


def test_closed_confirmation_and_minimum_age_before_allocation():
    rows = np.array([signal(i) for i in range(6)])
    rows[1, 4], rows[2, 5], rows[3, 7], rows[4, 8] = 23.0, 34.5, 0, 54
    settings = e.Execution()
    assert available_signals(rows, "actual", START, START + 6, settings).tolist() == [5]
    assert available_signals(rows, "sin_rango", START, START + 6, settings).tolist() == [1, 2, 5]
    assert available_signals(rows, "sin_adx", START, START + 6, settings).tolist() == [1, 2, 3, 5]


@pytest.mark.parametrize("release", [True, False])
def test_spot_capital_cannot_be_spent_twice_and_can_be_reused_after_exit(release):
    n = 101
    market = p.Market(
        np.full((n, 1), 100.0),
        np.empty((0, 2)),
        np.zeros(n + 1, dtype=np.int64),
        np.tile([5.0, 0.00001, 0.0], (n, 1)),
        tuple({"minOrderAmt": "5"} for _ in range(n)),
    )
    replay = CashReplay("Pruebas-1m", list(range(n)), market)
    quotes = np.tile([100.0, 101.0 if release else 100.0, 99.8, 100.0], (DAY, 1))
    data = [(np.array([signal(1)]), np.empty(0, dtype=np.int64), quotes, START) for _ in range(n)]
    data[-1] = (np.array([signal(1), signal(2)]), np.empty(0, dtype=np.int64), quotes, START)
    replay.cache[False] = data
    counts = np.tile([1, 1, 0, 0, 0, 1], (n, 1))
    counts[-1] = [2, 1, 0, 1, 0, 1]
    b, result = replay.run(counts, "actual", e.Execution(), FEES["spot"], START, START + DAY)
    assert b.peak == 100
    stats = filter_counts(result.sum(axis=0))
    assert stats["entradas"] == 100 + release and stats["sin_capital"] == 2 - release
    assert stats["senales"] == 102 and stats["reentrada"] == 0
    if release:
        assert b.trades[-1, e.ENTER] == START + 2 and b.trades[-1, p.SYMBOL] == 100
        assert b.balance[-1] > 1000
    else:
        assert b.balance[-1] == 1000 and b.curve[-1] < 1000
    forced = np.repeat(b.trades[:1], 101, axis=0)
    forced[:, p.SYMBOL] = np.arange(n)
    with pytest.raises(p.InsufficientSpotCash):
        p.account(forced, market, START, START + DAY, 0.001, 0.0002, funding=False, spot_min=True)
