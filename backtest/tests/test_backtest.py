"""Pruebas offline. Los valores extremos están elegidos para aislar cada regla."""

import numpy as np
import pytest

from backtest.execution import (
    DECISION,
    ENTER,
    EXIT,
    GAP,
    LAST,
    LIQUIDATION,
    OPEN,
    P1,
    P2,
    POSTTRAIL,
    PRETRAIL,
    T1,
    T2,
    TREND,
    WHY,
    WIDTH,
    Execution,
    barrier_path,
    replay,
    settings,
)
from backtest.portfolio import FUND, NET, SMALL_TP, STAKE, Market, account
from backtest.reference import reference
from backtest.series import History, aggregate, reconcile
from backtest.signals import SLOPE, Features, build, features
from backtest.spec import BE, CLAMP, DAY, EMA_PRE, FEES, INITIAL, Q1, Q2, RULES, START, TP1, TP2, TRAIL
from bot.positions.manager import PositionManager


def event(prices, *, sign=1, linear=False, ex=None, trend=None, mark=None):
    ex = ex or Execution(slip=0.0)
    raw = np.array(prices, dtype=float)
    signal = np.array([START, sign, 99 if sign > 0 else 101, -1, 30.0, 30.0, 30.0, 1, 200, 1])
    out = np.zeros(WIDTH)
    if mark is None:
        mark = raw[:, [2, 1]]
    opposite = np.array(trend or [], dtype=np.int64)
    barrier_path(
        out,
        signal,
        raw,
        START,
        START + len(raw),
        opposite,
        mark,
        0.005,
        linear,
        ex.leverage,
        ex.protect,
        ex.slip,
        ex.path,
        ex.delay,
    )
    return out


def market(closes, events=()):
    closes = np.atleast_2d(np.array(closes, dtype=float))
    funding = np.array(events, dtype=float).reshape(-1, 2)
    offsets = np.array([0, *([len(funding)] * len(closes))], dtype=np.int64)
    return Market(closes, funding, offsets, np.tile([5.0, 0.000001, 0.000001], (len(closes), 1)))


def trades(*rows):
    return np.column_stack((np.array(rows), np.arange(len(rows))))


@pytest.mark.parametrize("kind", ["base", "small", "flat", "trending"])
def test_matches_strategy_strict_and_confirmation(kind):
    n = 1750
    rng = np.random.default_rng(42)
    c = np.exp(rng.standard_normal(n).cumsum() * 0.005)
    if kind == "small":
        c *= 0.002
    elif kind == "flat":
        c = np.repeat([10.0, 11.0, 11.0, 12.0, 10.0], n // 5)
    elif kind == "trending":
        c = np.linspace(7.5, 8.5, n)
    hi = c * 1.005
    low = c * 0.996
    bars = np.column_stack([np.arange(n), c, hi, low, c])
    expected = reference(bars, "1m")
    f = features(bars, "1m")
    base = (f.bias * f.color > 0) & (f.slopes == np.where(abs(f.color) == 1, 1, -1)) & (f.adx > 23) & (f.adx <= 34)
    actual = np.column_stack(
        [f.bias * base * f.strict, f.bias * base, f.slow, f.adx, np.where(f.age >= 3, f.bias, 0), f.color, f.strict]
    )
    np.testing.assert_array_equal(actual, expected)


def test_incomplete_aggregate_never_invents_ohlc():
    times = np.delete(np.arange(47), 18)
    v = 100 + times
    raw = np.column_stack((times, v, v + 1, v - 1, v, np.ones(len(v))))
    grouped = aggregate(raw, 15)
    np.testing.assert_array_equal(grouped, [[0, 100, 115, 99, 114, 15], [30, 130, 145, 129, 144, 15]])
    combined, meta = reconcile(grouped[:1], raw, 15)
    np.testing.assert_array_equal(combined, grouped)
    assert meta["repaired"] == 1 and not meta["mismatch"]


def frame(ts, bias):
    vals = np.ones(len(ts), int)
    return Features(
        np.array(ts),
        vals * 60,
        np.array(bias),
        vals * 26,
        vals * 100,
        np.array(bias),
        vals,
        vals.astype(bool),
        vals,
        vals,
    )


def test_no_future_confirmation_or_stale_dependency():
    root = frame([45, 60, 75, 90, 105, 120, 135, 150, 165, 180], [1] * 10)
    dep = frame([0, 60, 180], [-1, 1, 1])
    book = {"15m": root, "1h": dep}
    active = build("Light-15m", book)
    assert list(active.rows[:, 0]) == [60, 75, 90, 105, 180]
    assert list(build("Light-15m", book, lag=True).rows[:, 0]) == [75, 90, 105, 120]
    dep.bias[-1] = -1
    assert list(build("Light-15m", book).rows[:, 0]) == [60, 75, 90, 105]
    dep.age[1] = 54
    assert not len(build("Light-15m", book).rows)


def test_strict_filter_not_applied_to_confirmation():
    root = frame([120], [1])
    dep = frame([120], [1])
    dep.strict[0] = False
    assert len(build("Light-15m", {"15m": root, "1h": dep}).rows) == 1
    root.strict[0] = False
    assert not len(build("Light-15m", {"15m": root, "1h": dep}).rows)


def test_does_not_use_entry_candle_extremes():
    bars = np.full((4, 4), 100.0)
    bars[0, 1] = 150.0
    r = event(bars, ex=Execution(slip=0.0, delay=1))
    assert r[ENTER] == START + 1 and r[T1] == -1


@pytest.mark.parametrize("sign", [1, -1])
def test_exit_consistent_with_position_manager_and_net(sign):
    # Dos objetivos seguidos de un retroceso a la barrera, sin saltos.
    p = 100.0
    high = p * (1 + sign * 0.007)
    trailing = high * (1 - sign * TRAIL)
    bars = [[p, max(p, high), min(p, high), high], [high, max(high, trailing), min(high, trailing), trailing]]
    r = event(bars, sign=sign, linear=True)
    assert r[WHY] == POSTTRAIL and r[LAST] == pytest.approx(trailing)
    assert r[P1] == pytest.approx(p * (1 + sign * TP1)) and r[P2] == pytest.approx(p * (1 + sign * TP2))
    pm = PositionManager()
    meta = dict(
        category="linear",
        interval="15m",
        entry=p,
        qty=0.1,
        qty_init=0.1,
        qty_remain=0.1,
        tp1_pct=TP1,
        tp2_pct=TP2,
        tp1_frac=Q1,
        tp2_frac=Q2,
        trail_pct=TRAIL,
        fee_rate=FEES["linear"],
        ema55_entry=p - sign,
        ema55_pre_tp1_pct=EMA_PRE,
        entry_clamp_pre_tp1_pct=CLAMP,
        be_offset_pct=BE,
    )
    pm.add("BTCUSDT", "long" if sign == 1 else "short", None, None, meta)
    fills = []
    # Un paso marginal sobre el objetivo evita empates puramente binarios.
    for level in (r[P1] + sign * 1e-10, r[P2] + sign * 1e-10, high, trailing):
        fills += [ev["type"] for ev in pm.on_price("BTCUSDT", level) if ev["type"] != "TRAIL_UPDATE"]
    assert fills == ["TP_PARTIAL", "TP_PARTIAL", "TRAIL_STOP"]
    result = pm.close("BTCUSDT", "15m", trailing)
    book = account(trades(r), market([trailing]), START, START + DAY, FEES["linear"], 0.0)
    assert book.curve[-1] - INITIAL == pytest.approx(result["pnl_net"], abs=6e-7)
    assert book.metrics[0, SMALL_TP]


def test_gap_and_current_spot_guard():
    red = [[100, 100, 95, 96], [95, 95, 90, 90]]
    assert event(red, trend=[START + 1])[WHY] == OPEN
    assert event(red, linear=True)[WHY] == PRETRAIL
    assert event(red, ex=Execution(slip=0.0, protect=True))[WHY] == PRETRAIL
    missing = [[100, 100, 100, 100], [np.nan] * 4, [91, 92, 89, 90]]
    r = event(missing)
    assert r[WHY] == GAP and r[LAST] == 91
    jump = event([[100, 100.1, 100, 100.1], [101, 101.2, 100.8, 101]])
    assert jump[P1] == jump[P2] == 101
    fallen = event([[100, 100, 100, 100], [90, 92, 85, 89]], linear=True)
    assert fallen[LAST] == 90


def test_adverse_path_and_favorable_path_differ():
    bars = [[100.0, 100.75, 97.0, 100.25]]
    a = event(bars, linear=True, ex=Execution(path=1, slip=0))
    b = event(bars, linear=True, ex=Execution(path=2, slip=0))
    assert a[WHY] == PRETRAIL and a[T1] == -1
    assert b[WHY] == POSTTRAIL and b[T2] == START


def test_trend_exits_on_following_open():
    r = event([[100, 100, 100, 100], [99, 101, 98, 100]], linear=True, trend=[START + 1])
    assert r[WHY] == TREND and r[LAST] == 99 and r[T1] < 0


def test_liquidation_uses_mark_price():
    bars = [[100.0, 100.0, 99.0, 100.0]]
    r = event(bars, linear=True, ex=Execution(leverage=10, slip=0.0), mark=np.array([[89.0, 101.0]]))
    assert r[WHY] == LIQUIDATION and r[LAST] == 90.0


def test_funding_direction_remaining_qty_and_boundaries():
    # Primer pago en la apertura excluido. En el siguiente minuto hay un parcial.
    for sign in [1, -1]:
        p = 100.0 + sign * 0.4
        bars = [[100, 100, 100, 100], [100, max(100, p), min(100, p), p], [p, p, p, p]]
        r = event(bars, linear=True, sign=sign)
        assert r[T1] == START + 1 and r[WHY] == OPEN
        ev = [(START, 2.0), (START + 1, 0.1), (START + 2, 0.2), (START + 3, 2.0)]
        val = market([p], ev)
        b = account(trades(r), val, START, START + DAY, 0.0006, 0.0)
        assert b.metrics[0, FUND] == pytest.approx(-sign * (0.1 + 0.2 * 0.4) / 100)
        assert b.curve[-1] == pytest.approx(1000.0 + b.metrics[0, NET] * 10)
        assert b.curve[-1] != b.balance[-1]


def test_portfolio_reserves_open_losses_and_uses_shared_balance():
    trade = event([[100, 100, 80, 80]])
    trade[EXIT] = START + 2 * DAY - 1
    second = event([[100, 100, 100, 100], [92, 92, 92, 92]], linear=True)
    second[[ENTER, EXIT]] += 1
    b = account(trades(trade, second), market([[85, 80], [92, 92]]), START, START + 2 * DAY, 0.0, 0.0)
    np.testing.assert_allclose(b.curve, [997.7, 997.2])
    np.testing.assert_allclose(b.balance, [999.2, 999.2])
    assert b.peak == 2 and b.invested > 0
    trade[ENTER] = START + 100
    b = account(trades(trade, second), market([[85, 80], [92, 92]]), START, START + 2 * DAY, 0.0, 0.0)
    assert b.metrics[0, STAKE] == pytest.approx(9.992)


def test_balance_stays_positive_after_compounding_large_losses():
    # Este estrés hace inestable reconstruir el capital como depósito + suma de pérdidas.
    r = event([[100, 100, 100, 100], [50, 50, 50, 50]], linear=True)
    assert r[LAST] == 50 and r[WHY] == PRETRAIL
    seq = np.tile(np.r_[r, 0.0], (600, 1))
    seq[:, [ENTER, EXIT]] += (np.arange(len(seq)) * 2 + DAY)[:, None]
    b = account(seq, market([100, 50, 50]), START, START + 3 * DAY, 0.0, 0.0, size=0.2)
    expected = INITIAL * 0.9**600
    np.testing.assert_allclose(b.balance, [INITIAL, expected, expected], rtol=1e-12, atol=0)
    assert np.all(b.curve > 0)


def test_empty_book():
    b = account(np.empty((0, WIDTH + 1)), market([100.0]), START, START + DAY, 0.001, 0.0002)
    assert b.curve[-1] == b.balance[-1] == INITIAL and not b.peak


def test_zero_volume_delays_fill_but_not_signal_or_position_lock():
    bars = np.array(
        [
            [START + i, v, v, v, v, vol]
            for i, (v, vol) in enumerate([(50, 1), (50, 0), (50, 0), (75, 2), (76, 1), (76, 0)])
        ],
        dtype=float,
    )
    quotes = bars[:, 1:5].copy()
    empty = np.empty((0, 2))
    hist = History("spot", "TEST", {"1m": bars}, quotes, START, empty, empty, 0, {})
    first = hist.first_active()
    np.testing.assert_array_equal(first - START, [0, 3, 3, 3, 4, 6])
    signals = np.array([[START + i, 1, 49.0, -1, 24.0, np.nan, np.nan, 1, 80, 1] for i in [1, 2]])
    cache = np.zeros((len(signals), WIDTH))

    def run(until):
        blank = np.empty(0, np.int64)
        return replay(
            signals,
            blank,
            blank,
            quotes,
            START,
            START,
            until,
            1,
            1,
            RULES["actual"],
            empty,
            0.0,
            False,
            settings(Execution()),
            cache,
            first,
        )

    ids, counts = run(START + 3)
    assert not len(ids) and counts[4] == 2
    ids, counts = run(START + 6)
    assert list(ids) == [0] and counts[2] == 1
    assert cache[0, DECISION] == START + 1 and cache[0, ENTER] == START + 3
    assert cache[0, T1] == START + 4


def test_reentry_requires_a_new_touch_and_keeps_threshold_boundaries():
    rows = np.array([[START + i, 1, 99.0, -1, 24.0, 34.0, np.nan, 1, 80, 1] for i in range(1, 8)])
    quotes = np.tile([100.0, 101.0, 99.0, 100.0], (10, 1))
    rows[0, 4] = 23
    rows[1, 4] = 34.0001
    rows[2, 5] = 12
    rows[3, SLOPE] = 0
    rows[-1, 3] = START + 7

    def select(rule):
        return replay(
            rows,
            np.array([], dtype=np.int64),
            np.array([], dtype=np.int64),
            quotes,
            START,
            START,
            START + 10,
            1,
            1,
            RULES[rule],
            np.empty((0, 2)),
            0.0,
            False,
            settings(Execution()),
            np.zeros((len(rows), WIDTH)),
        )

    ids, counts = select("actual")
    assert list(ids) == [4, 6] and counts[3] == 1
    assert select("solo_entrada")[1][0] == 4
    assert select("solo_confirmacion")[1][0] == 5
    assert select("sin_rango")[1][0] == 6
    assert select("sin_pendiente")[1][0] == 4
    assert select("sin_adx")[1][0] == 7


def test_independent_protections_do_not_leak_between_scenarios():
    bars = [[100.0, 100.0, 99.8, 99.9], [99.9, 100.0, 96.0, 97.0]]
    edge = [START + 1]
    result = [event(bars, trend=edge, ex=Execution(slip=0, protect=i))[WHY] for i in range(4)]
    assert result == [OPEN, TREND, PRETRAIL, TREND]


def test_spot_10_activates_trailing_without_inventing_a_partial():
    from backtest.portfolio import PART1, PART2

    r = event([[100, 100.8, 100, 100.4]])
    assert r[WHY] == POSTTRAIL and r[T1] == r[T2] == START
    prices = market([r[LAST]])
    prices.lots = ({"basePrecision": "0.000001", "minOrderAmt": "5"},)
    old = account(trades(r), prices, START, START + DAY, 0.001, 0.0, funding=False)
    new = account(trades(r), prices, START, START + DAY, 0.001, 0.0, funding=False, spot_min=True)
    assert old.metrics[0, PART1] == 0.6 and old.metrics[0, PART2] == 0.2
    assert old.metrics[0, SMALL_TP]
    assert new.metrics[0, PART1] == new.metrics[0, PART2] == new.metrics[0, SMALL_TP] == 0
    assert new.curve[-1] == pytest.approx(1000 + 0.1 * (r[LAST] - 100 - 0.001 * (100 + r[LAST])))


@pytest.mark.parametrize(
    ("size", "stake", "legs"), [(0.001, 10.0, [0, 0]), (0.015, 15.0, [0.6, 0]), (0.030, 30.0, [0.6, 0.2])]
)
def test_spot_accounting_actual_size_and_open_remainder(size, stake, legs):
    from backtest.portfolio import PART1, PART2

    r = event([[100, 100.8, 100.0, 100.7]])
    assert r[WHY] == OPEN
    prices = market([100.7])
    prices.lots = ({"basePrecision": "0.000001", "minOrderAmt": "5"},)
    b = account(trades(r), prices, START, START + DAY, 0.001, 0.0, funding=False, size=size, spot_min=True)
    assert b.metrics[0, STAKE] == pytest.approx(stake)
    np.testing.assert_allclose(b.metrics[0, [PART1, PART2]], legs)
    assert b.exposure[-1] == pytest.approx(stake * (1 - sum(legs)))
    assert b.curve[-1] - b.balance[-1] == pytest.approx(stake * (1 - sum(legs)) * (0.007 - 0.002007))


def test_floor_after_realized_loss_and_no_spot_floor_with_leverage():
    stop = event([[100.0, 100.0, 90.0, 90.0]], ex=Execution(slip=0, protect=1))
    first = event([[100.0, 100.0, 99.0, 100.0]])
    first[[ENTER, EXIT]] += 1
    prices = market([[90.0], [100.0]])
    prices.lots = ({"basePrecision": "0.000001", "minOrderAmt": "5"},) * 2
    b = account(trades(stop, first), prices, START, START + DAY, 0.001, 0.0, funding=False, spot_min=True)
    assert b.balance[-1] < 1000 and b.metrics[1, STAKE] == 10
    with pytest.raises(ValueError):
        account(trades(stop, first), prices, START, START + DAY, 0.001, 0.0, leverage=10, spot_min=True)
