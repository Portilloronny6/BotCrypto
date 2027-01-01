"""Pruebas offline del estudio BTC sin cambiar el catálogo del servicio."""

import json
from datetime import UTC, date, datetime, timedelta

import numpy as np
import pytest

from backtest import btc_data as data
from backtest import btc_ticks, signals
from backtest import execution as ex
from backtest import portfolio as pf
from backtest.btc_intraday import candidates, compare_rows, early_fills, ledger, market_for, simulate
from backtest.reference import predictions
from backtest.spec import DAY, FEES, INITIAL, INTERVAL_MINUTES, PLANS, START, TF, minute, stamp
from bot.utils.helpers import PROFILE_INTRADAY

LOT = {"minOrderAmt": "5", "basePrecision": "0.000001", "quotePrecision": "0.0000001", "minOrderQty": "0.000001"}
EMPTY = np.empty(0, np.int64)


def bars(start, days=1):
    raw = np.full((DAY * days, 6), 100.0)
    raw[:, 0] = start + np.arange(len(raw))
    raw[:, 5] = 1
    return raw


def opportunity(t, touch=-1):
    return [t, 1, 98, touch, 27, 24, 34, 1, 200, 1]


def frame(clock, bias):
    a = np.ones(len(clock), int)
    return signals.Features(
        np.array(clock), a * 200, np.array(bias), a * 30, a * 97, np.array(bias), a, a.astype(bool), a, a
    )


def test_study_scope_cutoff_and_existing_catalog():
    assert data.PLANS == {
        "1h": ("1h", "4h", "12h"),
        "4h": ("4h", "12h", "1d"),
        "6h": ("6h", "12h", "1d"),
    }
    assert tuple(PROFILE_INTRADAY) == ("15m", "1h")
    assert PLANS["Swing-4h"] == ("4h", "12h")
    assert "6h" not in TF and INTERVAL_MINUTES["6h"] == 360
    assert data.window(date(2024, 2, 29)) == (minute("2019-02-28"), minute("2024-02-29"))
    first, end = data.window(date(2025, 12, 30))
    assert end - first == 1826 * DAY
    with pytest.raises(ValueError):
        data.window(datetime.now(UTC).date() + timedelta(days=1))


async def test_history_supplements_only_absent_btc_minutes_and_reuses_cache(monkeypatch, tmp_path):
    a = bars(START)
    monkeypatch.setattr(data, "CACHE", tmp_path)
    monkeypatch.setattr(data.dl, "load", lambda *args: np.delete(a, [0, 3, len(a) - 1], axis=0))
    requested = []

    async def fetch(client, market, symbol, tf, lo, hi):
        assert (market, symbol, tf) == ("spot", "BTCUSDT", "1m")
        requested.append((lo - START, hi - START))
        return a[lo - START : hi - START]

    monkeypatch.setattr(data.dl, "fetch_klines", fetch)
    for _ in range(2):
        np.testing.assert_array_equal(await data.candles(None, "1m", START, START + DAY), a)
    assert requested == [(0, 1), (3, 4), (DAY - 1, DAY)]
    # Si falta otro minuto y no hay una cotización pública, no se inventa una fila.
    monkeypatch.setattr(data.dl, "load", lambda *args: np.delete(a, [7], axis=0))

    async def empty(*args):
        return np.empty((0, 6))

    monkeypatch.setattr(data.dl, "fetch_klines", empty)
    with pytest.raises(ValueError, match="incompleta"):
        await data.candles(None, "1m", START, START + DAY)


def test_two_confirmations_are_simultaneous_and_never_see_the_next_close():
    frames = {
        "6h": frame([0, 360, 720, 1080, 1440, 1800, 2160], [1] * 7),
        "12h": frame([-720, 0, 720, 1440, 2160], [1, -1, 1, 1, -1]),
        "1d": frame([-1440, 0, 1440], [-1, -1, 1]),
    }
    for f in frames.values():
        f.adx[:] = 55
    flags = {tf: predictions(f) for tf, f in frames.items()}
    _, rows, funnel = candidates("6h", frames, flags, 0, 2160)
    assert rows[:, 0].tolist() == [1440, 1800]
    assert (funnel["compras_raiz"], funnel["con_primera"], funnel["con_segunda"], funnel["con_ambas"]) == (5, 4, 2, 2)
    _, previous, _ = candidates("6h", frames, flags, 0, 2160, lag=True)
    assert previous[:, 0].tolist() == [1800]
    with pytest.raises(ValueError, match="dos confirmaciones"):
        signals.build(("1h", "4h", "6h", "12h"), frames)


def test_minute_control_distinguishes_overnight_and_forced_sale_before_original_epoch():
    start = START - 2 * DAY
    raw = bars(start, 2)
    raw[DAY - 1, 1:5] = [100, 100, 98, 98]
    raw[DAY, 1:5] = [101, 101, 100, 100]
    sig = signals.Signals(np.array([opportunity(start + 23 * 60)], float), EMPTY, EMPTY, np.empty((0, 8)))
    market = market_for(raw, LOT)
    carry, _ = simulate(raw, market, "1h", sig)
    flat, _ = simulate(raw, market, "1h", sig, close_daily=True)
    assert carry.trades[0, ex.WHY] == ex.POSTTRAIL and carry.trades[0, ex.EXIT] == start + DAY
    assert flat.trades[0, ex.WHY] == ex.DAY_END and flat.trades[0, ex.EXIT] == start + DAY - 1
    assert flat.trades[0, ex.LAST] == 98
    assert flat.curve[0] == pytest.approx(carry.curve[0]) and flat.curve[-1] < INITIAL < carry.curve[-1]
    with pytest.raises(ValueError, match="calendario"):
        pf.account(np.empty((0, ex.WIDTH + 1)), market, start - DAY, start, 0, 0)


async def test_archive_preserves_order_and_samples_last_price_in_nonempty_blocks(monkeypatch, tmp_path):
    day = stamp(START)[:10]
    ticks = btc_ticks.ticks
    monkeypatch.setattr(ticks, "DIR", tmp_path)
    path = tmp_path / data.MARKET / data.SYMBOL / f"{day}.npz"
    prices = np.array([[0.001, 99], [0.049, 100], [0.049, 102], [0.050, 101], [0.202, 103]])
    data.dl.write(path, prices)
    info = {"url": ticks.url(data.MARKET, data.SYMBOL, day), "n": len(prices), "invalid": 0}
    path.with_suffix(".json").write_text(json.dumps(info))
    full = btc_ticks.Archive(None)
    ms, series = await full.day(START)
    assert (ms - START * 60_000).tolist() == [1, 49, 49, 50, 202]
    np.testing.assert_array_equal(series, prices[:, 1])
    sampled = btc_ticks.Archive(None, sample_ms=50)
    ms, series = await sampled.day(START)
    assert (ms - START * 60_000).tolist() == [49, 50, 202]
    assert series.tolist() == [102, 101, 103]
    assert full.sources == sampled.sources == {day: info}
    data.dl.write(path, prices[::-1])
    with pytest.raises(ValueError, match="Transacciones inválidas"):
        await full.day(START)


class Archive:
    def __init__(self, daily):
        self.daily = daily

    async def day(self, start):
        points = self.daily[(start - START) // DAY]
        return start * 60_000 + np.array([t for t, _ in points]), np.array([v for _, v in points], float)


async def test_ticks_apply_the_two_fees_and_ignore_prices_before_signal():
    archive = Archive([[(59_999, 900), (60_120, 100), (60_150, 101), (60_150, 100.60), (60_180, 110)]])
    market = market_for(bars(START), LOT)
    ops = np.array([opportunity(START + 1), opportunity(START + 2)])
    setting = ex.Execution(slip=0.0002)
    b, d, meta, dd = await btc_ticks.replay(archive, market, "1h", ops, EMPTY, setting)
    assert [r["resultado"] for r in d] == ["entrada", "reentrada"]
    assert meta[0]["transacciones"] == 3 and meta[0]["segundos"] == pytest.approx(0.03)
    assert b.trades[0, ex.WHY] == ex.POSTTRAIL
    assert b.trades[0, ex.T1] == b.trades[0, ex.T2] == START + 1
    assert b.metrics[0, pf.PART1] == b.metrics[0, pf.PART2] == 0
    ratio = (100.60 * (1 - setting.slip)) / (100 * (1 + setting.slip))
    expected = 10 * (ratio - 1 - FEES["spot"] * (1 + ratio))
    assert b.curve[-1] == pytest.approx(INITIAL + expected, abs=1e-10)
    assert dd > 0


async def test_ticks_wait_for_tp1_allow_an_adverse_night_and_check_reentry():
    archive = Archive(
        [
            [(60_000, 100), (130_000, 89), (86_399_000, 95)],
            [(0, 100.9), (1_000, 100.2), (65_000, 100), (65_100, 100.6), (65_200, 100.1)],
        ]
    )
    raw = bars(START, 2)
    raw[DAY - 1, 4] = 95
    market = market_for(raw, LOT)
    ops = np.array([opportunity(START + 1), opportunity(START + 2), opportunity(START + DAY + 1, START + DAY + 1)])
    args = (archive, market, "1h", ops, np.array([START + 2]), ex.Execution(slip=0))
    b, d, _, dd = await btc_ticks.replay(*args)
    assert [r["resultado"] for r in d] == ["entrada", "ocupada", "entrada"]
    assert b.trades[0, ex.EXIT] == START + DAY and b.trades[0, ex.WHY] == ex.POSTTRAIL
    assert dd > 0.001 and b.exposure[0] == 10
    flat, _, _, _ = await btc_ticks.replay(*args, close_daily=True)
    assert flat.trades[0, ex.WHY] == ex.DAY_END and flat.trades[0, ex.LAST] == 95
    assert flat.exposure[0] == 0 and flat.curve[0] == pytest.approx(b.curve[0])


async def test_ticks_honor_an_opposite_close_after_tp1_and_mark_an_open_trade():
    market = market_for(bars(START), LOT)
    ops = np.array([opportunity(START + 1)])
    setting = ex.Execution(slip=0.0)
    archive = Archive([[(60_000, 100), (70_000, 100.4), (120_000, 100.3)]])
    b, *_ = await btc_ticks.replay(archive, market, "1h", ops, np.array([START + 2]), setting)
    assert b.trades[0, ex.WHY] == ex.TREND and b.trades[0, ex.LAST] == 100.3
    archive = Archive([[(60_000, 100), (70_000, 97), (120_000, 99)]])
    opened, *_ = await btc_ticks.replay(archive, market, "1h", ops, np.array([START + 2]), setting)
    assert opened.trades[0, ex.WHY] == ex.OPEN
    # La última transacción puede diferir del cierre oficial. No debe cambiar otras corridas.
    assert market.closes[0, -1] == 100
    assert opened.balance[-1] == INITIAL and opened.curve[-1] == pytest.approx(INITIAL - 0.1199, abs=1e-10)


def test_single_confirmation_has_one_threshold_and_no_hidden_third_filter():
    assert data.SINGLE_PLANS == {
        "1h": ("1h", "4h"),
        "4h": ("4h", "1d"),
        "6h": ("6h", "1d"),
        "1d": ("1d", "1w"),
    }
    frames = {
        "1h": frame([60, 120, 180, 240, 300, 360, 420, 480, 540, 600], [1] * 10),
        "4h": frame([-240, 0, 240, 480], [1] * 4),
    }
    frames["4h"].adx[:] = [27, 23, 34, 35]
    flags = {tf: predictions(f) for tf, f in frames.items()}
    _, selected, funnel = candidates("1h", frames, flags, 0, 600, plans=data.SINGLE_PLANS)
    assert selected[:, 0].tolist() == [240, 300, 360, 420, 480, 540]
    assert np.isnan(selected[:, signals.ADX2]).all()
    assert funnel["confirmadas"] == 6 and funnel["compras_raiz"] == 9
    assert funnel["con_medias"] == funnel["con_medias_color_pendiente"] == 9
    assert funnel["adx_bajo"] == 3 and funnel["adx_alto"] == 0 and funnel["dias_confirmados"] == 1
    _, previous, _ = candidates("1h", frames, flags, 0, 600, plans=data.SINGLE_PLANS, lag=True)
    assert previous[:, 0].tolist() == [300, 360, 420, 480, 540]


def test_comparison_matches_actual_trades_and_leaves_new_daily_plan_without_benchmark():
    current = dict(
        entrada="1h",
        salida="diaria",
        confirmaciones="4h",
        senales=4,
        entradas=2,
        cerradas=2,
        abiertas=0,
        neto=0.1,
        dd=0.002,
    )
    old = current | {"confirmaciones": "4h + 12h", "senales": 2, "neto": 0.6}

    def trade(t, net, tf="1h"):
        return dict(entrada=tf, senal_utc=stamp(t), neto_usdt=net)

    orders = [trade(60, 0.2), trade(120, -0.1), trade(240, 1, "4h")]
    row = compare_rows(current, old, orders, [trade(60, 0.2), trade(180, 0.4)])
    assert row["entradas_comunes"] == row["solo_una"] == row["solo_dos"] == 1
    assert row["neto_solo_una"] == -0.1 and row["neto_solo_dos"] == 0.4
    assert row["neto_diferencia"] == pytest.approx(-0.5)
    new = compare_rows(current | {"entrada": "1d", "confirmaciones": "1w"}, None, [], [])
    assert new["dos"] is None and new["neto_diferencia"] is None and new["solo_una"] is None


def test_daily_only_sees_mature_completed_weeks():
    weekly = frame([0, 7 * DAY, 14 * DAY], [1, 1, -1])
    weekly.age[:] = [54, 55, 56]
    daily = frame(np.arange(1, 17) * DAY, [1] * 16)
    frames = {"1d": daily, "1w": weekly}
    flags = {tf: predictions(f) for tf, f in frames.items()}
    _, selected, funnel = candidates("1d", frames, flags, 0, 17 * DAY, plans=data.SINGLE_PLANS)
    assert selected[:, 0].tolist() == list(range(7 * DAY, 14 * DAY, DAY))
    assert funnel["cierres_evaluables"] == 10
    assert funnel["primer_cierre_evaluable"] == stamp(7 * DAY)
    _, previous, _ = candidates("1d", frames, flags, 0, 17 * DAY, plans=data.SINGLE_PLANS, lag=True)
    assert previous[:, 0].tolist() == list(range(8 * DAY, 15 * DAY, DAY))


async def test_weekly_boundaries_discard_incomplete_calendar_week(monkeypatch, tmp_path):
    monday = minute("2026-12-07")
    a = np.full((203, 6), 100.0)
    a[:, 0] = monday + np.arange(-200, 3) * 7 * DAY
    monkeypatch.setattr(data, "CACHE", tmp_path)
    monkeypatch.setattr(data.dl, "load", lambda *args: a)
    result = await data.candles(None, "1w", monday + 2 * DAY, monday + 16 * DAY)
    np.testing.assert_array_equal(result, a[:-1])


async def test_summarized_days_with_no_possible_trigger_preserve_drawdown_and_exit():
    points = [
        [(60_000, 100), (80_000, 95)],
        [(1000, 90), (3000, 70), (5000, 90)],
        [(100, 99), (300, 100.8), (500, 100.1)],
    ]
    raw = bars(START, 3)
    raw[DAY - 1, 4] = 95
    raw[DAY : 2 * DAY, 1:5] = [90, 90, 70, 90]
    market = market_for(raw, LOT)
    args = (market, "1h", np.array([opportunity(START + 1)]), EMPTY, ex.Execution(slip=0.0))
    archive = Archive(points)
    all_ticks, _, details, dd = await btc_ticks.replay(archive, *args)
    assert details[0]["transacciones"] == 8
    archive.below_entry = btc_ticks.Archive(None, minutes=raw).below_entry
    archive.daily[1] = None
    subset, _, summary, compressed_dd = await btc_ticks.replay(archive, *args)
    np.testing.assert_array_equal(all_ticks.trades, subset.trades)
    np.testing.assert_array_equal(all_ticks.curve, subset.curve)
    assert compressed_dd == dd
    assert summary[0]["dias_sin_cruce"] == 1 and summary[0]["transacciones"] == 5
    assert summary[0]["tp1_utc"] == details[0]["tp1_utc"]


@pytest.mark.parametrize(
    "exit_minute, adx1, adx2, blocked", [(61, 24, np.nan, "reentrada"), (DAY + 70, 38.59, 34, "ocupada")]
)
async def test_first_archive_keeps_cash_and_reentry_guard_from_minute_period(exit_minute, adx1, adx2, blocked):
    first = data.TRADES_START - DAY
    raw = bars(first, 2)
    raw[exit_minute, 1:5] = [100, 101, 99, 100]
    market = market_for(raw, LOT)
    rows = np.array(
        [opportunity(first + 60), opportunity(first + DAY + 60), opportunity(first + DAY + 120, first + DAY + 120)],
        float,
    )
    rows[:, signals.ADX1] = adx1
    rows[:, signals.ADX2] = adx2
    sig = signals.Signals(rows, EMPTY, EMPTY, np.empty((0, 8)))
    setting = ex.Execution(slip=0.0)
    prefix = early_fills(raw, market, "1h", sig, setting, False)
    assert list(prefix) == [first + 60]
    assert prefix[first + 60].trade[ex.EXIT] == first + exit_minute

    class Later:
        async def day(self, day):
            assert day == data.TRADES_START
            return day * 60_000 + np.array([7_200_000, 7_200_100, 7_200_101]), np.array([100, 101, 100.4])

    book, decisions, details, dd = await btc_ticks.replay(
        Later(), market, "1h", rows, EMPTY, setting, minute_fills=prefix
    )
    assert [r["resultado"] for r in decisions] == ["entrada", blocked, "entrada"]
    assert [row["modelo"] for row in ledger("1h", book, details)] == ["velas_1m", "transacciones"]
    assert book.trades[:, ex.ENTER].tolist() == [first + 60, data.TRADES_START + 120]
    assert dd is None
    assert book.metrics[1, pf.STAKE] > book.metrics[0, pf.STAKE]
    assert book.curve[-1] > max(book.curve[0], INITIAL)
    assert (book.curve[0] > INITIAL) == (exit_minute < DAY)
    raw[exit_minute, 1:5] = 100
    with pytest.raises(ValueError, match="operación pendiente"):
        early_fills(raw, market, "1h", sig, setting, False)


async def test_under_minimum_open_balance_is_valued_without_an_imaginary_sale():
    archive = Archive([[(60_000, 100), (70_000, 40)]])
    ops = np.array([opportunity(START + 1)], float)
    ops[:, signals.ADX2] = np.nan
    book, _, details, _ = await btc_ticks.replay(
        archive, market_for(bars(START), LOT), "4h", ops, EMPTY, ex.Execution(slip=0.0)
    )
    t = next(ledger("4h", book, details))
    assert t["motivo"] == "abierta" and t["abierta_bajo_minimo"] == 1
    assert t["valor_remanente_usdt"] == pytest.approx(4)
    assert t["adx_conf2"] is None
    assert book.balance[-1] == INITIAL and book.curve[-1] == pytest.approx(INITIAL - 6.014)
