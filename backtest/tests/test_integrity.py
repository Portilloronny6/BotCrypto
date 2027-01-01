"""Comprobaciones independientes de financiación, marcas y descarga segura por bloques."""

import numpy as np
import pyarrow as pa
import pytest

from backtest import download
from backtest import execution as e
from backtest.audit import check_activity, check_volume, funding_costs, validate_continuity
from backtest.livecheck import snapshots, warmed
from backtest.marks import affected, contradicted, corroborate, extend
from backtest.spec import START


def test_original_portfolio_keeps_its_adx_ceiling_without_changing_live_reference(tmp_path):
    bars = np.array([[START, 1, 1, 1, 1], [START + 1, 1, 1, 1, 1]])
    live = np.array([[1, 1, 1, 34, 1, 1, 1], [-1, -1, 1, 34.0001, -1, -1, 1]])
    path = tmp_path / "spot-BTCUSDT-1m.npz"
    np.savez(path, a=bars, expected=live)
    _, _, historical = snapshots(tmp_path, "spot", "BTCUSDT", "1m")
    np.testing.assert_array_equal(historical[:, :2], [[1, 1], [0, 0]])
    np.testing.assert_array_equal(historical[:, 2:], live[:, 2:])
    with np.load(path) as pack:
        np.testing.assert_array_equal(pack["expected"], live)


def test_funding_reconstruction_respects_both_boundaries_and_partial_sales():
    def times(a, b):
        array = [None if t is None else (START + t) * 60 for t in (a, b)]
        return pa.array(array, type=pa.timestamp("s", tz="UTC"))

    table = pa.table(
        dict(
            par=["A", "A"],
            lado=["BUY", "SELL"],
            cantidad=[2.0, 3.0],
            entrada_utc=times(0, 1),
            salida_o_corte_utc=times(3, 3),
            t1_utc=times(1, None),
            t2_utc=times(2, None),
            fraccion_vendida_tp1=[0.6, 0.0],
            fraccion_vendida_tp2=[0.2, 0.0],
        )
    )
    calendar = {"A": (START + np.arange(5), np.r_[0, np.cumsum([500, 20, -5, 10, 300])])}
    np.testing.assert_allclose(funding_costs(table, calendar), [-2 * (20 - 5 * 0.4 + 10 * 0.2), 3 * (-5 + 10)])


def test_only_confirmed_mark_openings_can_extend_reported_extremes():
    a = np.array([[14, 100, 103, 99, 103], [15, 103, 102, 99, 101]], dtype=float)
    assert contradicted(a).tolist() == [1]
    with pytest.raises(ValueError):
        download.validate(a, 14, 16, 1)
    high = [0, 93, 105, 90, 101]
    changed = extend(a[1], a[0], high)
    np.testing.assert_array_equal(changed, [15, 103, 103, 99, 101])
    with pytest.raises(ValueError):
        extend(a[1], [14, 100, 103, 99, 102], high)
    with pytest.raises(ValueError):
        extend(a[1], a[0], [0, 93, 102, 90, 101])
    with pytest.raises(ValueError):
        contradicted(np.array([[100, 110, 108, 105, 109.0]]))
    trades = np.zeros((3, e.WIDTH))
    trades[:, e.ENTER], trades[:, e.EXIT] = 10, 15
    trades[:, e.DIR], trades[:, e.PRICE] = -1, 102.5 * 1.005 / 1.1
    trades[1, e.EXIT] = 14
    trades[2, e.WHY] = e.TREND
    rec = dict(minuto=15, original=a[1], observado=changed)
    assert affected(trades, 10, 0.005, rec) == (1, 1)
    assert affected(trades, 1, 0.005, rec) == (1, 0)


def test_missing_minutes_require_a_consecutive_warmup_and_volume_confirmation():
    clock = np.r_[np.arange(100), np.arange(103, 200)]
    assert warmed(clock, 99, "1m")
    assert not warmed(clock, 153, "1m")
    assert warmed(clock, 154, "1m")
    minutes = np.array([[t, 3, 5, 1, 4, 2] for t in range(3, 15)], float)
    quarter = np.array([[0, 3, 5, 1, 4, 24]], float)
    assert check_volume(quarter, minutes, 0, 3) == 24
    for column in (1, 2, 3, 4, 5):
        broken = quarter.copy()
        broken[:, column] += 1
        with pytest.raises(ArithmeticError):
            check_volume(broken, minutes, 0, 3)


def test_repeated_mark_anomaly_needs_independent_prices_and_extra_intervals():
    raw = [15, 103, 102, 99, 101]
    corrected = [15, 103, 103, 99, 101]
    checks = {"1m": raw, "3m": raw, "5m": raw}
    with pytest.raises(ValueError, match="15 y 30"):
        corroborate(raw, corrected, checks)
    checks.update({"15m": [15, 103, 105, 98, 100], "30m": [0, 104, 106, 98, 102]})
    assert corroborate(raw, corrected, checks) == ["3m", "5m"]
    for key, wrong in [
        ("3m", [15, 103, 101, 98, 101]),
        ("5m", [15, 104, 104, 98, 101]),
        ("15m", raw),
        ("30m", [0, 101, 102, 98, 100]),
    ]:
        with pytest.raises(ValueError):
            corroborate(raw, corrected, checks | {key: wrong})


def test_audit_rejects_an_unexplained_omission_or_exit(tmp_path):
    with pytest.raises(AssertionError, match="interrupción"):
        validate_continuity(tmp_path, [], [dict(huecos=1)])
    row = dict(
        huecos=0,
        sin_dato=1,
        mercado="spot",
        plan="Pruebas-1m",
        universo="cartera",
        escenario="base",
        regla="actual",
        periodo="completo",
    )
    with pytest.raises(AssertionError, match="cotización"):
        validate_continuity(tmp_path, [], [row])


def test_activity_control_rejects_both_early_and_late_fills():
    inactive = {("spot", "A"): np.array([4, 5, 7])}
    for filled in (4, 5, 7, 8):
        with pytest.raises(AssertionError):
            check_activity(np.array(["A"]), np.array([4]), np.array([filled]), "spot", inactive)
    check_activity(np.array(["A", "A"]), np.array([2, 4]), np.array([2, 6]), "spot", inactive)


@pytest.mark.asyncio
async def test_invalid_page_is_saved_outside_trading_series(tmp_path, monkeypatch):
    class Client:
        pending = []
        rows = 0

        async def get(self, *args, **kwargs):
            return dict(symbol="TEST", category="spot", list=[[START * 60000, 50, 20, 10, 15, 10]])

    client = Client()
    monkeypatch.setattr(download, "DATA", tmp_path)
    await download.block(client, "spot", "TEST", "1m", START, START + 1)
    assert len(client.pending) == 1
    np.testing.assert_array_equal(download.read(client.pending[0]), [[START, 50, 20, 10, 15, 10]])
    assert not list(tmp_path.rglob("*.npz"))
    with pytest.raises(FileNotFoundError):
        download.load("spot", "TEST", "1m")
