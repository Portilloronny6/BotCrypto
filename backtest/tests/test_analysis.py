"""Límites de selección, ausencia de anticipación y contraste estadístico."""

from dataclasses import fields
from itertools import product

import numpy as np
import pytest

from backtest.evaluate import freeze
from backtest.inference import dates, holm, indices_for, intervals, paired, totals
from backtest.metrics import performance
from backtest.rolling import FIELDS, KEY, SCOPES, YEARS, verify
from backtest.signals import features
from backtest.spec import DAY, GRID, INITIAL, START, aligned, minute


def training():
    rows = []
    for p in ["desarrollo", "validacion"]:
        for name in GRID.values():
            rows.append(
                dict(
                    mercado="spot",
                    modo="BUY",
                    plan="Light-15m",
                    escenario="base",
                    universo="cartera",
                    periodo=p,
                    regla=name,
                    entradas=150,
                    pares=8,
                    dd=0.05,
                    retorno=0.01,
                )
            )
    return rows


def test_rolling_years_preserve_leap_days_and_exclude_partial_windows():
    assert len(YEARS) == 48 and YEARS[0][1] == START
    by_label = {label: (a, b) for label, a, b in YEARS}
    assert by_label["2023-03"] == (minute("2023-03-01"), minute("2024-03-01"))
    assert by_label["2023-03"][1] - by_label["2023-03"][0] == 366 * DAY
    assert YEARS[-1] == ("2025-12", minute("2025-12-01"), minute("2026-12-01"))


def test_rolling_reconciles_every_january_and_detects_missing_or_duplicate_starts():
    records = []
    reference = []
    for (month, _, _), scope, rule in product(YEARS, SCOPES, KEY):
        x = dict.fromkeys(FIELDS, 0) | dict(mercado="spot", modo="BUY", regla=rule, plan="Light-15m", universo=scope)
        records.append(x | {"inicio": month})
        if month.endswith("-01"):
            reference.append(x | dict(escenario="base", periodo="validacion" if month == "2025-01" else month[:4]))
    args = (reference, "spot", ["Light-15m"])
    assert verify(records, *args) == 16
    for incomplete in (records[:-1], records + records[:1]):
        with pytest.raises(ValueError):
            verify(incomplete, *args)
    records[0]["dd"] = 0.01
    with pytest.raises(ArithmeticError, match="enero"):
        verify(records, *args)


def test_freeze_validation_only_accepts_or_rejects():
    rows = training()
    assert freeze(rows)[0]["congelado"] == "actual"
    for r in rows:
        if r["regla"] == "sin_techo":
            r["retorno"] = 0.8 if r["periodo"] == "desarrollo" else -0.04
        if r["regla"] == "sin_rango":
            r["retorno"] = 0.12
        if r["regla"] == "sin_piso":
            r.update(entradas=99, retorno=0.95)
        if r["regla"] == "r15_50":
            r.update(pares=4, retorno=0.95)
    choice = freeze(rows)[0]
    assert choice["ganador"] == "sin_techo" and choice["congelado"] == "actual"
    assert choice["candidatos"] == 40
    for r in rows:
        if r["regla"] == "sin_techo" and r["periodo"] == "validacion":
            r.update(entradas=30, pares=3, retorno=0.02)
    assert freeze(rows)[0]["congelado"] == "sin_techo"
    with pytest.raises(ValueError):
        freeze([*rows, rows[0] | dict(periodo="prueba", retorno=999)])


def test_no_eligible_candidate_is_not_a_winner():
    choice = freeze([r | dict(entradas=0) for r in training()])[0]
    assert choice["candidatos"] == 0 and choice["ganador"] is None
    assert not choice["aceptado"] and choice["congelado"] == "actual"


@pytest.mark.parametrize("cut", [18, 19, 20, 37, 38, 39, 41, 97, 420])
def test_future_price_shocks_do_not_change_past_features(cut):
    rng = np.random.default_rng(202612)
    n = 600
    price = np.round(10 + np.cumsum(rng.normal(0, 0.01, n)), 2)
    price[25:100] = price[24]
    price[cut:] *= 1e8
    a = np.column_stack([np.arange(n), price, price + 0.1, price - 0.1, price])
    full = features(a, "1m")
    first = features(a[:cut], "1m")
    for f in fields(full):
        np.testing.assert_array_equal(getattr(first, f.name), getattr(full, f.name)[:cut])


@pytest.mark.parametrize("n,block", [(9, 3), (10, 4), (22, 1), (1823, 14), (362, 60), (20, 20)])
def test_resampling_wraps_exactly_without_padding(n, block):
    logs = np.arange(n) * 0.002 - 0.1
    idx = indices_for(n, block, 8)
    np.testing.assert_array_equal(idx, indices_for(n, block, 8))
    by_hand = []
    for choice in idx:
        sample = [logs[(i + j) % n] for i in choice for j in range(block)][:n]
        by_hand.append(np.sum(sample))
    np.testing.assert_allclose(totals(logs, block, idx), by_hand, atol=1e-10)


def test_paired_contrast_preserves_sign_and_dependence():
    rng = np.random.default_rng(72)
    x = INITIAL * np.exp(np.cumsum(rng.normal(0, 0.007, 250)))
    y = x * np.exp(np.cumsum(rng.normal(0.0001, 0.001, 250)))
    idx = indices_for(len(x), 14, 500)
    forward = paired(x, y, 14, idx)
    reverse = paired(y, x, 14, idx)
    assert forward["delta"] == pytest.approx((y[-1] - x[-1]) / INITIAL)
    assert forward["limite_inf"] == pytest.approx(-reverse["limite_sup"])
    assert forward["p"] == reverse["p"]
    null = paired(x, x, 14, idx)
    assert null["p"] == 1 and null["dias_distintos"] == null["limite_sup"] == 0
    assert not null["variacion"]
    with pytest.raises(ValueError):
        paired(x, y[1:], 14, idx)


def test_holm_family_counts_ties():
    np.testing.assert_allclose(holm([0.025, 0.01, 0.9, 0.025]), [0.075, 0.04, 0.9, 0.075])
    with pytest.raises(ValueError):
        holm([1.2])


def test_utc_week_leap_year_and_continuous_months():
    sunday = minute("2024-03-03")
    assert aligned(sunday, 7 * DAY) == minute("2024-02-26")
    t = dates(START, 365 + 365 + 366)
    assert (str(t[0]), str(t[-1])) == ("2022-01-01", "2024-12-31")
    curve = INITIAL * np.exp(np.cumsum(np.cos(np.arange(len(t))) * 0.001))
    records = intervals(curve, t)
    for unit in ["M", "Y"]:
        part = [x for x in records if x["frecuencia"] == unit]
        assert sum(x["dias"] for x in part) == len(curve)
        assert np.prod([1 + x["retorno"] for x in part]) == pytest.approx(curve[-1] / INITIAL)
        assert sum(x["neto"] for x in part) == pytest.approx(curve[-1] - INITIAL)
    assert next(x["dias"] for x in records if x["fecha"] == "2024-02") == 29


def test_drawdown_includes_initial_deposit_and_non_recovered_slumps():
    x = performance(np.array([900.0, 1000.0, 1100.0, 850.0, 1099.0]))
    assert x["dd"] == pytest.approx(1 - 850 / 1100)
    assert x["dia_pico"] == 2 and x["dia_valle"] == 3 and x["dia_recuperacion"] is None
    assert x["dias_bajo_maximo"] == 2 and x["fraccion_bajo_maximo"] == 0.6
    y = performance(np.array([900.0, 1000.0, 1001.0]))
    assert y["dd"] == pytest.approx(0.1) and y["dia_pico"] == -1 and y["dia_recuperacion"] == 1
