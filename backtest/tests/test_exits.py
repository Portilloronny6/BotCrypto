"""El bot y el estudio de salidas deben cerrar en el mismo punto."""

import importlib.util
from dataclasses import astuple
from pathlib import Path

import numpy as np
import pytest

from backtest import exits as study
from bot.positions import exits
from bot.positions.manager import PositionManager

RULE = tuple(float(v) for v in astuple(study.policies("linear")["lb_ajusta1_chand3"]))


def path(seed, minutes=60 * 60):
    rng = np.random.default_rng(seed)
    close = 100 * np.exp(np.cumsum(rng.normal(0, 0.0009, minutes)))
    opened = np.r_[100.0, close[:-1]]
    high = np.maximum(opened, close) * (1 + rng.random(minutes) * 0.0006)
    low = np.minimum(opened, close) * (1 - rng.random(minutes) * 0.0006)
    quotes = np.column_stack([opened, high, low, close])
    data = np.zeros((minutes // 60, 9))
    data[:, study.ATR] = 0.6
    data[:, study.COLOR] = rng.choice([1, -2, -1, 2], len(data), p=[0.45, 0.05, 0.05, 0.45])
    data[:, study.BIAS] = rng.choice([0, 1, -1], len(data), p=[0.96, 0.02, 0.02])
    return quotes, data


def simulated(quotes, data, side):
    rec, curve = np.zeros(len(study.FIELDS)), np.zeros(10)
    ends = np.arange(1, len(data) + 1) * 60
    empty = np.empty((0, 2))
    study.simulate(rec, side, 60, 0, ends, data, quotes, 0, len(quotes), empty, 0.0, 0.0, RULE, curve, 0)
    return int(rec[study.EXIT]), int(rec[study.WHY]), rec[study.GROSS]


def live(quotes, data, side):
    name, pm = ("long" if side > 0 else "short"), PositionManager()
    entry = quotes[60, 0]
    meta = dict(interval="1h", entry=entry, qty=1, category="linear") | exits.setup(
        name, entry, data[0, study.ATR], stop_atr=3, tight_atr=1, signal_at=60
    )
    position = pm.add("BTCUSDT", name, tp=None, sl=None, meta=meta)
    for now in range(60, len(quotes)):
        o, h, low, c = quotes[now]
        if now > 60 and now % 60 == 0:
            bar = data[now // 60 - 1]
            if bar[study.BIAS] == -side:
                return now, study.TREND, side * (o / entry - 1)
            if side * bar[study.COLOR] < 0:
                exits.on_weakness(position.meta, name, now)
        for k, price in enumerate((o, *((low, h) if c >= o else (h, low)), c)):
            if pm.on_price("BTCUSDT", price):
                # El estudio cierra en el nivel del stop. Un hueco de apertura se paga al precio real.
                level = price if k == 0 else position.meta["trail_stop"]
                return now, study.STOP, side * (level / entry - 1)
    return len(quotes) - 1, study.OPEN, side * (quotes[-1, 3] / entry - 1)


@pytest.mark.parametrize("side", [1, -1])
def test_bot_and_study_exit_at_the_same_minute_and_price(side):
    reasons = set()
    for seed in range(60):
        quotes, data = path(seed)
        expected, got = simulated(quotes, data, side), live(quotes, data, side)
        assert got[:2] == expected[:2], seed
        assert got[2] == pytest.approx(expected[2], abs=1e-12)
        reasons.add(expected[1])
    assert {study.STOP, study.TREND} <= reasons


@pytest.mark.parametrize("side", [1, -1])
def test_weakness_only_moves_the_stop(side):
    """Con precio plano, una vela débil acerca el stop y no cierra."""
    quotes = np.full((600, 4), 100.0)
    data = np.zeros((10, 9))
    data[:, study.ATR], data[:, study.COLOR] = 1.0, -side
    assert simulated(quotes, data, side)[1] == study.OPEN
    quotes[300:, :] = 100 - side * 1.01
    assert simulated(quotes, data, side)[:2] == (300, study.STOP)
    data[:, study.COLOR] = side
    assert simulated(quotes, data, side)[1] == study.OPEN


def test_curve_and_bootstrap_are_consistent():
    curve = np.array([0.1, -0.3, 0.05, 0.4])
    assert study.drawdown(curve) == pytest.approx(0.3)
    flat = study.bootstrap(np.full(400, 0.01), 14, repeats=200)
    assert flat["diferencia"] == pytest.approx(4) and flat["inferior"] == pytest.approx(4)
    draw = np.random.default_rng(1).normal(0, 1, 400)
    noise = study.bootstrap(draw - draw.mean(), 14, repeats=500)
    assert noise["p"] > 0.9 and noise["inferior"] < 0 < noise["superior"]


def test_every_new_rule_has_an_initial_stop():
    for market in ("spot", "linear"):
        book = study.policies(market)
        assert all(p.sl > 0 for name, p in book.items() if name not in ("actual", "solo_giro"))
        assert book["actual"].flip == (1 if market == "linear" else 2)
        assert book["lb_ajusta1_chand3"] == study.Policy(sl=3, trail=3, momentum=study.TIGHTEN, tight=1)


def test_bot_exit_rules_do_not_need_the_study():
    source = Path(importlib.util.find_spec("bot.positions.exits").origin).read_text()
    assert "import numpy" not in source and "backtest import" not in source
