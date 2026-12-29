"""Reproduce doce meses desde cada inicio mensual sin arrastrar posiciones de la ventana anterior."""

import argparse
import hashlib
import json
import time
from contextlib import ExitStack
from itertools import product
from pathlib import Path

import numpy as np

from . import execution as e
from . import signals as sg
from .build import KEY, atomic_json, atomic_npz, fingerprint
from .cash import CashReplay
from .evaluate import allocate, stat, write
from .inference import read
from .portfolio import read_market
from .series import history
from .spec import CACHE, END, FEES, MARKETS, MODES, PLANS, REPORT, RULES, SIDES, START, SYMBOLS, TF, stamp


def windows():
    month = np.datetime64(stamp(START)[:7], "M")
    while True:
        start, stop = (
            int(t.astype("datetime64[m]").astype(np.int64)) for t in (month, month + np.timedelta64(12, "M"))
        )
        if stop > END:
            break
        yield str(month), start, stop
        month += np.timedelta64(1, "M")


YEARS = tuple(windows())
SCOPES = ("cartera", "BTC")
FIELDS = (
    "entradas",
    "cerradas",
    "abiertas",
    "neto",
    "neto_cerradas",
    "neto_abiertas",
    "retorno",
    "dd",
    "comisiones",
    "deslizamiento",
    "financiacion",
    "exposicion_media",
    "huecos",
    "sin_capital",
    "sin_dato",
)


def plan_data(h, signals, plan):
    """Un recorrido por oportunidad y fecha de corte. La máscara indica qué carteras lo aceptaron."""
    data = {}
    cases = list(product(MODES[h.market], KEY))
    for label, start, stop in YEARS:
        lo, hi = np.searchsorted(signals.rows[:, sg.TIME], [start, stop])
        rows = signals.rows[lo:hi]
        cache = np.zeros((len(rows), e.WIDTH))
        mask = np.zeros(len(rows), dtype=np.uint8)
        counters = []
        for i, (direction, rule) in enumerate(cases):
            ids, counts = e.replay(
                rows,
                signals.up_times,
                signals.down_times,
                h.minutes,
                h.begin,
                start,
                stop,
                TF[PLANS[plan][0]],
                SIDES[direction],
                RULES[rule],
                h.mark,
                h.risk,
                h.market == "linear",
                e.settings(e.Execution()),
                cache,
            )
            mask[ids] |= 1 << i
            counters.append(counts)
        keep = mask != 0
        data[label] = np.column_stack((cache[keep], mask[keep]))
        data[label + "-counts"] = np.asarray(counters)
    return data


def prepare(market, symbol):
    base = CACHE / market / symbol / "meta.json"
    if json.loads(base.read_text())["version"] != fingerprint():
        raise ValueError(f"Caché desactualizada de {market} {symbol}")
    dest = CACHE / "inicios" / market / symbol
    done = dest / "version.json"
    digest = hashlib.sha256(base.read_bytes() + Path(__file__).read_bytes()).hexdigest()
    if (
        done.exists()
        and json.loads(done.read_text())["sha256"] == digest
        and all((dest / f"{plan}.npz").is_file() for plan in PLANS)
    ):
        return
    done.unlink(missing_ok=True)
    clock = time.monotonic()
    h = history(market, symbol)
    indicators = {tf: sg.features(a, tf) for tf, a in h.frames.items() if tf != "1m"}
    for plan, names in PLANS.items():
        if names[0] == "1m":
            indicators = {"1m": sg.features(h.frames["1m"], "1m")}
        atomic_npz(dest / f"{plan}.npz", **plan_data(h, sg.build(plan, indicators), plan))
    atomic_json(done, dict(sha256=digest))
    print("Inicios", market, symbol, round(time.monotonic() - clock, 1), "s", flush=True)


def combine(market, plan, symbols, valuation):
    engine = e.Execution()
    cash = CashReplay(plan, symbols, valuation) if market == "spot" else None
    btc = np.array([symbols.index("BTCUSDT")])
    with ExitStack() as stack:
        books = [
            stack.enter_context(np.load(CACHE / "inicios" / market / s / f"{plan}.npz", allow_pickle=False))
            for s in symbols
        ]
        for label, start, stop in YEARS:
            info = dict(mercado=market, plan=plan, inicio=label, fin=stamp(stop - 1)[:10])
            raw = [z[label] for z in books]
            flags = [x[:, -1].astype(np.uint8) for x in raw]
            counts = np.stack([z[label + "-counts"] for z in books], axis=1)
            for case, (mode, rule) in enumerate(product(MODES[market], KEY)):
                trades = []
                for i, values in enumerate(raw):
                    selected = values[(flags[i] & (1 << case)) != 0].copy()
                    selected[:, -1] = i
                    if len(selected) != counts[case, i, -1]:
                        raise ValueError("Máscara de entradas inconsistente")
                    trades.append(selected)
                portfolio = np.concatenate(trades)
                for scope in SCOPES:
                    book, counters = allocate(
                        portfolio,
                        counts[case],
                        valuation,
                        start,
                        stop,
                        engine,
                        market,
                        cash,
                        rule,
                        FEES[market],
                        ids=None if scope == "cartera" else btc,
                    )
                    result = stat({}, book, counters)
                    yield info | dict(modo=mode, regla=rule, universo=scope) | {k: result[k] for k in FIELDS}


def verify(rows, summary, market, plans):
    previous = {
        (r["plan"], r["modo"], r["regla"], r["universo"], r["periodo"]): r
        for r in summary
        if r["mercado"] == market and r["escenario"] == "base" and r["regla"] in KEY
    }
    expected = set(product(plans, MODES[market], KEY, SCOPES, (k for k, _, _ in YEARS)))
    anchors = 0
    for r in rows:
        k = tuple(r[x] for x in ("plan", "modo", "regla", "universo", "inicio"))
        if k not in expected or r["mercado"] != market:
            raise ValueError(f"Fecha o variante de inicio duplicada o inesperada {k}")
        expected.remove(k)
        if r["huecos"] or r["sin_dato"] or r["cerradas"] + r["abiertas"] != r["entradas"]:
            raise ValueError(f"Comprobar discontinuidad o recuento en {k}")
        if not np.isclose(r["neto_cerradas"] + r["neto_abiertas"], r["neto"], atol=1e-8, rtol=1e-8):
            raise ArithmeticError(f"Abiertas y cerradas incoherentes en {k}")
        if k[-1].endswith("-01"):
            year = k[-1][:4]
            ref = previous[*k[:-1], "validacion" if year == "2025" else year]
            if not np.allclose([r[x] for x in FIELDS], [ref[x] for x in FIELDS], rtol=1e-10, atol=1e-10):
                raise ArithmeticError(f"La ventana de enero difiere de su libro original {k}")
            anchors += 1
    if expected:
        raise ValueError(f"Faltan {len(expected)} inicios de cartera")
    return anchors


def run(root, market):
    dest = root / "spot10" if market == "spot" else root
    cfg = json.loads((dest / "ejecucion.json").read_text())
    symbols, plans = cfg["simbolos"], cfg["planes"]
    if market not in cfg["mercados"] or "BTCUSDT" not in symbols or cfg["minimo_spot"] != (market == "spot"):
        raise ValueError("La comparación de inicios necesita BTC y el mercado indicado")
    for symbol in symbols:
        prepare(market, symbol)
    val = read_market(market, symbols)
    rows = []
    for plan in plans:
        rows.extend(combine(market, plan, symbols, val))
        print("Ventanas", market, plan, len(rows), flush=True)
    checked = verify(rows, read(dest / "resumen.parquet"), market, plans)
    write(dest / "inicios.parquet", rows)
    print("Inicios de enero coincidentes", checked, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=REPORT)
    parser.add_argument("--markets", nargs="+", choices=MARKETS, default=MARKETS)
    parser.add_argument("--ready", action="store_true", help="Solo preparar pares con datos y motor ya calculados")
    args = parser.parse_args()
    for market in args.markets:
        if args.ready:
            for symbol in SYMBOLS:
                if (CACHE / market / symbol / "meta.json").is_file():
                    prepare(market, symbol)
        else:
            run(args.out, market)


if __name__ == "__main__":
    main()
