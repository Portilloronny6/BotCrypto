"""Reproduce las puertas de App con los estados de StrategyRT, sin conexión ni credenciales."""

import argparse
import hashlib
import json
import time
from bisect import bisect_right
from pathlib import Path
from types import SimpleNamespace

import numpy as np

from bot.utils.helpers import DEPENDENCY_PROFILES

from .spec import CACHE, END, MARKETS, MODES, PLANS, REPORT, RULES, START, SYMBOLS, TF, WARM


def app_for(symbol, plan):
    from bot.app import App

    # Se usa el selector real, sin inicializar clientes, notificaciones ni workers.
    app = App.__new__(App)
    app._active_symbols = [symbol]
    app.dep_profiles = DEPENDENCY_PROFILES
    app.default_dep_profile_name = next(p for p in app.dep_profiles if p.split()[0] == plan.split("-")[0])
    app.entry_root_by_symbol = {}
    app.profile_by_symbol = {}
    app.strategies = {(symbol, tf): SimpleNamespace(last_condition={"ready": True}) for tf in PLANS[plan]}
    root = PLANS[plan][0]
    if not app.set_entry_root(symbol, root):
        raise ValueError(f"No se pudo seleccionar la entrada de {plan}")
    for (_, tf), strat in app.strategies.items():
        if strat.strict_entry_lb != (tf == root):
            raise AssertionError(f"El contador estricto no coincide para {plan} en {tf}")
    return app


def snapshots(folder, market, symbol, tf):
    with np.load(folder / f"{market}-{symbol}-{tf}.npz", allow_pickle=False) as pack:
        bars = pack["a"]
        expected = pack["expected"]
    # Solo para cotejar las carteras «actual» del protocolo original, que sí tenían techo.
    expected[expected[:, 3] > RULES["actual"][1], :2] = 0
    times = bars[:, 0].astype(np.int64) + TF[tf]
    delta = np.diff(times)
    if np.any(delta <= 0) or np.any(delta % TF[tf]):
        raise ValueError(f"Serie desordenada o desalineada en {symbol} {tf}")
    return times, bars, expected


def warmed(clock, ix, tf):
    """Tras un hueco, la referencia se reinicia y exige otra vez 55 cierres consecutivos."""
    return ix + 1 >= WARM and clock[ix] - clock[ix + 1 - WARM] == (WARM - 1) * TF[tf]


def confirmed(app, sym, plan, frames, lag):
    root, *higher = PLANS[plan]
    ts, _, expected = frames[root]
    indices = np.flatnonzero((ts > START) & (ts < END) & (expected[:, 0] != 0))
    result = []
    # El estado de la decisión multitemporal solo depende de la dirección de cada
    # intervalo y de la raíz activa. Se llama al código del bot una vez por combinación.
    known = {}
    for i in indices:
        if not warmed(ts, i, root):
            continue
        t = int(ts[i])
        direction = int(expected[i, 0])
        signals = [direction]
        for tf in higher:
            clock, _, flags = frames[tf]
            ix = bisect_right(clock, t - int(lag)) - 1
            if not warmed(clock, ix, tf) or t - int(lag) - clock[ix] >= TF[tf]:
                break
            signals.append(int(flags[ix, 1]))
        if len(signals) != 1 + len(higher):
            continue
        state = tuple(signals)
        if state not in known:
            for tf, v in zip(PLANS[plan], signals, strict=True):
                strat = app.strategies[sym, tf]
                strat.last_cond_long = v == 1
                strat.last_cond_short = v == -1
            side = "BUY" if direction == 1 else "SELL"
            active = app._mtf_active_set(sym, side)
            known[state] = app._mtf_pick_entry_tf(sym, active) == root and app._mtf_gate_check(sym, root, side)[0]
        if known[state]:
            result.append((t, direction, int(i)))
    return result


def replay_guards(app, sym, root, frame, signals, mode, book, contacts):
    ts, bars, expected = frame
    app._reentry_block = {}
    strat = app.strategies[sym, root]
    i = signals_n = busy = guard = 0
    held = -1
    expiry = {}
    for t, sign, k in signals:
        side = "BUY" if sign == 1 else "SELL"
        if mode not in ("BOTH", side):
            continue
        signals_n += 1
        if t <= held:
            busy += 1
            continue
        if app._is_reentry_blocked(sym, root, side):
            ix = expiry[side]
            if ix is not None and ix <= k:
                strat.last_condition = {"ema_slow": round(float(expected[ix, 2]), 4)}
                app._update_reentry_guard_touch(sym, root, strat, bars[ix, 2], bars[ix, 3], int(ts[ix]) * 60000 - 1)
            strat.last_condition = {"ema_slow": round(float(expected[k, 2]), 4)}
            app._maybe_clear_reentry_guard(sym, root, strat, bars[k, 4], sign == 1, sign == -1)
            if app._is_reentry_blocked(sym, root, side):
                guard += 1
                continue
        # Formato estable al principio de cada fila de build, apertura, cierre y lado.
        if i >= len(book) or int(book[i, 0]) != t or int(book[i, 2]) != sign:
            raise AssertionError(f"El selector de App difiere en {sym} {root} {mode} a {t}")
        held = int(book[i, 1])
        i += 1
        app._set_reentry_guard(sym, root, side)
        touch = contacts[sign]
        when = bisect_right(ts, held)
        pos = int(np.searchsorted(touch, when))
        expiry[side] = int(touch[pos]) if pos < len(touch) else None
    if i != len(book):
        raise AssertionError(f"Faltan entradas en {sym} {root} {mode}")
    return signals_n, busy, guard, i


def check_one(folder, market, symbol, source):
    frames = {}
    stats = []
    for plan, names in PLANS.items():
        root = names[0]
        if root == "1m":
            frames.clear()
        for tf in names:
            if tf not in frames:
                frames[tf] = snapshots(folder, market, symbol, tf)
        app = app_for(symbol, plan)
        _, bars, expected = frames[root]
        slow = np.fromiter((round(float(x), 4) for x in expected[:, 2]), float, len(expected))
        touch = {
            1: np.flatnonzero((bars[:, 3] <= slow) & (slow > 0)),
            -1: np.flatnonzero((bars[:, 2] >= slow) & (slow > 0)),
        }
        for lag in (False, True) if len(names) > 1 else (False,):
            eligible = confirmed(app, symbol, plan, frames, lag)
            case = "confirmacion_previa" if lag else "base"
            with np.load(source / plan / f"completo-{case}.npz", allow_pickle=False) as pk:
                modes, rules = pk["modes"].tolist(), pk["rules"].tolist()
                offsets, rows, ids, counts = (pk[k] for k in ("offsets", "rows", "ids", "counts"))
            for mode in MODES[market]:
                number = modes.index(mode) * len(rules) + rules.index("actual")
                book = rows[ids[offsets[number] : offsets[number + 1]], :3]
                values = replay_guards(app, symbol, root, frames[root], eligible, mode, book, touch)
                if list(values) != counts[number, [0, 2, 3, 5]].tolist():
                    raise AssertionError(f"Diferencia de bloqueos en {market} {symbol} {plan} {mode} {case}")
                stats.append(
                    dict(
                        plan=plan,
                        modo=mode,
                        escenario=case,
                        senales=values[0],
                        ocupada=values[1],
                        reentrada=values[2],
                        entradas=values[3],
                    )
                )
    return stats


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--out", type=Path, default=REPORT)
    parser.add_argument("--ready", action="store_true")
    parser.add_argument("--symbols", nargs="+", choices=SYMBOLS, default=list(SYMBOLS))
    parser.add_argument("--markets", nargs="+", choices=MARKETS, default=list(MARKETS))
    args = parser.parse_args()
    dest = args.out / "validacion_perfiles"
    dest.mkdir(parents=True, exist_ok=True)
    for m in args.markets:
        for sym in args.symbols:
            source = CACHE / m / sym
            if args.ready and (
                not (source / "meta.json").is_file()
                or not all((args.folder / f"{m}-{sym}-{tf}.npz").is_file() for tf in TF)
            ):
                continue
            name = dest / f"{m}-{sym}.json"
            digest = hashlib.sha256(
                (source / "meta.json").read_bytes()
                + Path(__file__).read_bytes()
                + Path(__file__).parents[1].joinpath("bot", "app.py").read_bytes()
            ).hexdigest()
            if name.exists() and json.loads(name.read_text())["version"] == digest:
                continue
            tic = time.monotonic()
            stats = check_one(args.folder, m, sym, source)
            name.write_text(json.dumps(dict(version=digest, mercado=m, par=sym, pruebas=stats)))
            print(
                m,
                sym,
                len(stats),
                "escenarios",
                sum(r["entradas"] for r in stats),
                "entradas",
                round(time.monotonic() - tic, 1),
                "s",
            )


if __name__ == "__main__":
    main()
