"""Comprobación independiente con el intérprete de producción y las series descargadas."""

import argparse
import hashlib
import json
import os
from pathlib import Path

import numpy as np

from bot.strategy.realtime import StrategyRT

from .download import load
from .series import complete, gaps, reconcile
from .spec import INTERVAL_MINUTES, MARKETS, RULES, SYMBOLS, TF

# El estudio original conserva el nombre «actual» para la banda histórica.
LIVE_ADX = RULES["sin_techo"]


def sample(market, symbol, tf, limit):
    a = load(market, symbol, tf)
    if tf != "1m" and gaps(a, TF[tf]):
        a, _ = reconcile(a, load(market, symbol, "1m"), TF[tf])
    if len(a) > limit:
        pos = len(a) // 2
        k = limit // 3
        a = np.concatenate((a[:k], a[pos : pos + k], a[-k:]))
    return a


def reference(a, tf):
    result = np.empty((len(a), 7))
    colors = {"Rojo claro": -1, "Rojo oscuro": 2, "Verde claro": 1, "Verde oscuro": -2, "Neutro": 0}
    step = INTERVAL_MINUTES[tf]
    for i, (t, o, h, low, c, *_) in enumerate(a):
        if i == 0 or a[i - 1, 0] + step != t:
            live = StrategyRT("BTCUSDT", tf, strict_entry_lb=True)
            dep = StrategyRT("BTCUSDT", tf)
        candle = dict(
            open=float(o), high=float(h), low=float(low), close=float(c), closed_at=(int(t) + step) * 60000 - 1
        )
        entry = live.on_candle_close(candle, compute_regime=False)
        confirmation = dep.on_candle_close(candle, compute_regime=False)

        def sign(signal):
            return 0 if not signal else (1 if signal["type"] == "BUY" else -1)

        result[i] = [
            sign(entry),
            sign(confirmation),
            live.ema_slow.value,
            live.adx.adx,
            int(live.close_short) - int(live.close_long),
            colors.get((live.last_condition or {}).get("lb_color"), 0),
            int(live._lb_greens_since_flip <= 5 and live._lb_reds_since_flip <= 5),
        ]
    return result


def predictions(r):
    """Columnas comparables con StrategyRT, tanto en entrada como en confirmación."""
    nominal = (r.bias * r.color > 0) & (r.slopes == np.where(abs(r.color) == 1, 1, -1)) & (r.adx > LIVE_ADX[0])
    return np.column_stack(
        [
            r.bias * nominal * r.strict,
            r.bias * nominal,
            r.slow,
            r.adx,
            np.where(r.age >= 3, r.bias, 0),
            r.color,
            r.strict,
        ]
    )


def compare(base, inputs):
    from .signals import features

    summary = {}
    for name in sorted(base.glob("*.npz")):
        with np.load(name) as pack:
            tf = str(pack["tf"])
            a = pack["a"]
            stamp = hashlib.sha256(memoryview(np.ascontiguousarray(a))).hexdigest()
            r = features(a, tf)
            expected = pack["expected"]
            version = str(pack["numpy_version"]) if "numpy_version" in pack else "desconocida"
        actual = predictions(r)
        diffs = (actual != expected).sum(axis=0)
        if diffs.any():
            i = np.flatnonzero((actual != expected).any(axis=1))[0]
            print(name.stem, diffs, i, actual[i], expected[i])
            raise AssertionError("Diferencia con producción")
        summary[name.stem] = dict(
            sha256=stamp,
            numpy_proyecto=version,
            numpy_motor=np.__version__,
            candles=len(actual),
            entries=int(np.count_nonzero(actual[:, 0])),
            confirmations=int(np.count_nonzero(actual[:, 1])),
            diffs=diffs.tolist(),
        )
    if not summary:
        raise ValueError("Sin muestra")
    print("Series:", len(summary), "velas:", sum(d["candles"] for d in summary.values()), "diferencias: 0")
    inputs.write_text(json.dumps(summary, indent=2), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--compare", type=Path)
    parser.add_argument("--symbols", nargs="+", choices=SYMBOLS, default=list(SYMBOLS))
    parser.add_argument("--markets", nargs="+", choices=MARKETS, default=list(MARKETS))
    parser.add_argument("--frames", nargs="+", choices=TF, default=list(TF))
    parser.add_argument("--limit", type=int, default=30000)
    parser.add_argument("--ready", action="store_true", help="Omite las series que aún faltan por descargar.")
    args = parser.parse_args()
    args.folder.mkdir(parents=True, exist_ok=True)
    if args.compare:
        compare(args.folder, args.compare)
        return
    for m in args.markets:
        for s in args.symbols:
            for tf in args.frames:
                f = args.folder / f"{m}-{s}-{tf}.npz"
                if f.exists():
                    continue
                if args.ready and (not complete(m, s, tf) or (tf in ("15m", "1m") and not complete(m, s, "1m"))):
                    continue
                a = sample(m, s, tf, args.limit)
                print(f.stem, len(a), flush=True)
                tmp = f.with_suffix(".partial")
                with tmp.open("wb") as stream:
                    np.savez_compressed(stream, a=a, tf=tf, numpy_version=np.__version__, expected=reference(a, tf))
                os.replace(tmp, f)


if __name__ == "__main__":
    main()
