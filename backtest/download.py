"""Descarga pública, incremental y acotada de velas V5 y tasas de financiación."""

import argparse
import asyncio
import json
import os
import ssl
import time
from dataclasses import dataclass, field
from itertools import zip_longest
from pathlib import Path

import aiohttp
import certifi
import numpy as np

from bot.config import INTERVAL_MAP

from .spec import DATA, END, INTERVAL_MINUTES, MARKETS, START, SYMBOLS, TF, aligned, stamp

HOST = "https://api.bybit.com/v5/market/"
BLOCK = 40000


@dataclass
class Bucket:
    limit: float
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    next: float = 0.0
    cooldown: float = 0.0
    speed: float = 0.0
    recovery: float = 0.0

    def __post_init__(self):
        self.speed = min(3.0, self.limit)
        self.recovery = time.monotonic() + 120

    def slow(self, delay):
        now = time.monotonic()
        if now > self.cooldown:
            self.speed = max(0.5, self.speed * 0.7)
            self.cooldown = now + 15
        self.next = max(self.next, now + max(5, delay))
        self.recovery = now + 300

    def success(self):
        if time.monotonic() > self.recovery:
            self.speed = min(self.limit, self.speed + 0.25)
            self.recovery = time.monotonic() + 120


class Public:
    def __init__(self, rate: int, workers: int, *, end: int = END):
        self.rate = rate
        self.workers = workers
        self.end = end
        self.next = 0.0
        self.requests = 0
        self.rows = 0
        self.clock = asyncio.Lock()
        self.buckets = {}
        self.start = time.monotonic()
        self.pending = []

    async def __aenter__(self):
        context = ssl.create_default_context(cafile=certifi.where())
        self.session = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(ssl=context, limit=self.workers),
            timeout=aiohttp.ClientTimeout(total=35),
            trust_env=False,
        )
        return self

    async def __aexit__(self, *args):
        await self.session.close()

    async def pace(self, key):
        if key not in self.buckets:
            self.buckets[key] = Bucket(4.0 if key == ("kline", "linear") else 5.0)
            if key == ("kline", "linear"):
                self.buckets[key].speed = 1.25
        state = self.buckets[key]
        async with state.lock:
            while state.next > time.monotonic():
                await asyncio.sleep(state.next - time.monotonic())
            async with self.clock:
                while self.next > time.monotonic():
                    await asyncio.sleep(self.next - time.monotonic())
                self.next = time.monotonic() + 1 / self.rate
            state.next = time.monotonic() + 1 / state.speed
        return state

    async def get(self, endpoint: str, **params):
        for attempt in range(8):
            state = await self.pace((endpoint, params.get("category")))
            try:
                self.requests += 1
                async with self.session.get(HOST + endpoint, params=params, allow_redirects=False) as r:
                    if r.status == 403:
                        raise RuntimeError("Bybit rechazó la consulta (403). Descarga detenida.")
                    if r.status in (429, 500, 502, 503, 504):
                        raise TimeoutError(f"HTTP {r.status}")
                    r.raise_for_status()
                    payload = await r.json()
                ret = payload["retCode"]
                if ret in (429, 10006, 10000, 10016):
                    raise TimeoutError(f"V5 {ret}")
                if ret != 0:
                    raise RuntimeError(f"V5 {ret}: {endpoint} {params}")
                if int(payload["time"]) < self.end * 60000:
                    raise RuntimeError("El corte incluye velas futuras")
                state.success()
                return payload["result"]
            except (aiohttp.ClientConnectionError, aiohttp.ClientPayloadError, TimeoutError, ValueError) as exc:
                delay = min(90, 2**attempt)
                if isinstance(exc, TimeoutError):
                    if "10006" in str(exc) or "429" in str(exc):
                        self.next = max(self.next, time.monotonic() + delay)
                        state.slow(delay)
                print(
                    "Reintento",
                    endpoint,
                    params.get("category"),
                    params.get("symbol"),
                    type(exc).__name__,
                    str(exc)[:65],
                    delay,
                    round(state.speed, 2),
                    flush=True,
                )
                if attempt == 7:
                    raise
                await asyncio.sleep(delay)
        raise RuntimeError("Sin respuesta")


def write(path: Path, a):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    with tmp.open("wb") as file:
        np.savez_compressed(file, a=a)
    os.replace(tmp, path)


def read(path: Path):
    with np.load(path, allow_pickle=False) as npz:
        return npz["a"]


def location(m, s, frame):
    return DATA / m / s / frame


def load(m, s, frame):
    files = sorted(location(m, s, frame).glob("*.npz"))
    if not files:
        raise FileNotFoundError(location(m, s, frame))
    return np.concatenate([read(f) for f in files], axis=0)


async def info(client, m):
    file = DATA / f"instruments-{m}.json"
    if file.exists():
        return
    opts = {"category": m}
    if m == "linear":
        opts["limit"] = 1000
    catalog = {}
    while True:
        doc = await client.get("instruments-info", **opts)
        catalog.update({d["symbol"]: d for d in doc["list"] if d["symbol"] in SYMBOLS})
        if not doc.get("nextPageCursor") or set(SYMBOLS) <= catalog.keys():
            break
        opts["cursor"] = doc["nextPageCursor"]
    if set(catalog) != set(SYMBOLS):
        raise ValueError(f"Faltan instrumentos de {m}")
    file.write_text(json.dumps(catalog, indent=2, ensure_ascii=False), encoding="utf-8")


async def risk_limits(client):
    file = DATA / "risk-linear.json"
    if file.exists():
        return
    risk = {}
    for symbol in SYMBOLS:
        doc = await client.get("risk-limit", category="linear", symbol=symbol)
        tier = next(item for item in doc["list"] if item["symbol"] == symbol and int(item["isLowestRisk"]) == 1)
        if not 0 < float(tier["maintenanceMargin"]) < 0.1:
            raise ValueError(f"Tasa de mantenimiento no válida para {symbol}")
        risk[symbol] = tier
    file.write_text(json.dumps(risk, indent=2), encoding="utf-8")


async def rates(client, s):
    file = location("linear", s, "funding") / "history.npz"
    if file.exists():
        return
    end = END * 60000 - 1
    rows = []
    while end >= START * 60000:
        doc = await client.get("funding/history", category="linear", symbol=s, endTime=end, limit=200)
        page = doc["list"]
        if not page:
            break
        times = [int(r["fundingRateTimestamp"]) for r in page]
        if max(times) > end or any(r["symbol"] != s for r in page):
            raise ValueError("Financiación no ordenable")
        rows.extend(
            (t / 60000, float(d["fundingRate"])) for t, d in zip(times, page, strict=True) if t >= START * 60000
        )
        end = min(times) - 1
        if len(page) < 200:
            break
    a = np.asarray(sorted(rows), dtype=float)
    if not len(a) or not np.isfinite(a).all() or (np.diff(a[:, 0]) <= 0).any():
        raise ValueError(f"Financiación inválida para {s}")
    await asyncio.to_thread(write, file, a)
    print("funding", s, len(a), stamp(a[0, 0]), stamp(a[-1, 0]), flush=True)


def validate(a, first, last, step):
    if not len(a):
        return
    t, o, h, low, c = a[:, :5].T
    invalid = (~np.isfinite(a).all(axis=1)) | (low <= 0) | (low > np.minimum(o, c)) | (np.maximum(o, c) > h)
    if invalid.any():
        raise ValueError(f"{invalid.sum()} OHLC inválidos. Primera fila {a[invalid][0].tolist()}")
    if t[0] < first or t[-1] >= last or (np.diff(t) <= 0).any() or ((t - first) % step != 0).any():
        raise ValueError(f"Tiempos inválidos en {first}..{last} ({step})")


async def fetch_klines(client, m, s, frame, first, last):
    """Lee [first, last) sin escribir en la caché. El llamante valida y decide cómo guardar."""
    mark = frame.startswith("mark")
    field = frame.removeprefix("mark")
    step = INTERVAL_MINUTES[field]
    endpoint = "mark-price-kline" if mark else "kline"
    width = 5 if mark else 6
    pages = []
    for lo in range(first, last, step * 1000):
        hi = min(lo + 1000 * step, last)
        doc = await client.get(
            endpoint,
            category=m,
            symbol=s,
            interval=INTERVAL_MAP[field],
            start=lo * 60000,
            end=hi * 60000 - 1,
            limit=1000,
        )
        if doc.get("symbol") != s or doc.get("category") != m:
            raise ValueError(f"Símbolo o contrato erróneo en {s} {frame}")
        rows = doc["list"]
        if not rows:
            continue
        page = np.asarray(rows, dtype=np.float64)[::-1, :width].copy()
        page[:, 0] /= 60000
        # V5 a veces completa una página con filas anteriores a start si hay huecos.
        page = page[(page[:, 0] >= lo) & (page[:, 0] < hi)]
        pages.append(page)
    return np.concatenate(pages) if pages else np.empty((0, width))


async def block(client, m, s, frame, first, last):
    file = location(m, s, frame) / f"{first:09d}.npz"
    if file.exists():
        return
    inspect = file.with_suffix(".revisar")
    if inspect.exists():
        client.pending.append(inspect)
        return
    step = INTERVAL_MINUTES[frame.removeprefix("mark")]
    a = await fetch_klines(client, m, s, frame, first, last)
    try:
        validate(a, first, last, step)
    except ValueError as exc:
        # Conservar la respuesta original para contrastarla con las operaciones públicas.
        # No se incluye en el motor ni se da por terminada una serie con este bloque.
        await asyncio.to_thread(write, inspect, a)
        client.pending.append(inspect)
        print("Revisar", m, s, frame, stamp(first), str(exc), flush=True)
        return
    await asyncio.to_thread(write, file, a)
    client.rows += len(a)


def first_time(m, s, frame):
    for file in sorted(location(m, s, frame).glob("*.npz")):
        a = read(file)
        if len(a):
            return int(a[0, 0])
    return None


def jobs_for(m, s, frame):
    step = TF[frame.removeprefix("mark")]
    end = aligned(END, step)
    start = aligned(START, step) - 200 * step
    if frame in ("1m", "mark1m", "mark1h"):
        # Evita consultar años anteriores al alta de un activo.
        first = first_time(m, s, "15m")
        if first:
            start = max(start, aligned(first - 1440, step))
    for lo in range(start, end, step * BLOCK):
        yield (m, s, frame, lo, min(lo + step * BLOCK, end))


async def work(client, phase, jobs, *, workers=None):
    q = asyncio.Queue()
    for j in jobs:
        q.put_nowait(j)
    total = q.qsize()
    done = 0

    async def worker():
        nonlocal done
        while not q.empty():
            job = q.get_nowait()
            if isinstance(job, str):
                await rates(client, job)
            else:
                await block(client, *job)
            done += 1
            if done % 10 == 0 or done == total:
                elapsed = time.monotonic() - client.start
                print(
                    f"{phase} {done}/{total} | {client.rows:,} nuevas | {client.requests} consultas | {elapsed:.0f} s | {client.requests / max(elapsed, 1):.1f}/s",
                    flush=True,
                )

    async with asyncio.TaskGroup() as group:
        for _ in range(workers or client.workers):
            group.create_task(worker())


async def download(phases, workers, rate, markets, symbols):
    DATA.mkdir(parents=True, exist_ok=True)
    async with Public(rate, workers) as client:
        for m in markets:
            await info(client, m)
            if m == "linear":
                await risk_limits(client)
        for phase in phases:
            if phase == "detail":
                sources = [(m, "1m") for m in markets]
                if "linear" in markets:
                    sources.append(("linear", "mark1m"))
                # Cada fuente progresa aunque otra deba hacer una pausa. Se mantienen
                # los límites conjuntos de solicitudes y conexiones del mismo cliente.
                if client.workers >= len(sources):
                    count, extra = divmod(client.workers, len(sources))
                    async with asyncio.TaskGroup() as group:
                        for i, (m, frame) in enumerate(sources):
                            jobs = [j for s in symbols for j in jobs_for(m, s, frame)]
                            group.create_task(work(client, f"{phase}-{m}-{frame}", jobs, workers=count + (i < extra)))
                    continue
                jobs = []
                for s in symbols:
                    parts = [jobs_for(m, s, frame) for m, frame in sources]
                    jobs.extend(j for batch in zip_longest(*parts) for j in batch if j)
                await work(client, phase, jobs)
                continue
            if phase == "funding":
                if "linear" in markets:
                    await work(client, phase, symbols)
                continue
            frames = {
                "higher": ["1w", "1d", "12h", "4h", "1h", "15m"],
                "minute": ["1m"],
                "mark": ["mark1m"],
                "hourmark": ["mark1h"],
            }[phase]
            jobs = [
                job
                for m in markets
                for s in symbols
                for tf in frames
                if m == "linear" or not tf.startswith("mark")
                for job in jobs_for(m, s, tf)
            ]
            await work(client, phase, jobs)
        if client.pending:
            raise ValueError(f"Hay {len(client.pending)} bloques apartados para revisión en {DATA}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, default=12)
    parser.add_argument("--rate", type=int, default=13)
    parser.add_argument(
        "--phases",
        nargs="+",
        choices=["higher", "funding", "hourmark", "minute", "mark", "detail"],
        default=["higher", "funding", "hourmark", "detail"],
    )
    parser.add_argument("--symbols", nargs="+", choices=SYMBOLS, default=SYMBOLS)
    parser.add_argument("--markets", nargs="+", choices=MARKETS, default=MARKETS)
    args = parser.parse_args()
    if not 1 <= args.rate <= 32 or not 1 <= args.workers <= 24:
        parser.error("Se admiten de 1 a 32 consultas/s con entre 1 y 24 conexiones")
    asyncio.run(download(args.phases, args.workers, args.rate, args.markets, args.symbols))


if __name__ == "__main__":
    main()
