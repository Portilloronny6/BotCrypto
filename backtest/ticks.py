"""Muestra fija de transacciones públicas para verificar el recorrido intraminuto."""

import asyncio
import gzip
import hashlib
import json
import ssl
import time
from pathlib import Path

import aiohttp
import certifi
import numpy as np

from .download import write
from .spec import DATA, DAY, minute

DATES = ("2023-08-10", "2024-02-10", "2024-08-10", "2025-02-10", "2025-08-10", "2026-02-10", "2026-08-10")
PAIRS = ("BTCUSDT", "ETHUSDT", "SOLUSDT")
DIR = DATA / "trades"


def url(market, symbol, day):
    if market == "spot":
        return f"https://public.bybit.com/spot/{symbol}/{symbol}_{day}.csv.gz"
    return f"https://public.bybit.com/trading/{symbol}/{symbol}{day}.csv.gz"


def parse(path: Path, market, day):
    import pyarrow.csv as csv

    prices = []
    stamps = []
    config = csv.ConvertOptions(
        include_columns=["timestamp", "price"], column_types={"timestamp": "float64", "price": "float64"}
    )
    with gzip.open(path, "rb") as f:
        for batch in csv.open_csv(f, convert_options=config):
            stamps.append(batch.column(0).to_numpy())
            prices.append(batch.column(1).to_numpy())
    ts = np.concatenate(stamps)
    p = np.concatenate(prices)
    if market == "spot":
        ts /= 1000.0
    ts -= minute(day) * 60
    ok = (ts >= 0) & (ts < DAY * 60) & (p > 0) & np.isfinite(p)
    ts, p = ts[ok], p[ok]
    inversions = int((np.diff(ts) < 0).sum())
    if inversions:
        order = np.argsort(ts, kind="stable")
        p, ts = p[order], ts[order]
    if not len(p):
        raise ValueError(f"Sin operaciones válidas en {path}")
    return np.column_stack((ts, p)), inversions, int((~ok).sum())


async def collect(session, market, symbol, day):
    target = DIR / market / symbol / f"{day}.npz"
    meta = target.with_suffix(".json")
    if target.exists() and meta.exists():
        return
    target.parent.mkdir(exist_ok=True, parents=True)
    tmp = target.with_suffix(".tmp.gz")
    link = url(market, symbol, day)
    for attempt in range(5):
        h = hashlib.sha256()
        try:
            async with session.get(link, allow_redirects=False) as response:
                if response.status == 404:
                    print("Archivo no publicado", link, flush=True)
                    return
                response.raise_for_status()
                if response.status != 200:
                    raise RuntimeError(f"Recepción incompleta de {link}")
                with tmp.open("wb") as f:
                    async for part in response.content.iter_chunked(262144):
                        h.update(part)
                        f.write(part)
            array, inversions, discarded = await asyncio.to_thread(parse, tmp, market, day)
            await asyncio.to_thread(write, target, array)
            meta.write_text(
                json.dumps(
                    dict(
                        url=link,
                        sha256=h.hexdigest(),
                        original_bytes=tmp.stat().st_size,
                        n=len(array),
                        inversions=inversions,
                        invalid=discarded,
                    )
                ),
                encoding="utf-8",
            )
            print(market, symbol, day, len(array), inversions, discarded, flush=True)
            return
        except (aiohttp.ClientConnectionError, aiohttp.ClientPayloadError, TimeoutError, EOFError) as e:
            print("Reintento", day, type(e).__name__, attempt, flush=True)
            if attempt == 4:
                raise
            await asyncio.sleep(2 ** (attempt + 1))
        finally:
            tmp.unlink(missing_ok=True)


async def main():
    start = time.monotonic()
    connector = aiohttp.TCPConnector(ssl=ssl.create_default_context(cafile=certifi.where()), limit=1)
    async with aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=600)) as session:
        for m in ["spot", "linear"]:
            for s in PAIRS:
                for day in DATES:
                    await collect(session, m, s, day)
                    await asyncio.sleep(0.2)
    print("Tiempo total en segundos", int(time.monotonic() - start))


if __name__ == "__main__":
    asyncio.run(main())
