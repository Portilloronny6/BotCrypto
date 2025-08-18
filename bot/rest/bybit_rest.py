# src/bot/rest/bybit_rest.py
import ssl, socket
from typing import List, Dict, Any

import aiohttp
import certifi

BASE_URL = "https://api.bybit.com"

async def fetch_ohlcv(category: str, symbol: str, interval: str, limit: int = 200) -> List[Dict[str, Any]]:
    """
    Trae candles v5/market/kline (público). Devuelve lista de dicts:
    {symbol, interval, open, high, low, close, start, closed_at} ordenada asc.
    Tolera errores de red y retCode != 0 devolviendo lista vacía para no interrumpir el flujo.
    """
    url = f"{BASE_URL}/v5/market/kline"
    params = {"category": category, "symbol": symbol.upper(), "interval": interval, "limit": str(limit)}

    ssl_ctx = ssl.create_default_context(cafile=certifi.where())
    # Permitir IPv4/IPv6 (no forzar AF_INET)
    connector = aiohttp.TCPConnector(ssl=ssl_ctx)
    timeout = aiohttp.ClientTimeout(total=20)

    try:
        async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
            async with session.get(url, params=params) as resp:
                resp.raise_for_status()
                data = await resp.json()
    except Exception:
        # Si hay cualquier problema de red/HTTP/JSON, devolvemos [] para que el warmup continúe silenciosamente
        return []

    # Validar retCode de Bybit; si no es éxito, no hay datos útiles
    try:
        ret_code = data.get("retCode")
        if ret_code not in (0, "0", None):
            return []
    except Exception:
        pass

    result = data.get("result") or {}
    items = result.get("list") or []
    if isinstance(items, dict):  # por si viniera anidado
        items = items.get("list", [])

    out: List[Dict[str, Any]] = []
    for row in items:
        # Formato esperado en v5: [start, open, high, low, close, volume, turnover]
        try:
            start = int(row[0])
            o = float(row[1]); h = float(row[2]); l = float(row[3]); c = float(row[4])
            end = start  # Bybit da start ms; para warmup usamos start como closed_at
        except Exception:
            try:
                start = int(row.get("start") or row.get("t") or 0)
                o = float(row.get("open") or row.get("o"))
                h = float(row.get("high") or row.get("h"))
                l = float(row.get("low")  or row.get("l"))
                c = float(row.get("close") or row.get("c"))
                end = int(row.get("end") or row.get("T") or start)
            except Exception:
                continue
        out.append({
            "symbol": symbol.upper(), "interval": interval,
            "open": o, "high": h, "low": l, "close": c,
            "start": start, "closed_at": end
        })

    out.sort(key=lambda x: x["start"])
    return out