"""Cliente REST público (Bybit v5) usado para velas, tickers e instrumentos.

Este módulo trabaja sólo con endpoints públicos y maneja timeouts y pequeños
reintentos simples recorriendo una lista de endpoints base. Las funciones ya
contaban con docstrings; esta cabecera documenta el propósito del módulo.
"""

import logging
import ssl, socket
from typing import List, Dict, Any, Optional

import aiohttp
import certifi

BASE_URLS = ["https://api.bybit.com"]


def _get_retcode(data) -> tuple[bool, object]:
    """Extrae retCode de la respuesta JSON de Bybit.

    Returns:
        (True, retCode) si pudo extraerlo; (False, exception) si hubo error.
    """
    try:
        rc = data.get("retCode") if isinstance(data, dict) else None
        return True, rc
    except Exception as e:
        return False, e


async def fetch_instrument_info(category: str, symbol: str) -> Optional[Dict[str, Any]]:
    """Obtiene instrumentos-info para un símbolo (v5/market/instruments-info).

    Devuelve dict con campos crudos de Bybit (incluye lotSizeFilter, priceFilter y mínimos).
    Retorna None si falla en todos los endpoints.
    """
    params = {"category": str(category or "spot"), "symbol": str(symbol or "").upper()}
    ssl_ctx = ssl.create_default_context(cafile=certifi.where())
    connector = aiohttp.TCPConnector(ssl=ssl_ctx, family=socket.AF_INET)
    timeout = aiohttp.ClientTimeout(total=15)
    last_error: str | None = None
    async with aiohttp.ClientSession(connector=connector, timeout=timeout, trust_env=True) as session:
        for base in BASE_URLS:
            url = f"{base}/v5/market/instruments-info"
            try:
                async with session.get(url, params=params) as resp:
                    if resp.status == 403:
                        logging.warning("Bybit REST 403 Forbidden en %s", base)
                        last_error = f"403 Forbidden {base}"
                        continue
                    resp.raise_for_status()
                    data = await resp.json()
            except aiohttp.ClientResponseError as e:
                last_error = f"{e.status} {e.message}"
                logging.warning("Bybit REST error %s en %s", e.status, base)
                continue
            except Exception as e:
                last_error = str(e)
                logging.warning("Bybit REST excepción en %s: %s", base, e)
                continue
            ok, rc = _get_retcode(data)
            if not ok:
                logging.warning("Error al validar retCode en %s: %s", base, rc)
                continue
            if rc not in (0, "0", None):
                logging.warning("Bybit retCode=%s en %s", rc, base)
                continue
            result = (data or {}).get("result") or {}
            items = result.get("list") or []
            if isinstance(items, list) and items:
                # tomar primero
                return items[0]
    logging.error("Error al obtener instruments-info: %s", last_error)
    return None


async def fetch_ohlcv(category: str, symbol: str, interval: str, limit: int = 200) -> List[Dict[str, Any]]:
    """
    Trae candles v5/market/kline (público). Devuelve lista de dicts:
    {symbol, interval, open, high, low, close, start, closed_at} ordenada asc.
    Usa múltiples endpoints y proxy opcional para evitar 403 en algunos hostings.
    Mantiene UNA sola sesión para todos los intentos (evita "Session is closed").
    """
    params = {"category": category, "symbol": symbol.upper(), "interval": interval, "limit": str(limit)}

    ssl_ctx = ssl.create_default_context(cafile=certifi.where())
    connector = aiohttp.TCPConnector(ssl=ssl_ctx, family=socket.AF_INET)
    # Un poco más de margen por latencias en hosting
    timeout = aiohttp.ClientTimeout(total=25)

    last_error: str | None = None

    async with aiohttp.ClientSession(connector=connector, timeout=timeout, trust_env=True) as session:
        for base in BASE_URLS:
            url = f"{base}/v5/market/kline"
            try:
                async with session.get(url, params=params) as resp:
                    if resp.status == 403:
                        logging.warning("Bybit REST 403 Forbidden en %s", base)
                        last_error = f"403 Forbidden {base}"
                        continue
                    resp.raise_for_status()
                    data = await resp.json()
            except aiohttp.ClientResponseError as e:
                last_error = f"{e.status} {e.message}"
                logging.warning("Bybit REST error %s en %s", e.status, base)
                continue
            except Exception as e:
                last_error = str(e)
                logging.warning("Bybit REST excepción en %s: %s", base, e)
                continue

            # Validar retCode de Bybit; si no es éxito, prueba siguiente endpoint
            ok, rc = _get_retcode(data)
            if not ok:
                logging.warning("Error al validar retCode en %s: %s", base, rc)
                continue
            if rc not in (0, "0", None):
                logging.warning("Bybit retCode=%s en %s", rc, base)
                continue

            result = data.get("result") or {}
            items = result.get("list") or []
            if isinstance(items, dict):  # por si viniera anidado
                items = items.get("list", [])

            out: List[Dict[str, Any]] = []
            for row in items:
                # Formato esperado en v5: [start, open, high, low, close, volume, turnover]
                try:
                    start = int(row[0])
                    o = float(row[1])
                    h = float(row[2])
                    l = float(row[3])
                    c = float(row[4])
                    end = start  # Bybit da start ms; para warmup usamos start como closed_at
                except Exception:
                    try:
                        start = int(row.get("start") or row.get("t") or 0)
                        o = float(row.get("open") or row.get("o"))
                        h = float(row.get("high") or row.get("h"))
                        l = float(row.get("low") or row.get("l"))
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

    logging.error("Error al obtener candles (falló el endpoint único): %s", last_error)
    return []


async def fetch_last_price(category: str, symbol: str) -> float | None:
    """Obtiene el último precio (lastPrice) vía Bybit v5/market/tickers.

    Usa los mismos endpoints y política de timeouts que fetch_ohlcv.
    Devuelve float o None si falla en todos los endpoints.
    """

    params = {"category": str(category or "spot"), "symbol": str(symbol or "").upper()}

    ssl_ctx = ssl.create_default_context(cafile=certifi.where())
    connector = aiohttp.TCPConnector(ssl=ssl_ctx, family=socket.AF_INET)
    timeout = aiohttp.ClientTimeout(total=15)

    last_error: str | None = None

    async with aiohttp.ClientSession(connector=connector, timeout=timeout, trust_env=True) as session:
        for base in BASE_URLS:
            url = f"{base}/v5/market/tickers"
            try:
                async with session.get(url, params=params) as resp:
                    if resp.status == 403:
                        logging.warning("Bybit REST 403 Forbidden en %s", base)
                        last_error = f"403 Forbidden {base}"
                        continue
                    resp.raise_for_status()
                    data = await resp.json()
            except aiohttp.ClientResponseError as e:
                last_error = f"{e.status} {e.message}"
                logging.warning("Bybit REST error %s en %s", e.status, base)
                continue
            except Exception as e:
                last_error = str(e)
                logging.warning("Bybit REST excepción en %s: %s", base, e)
                continue

            ok, rc = _get_retcode(data)
            if not ok:
                logging.warning("Error al validar retCode en %s: %s", base, rc)
                continue
            if rc not in (0, "0", None):
                logging.warning("Bybit retCode=%s en %s", rc, base)
                continue

            result = data.get("result") or {}
            items = result.get("list") or []
            if not isinstance(items, list) or not items:
                continue
            item = items[0] or {}
            # Algunas claves posibles para precio
            for key in ("lastPrice",):
                try:
                    v = item.get(key)
                    if v is None:
                        continue
                    return float(v)
                except Exception:
                    continue
    logging.error("Error al obtener lastPrice (falló el endpoint único): %s", last_error)
    return None
