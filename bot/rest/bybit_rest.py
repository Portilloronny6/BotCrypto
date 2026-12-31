"""Datos públicos de Bybit V5. Nunca se adjuntan credenciales a estas consultas."""

import asyncio
import logging
import math
import ssl
import time
from collections.abc import Mapping
from datetime import UTC, datetime
from functools import cache
from typing import Any

import aiohttp
import certifi

log = logging.getLogger(__name__)
MAINNET = "https://api.bybit.com"
TESTNET = "https://api-testnet.bybit.com"


@cache
def tls_context() -> ssl.SSLContext:
    return ssl.create_default_context(cafile=certifi.where())


def public_session() -> aiohttp.ClientSession:
    """Comparte conexiones durante el arranque, con concurrencia limitada."""
    return aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(ssl=tls_context(), limit=8),
        timeout=aiohttp.ClientTimeout(total=20),
        trust_env=True,
    )


def _rate_limit_delay(attempt: int, headers: Mapping[str, str] | None, server_ms: int | None = None) -> float:
    """Respeta la ventana que indica Bybit y deja margen para el reloj del servidor."""
    delay = float(2**attempt)
    if headers:
        try:
            delay = max(delay, float(headers.get("Retry-After", "0")))
        except (ValueError, TypeError):
            pass
        try:
            reset_ms = int(headers.get("X-Bapi-Limit-Reset-Timestamp", "0"))
            now = int(server_ms or time.time_ns() // 1_000_000)
            delay = max(delay, (reset_ms - now) / 1000 + 0.1)
        except (ValueError, TypeError):
            pass
    return delay


async def _market_data(
    endpoint: str,
    params: dict[str, str],
    testnet: bool,
    session: aiohttp.ClientSession | None,
) -> tuple[list, int]:
    if session is None:
        async with public_session() as client:
            return await _market_data(endpoint, params, testnet, client)
    url = f"{TESTNET if testnet else MAINNET}/v5/market/{endpoint}"
    for attempt in range(3):
        try:
            async with session.get(url, params=params) as response:
                response.raise_for_status()
                payload = await response.json()
            if not isinstance(payload, dict):
                log.warning("Respuesta inesperada de Bybit en %s", endpoint)
                break
            code = str(payload.get("retCode"))
            if code != "0":
                if attempt < 2 and code in {"10000", "10006", "10016", "429"}:
                    delay = _rate_limit_delay(attempt, response.headers, payload.get("time"))
                    if delay <= 30:
                        log.info("Bybit %s devolvió %s. Reintento en %.2f segundos", endpoint, code, delay)
                        await asyncio.sleep(delay)
                        continue
                log.warning("Bybit %s %s devolvió el código %s", endpoint, params, code)
                break
            result = payload.get("result")
            rows = result.get("list") if isinstance(result, dict) else None
            if not isinstance(rows, list):
                log.warning("Respuesta inesperada de Bybit en %s", endpoint)
                break
            return rows, int(payload.get("time") or time.time_ns() // 1_000_000)
        except (aiohttp.ClientConnectionError, TimeoutError, aiohttp.ClientResponseError) as exc:
            retryable = not isinstance(exc, aiohttp.ClientResponseError) or exc.status in {429, 500, 502, 503, 504}
            if not retryable or attempt == 2:
                log.warning("Error de Bybit en %s para %s: %s", endpoint, params, exc)
                break
            if isinstance(exc, aiohttp.ClientResponseError) and exc.status == 429:
                delay = _rate_limit_delay(attempt, exc.headers)
                if delay > 30:
                    log.warning("El límite de Bybit impide reintentar ahora la consulta %s", endpoint)
                    break
            else:
                delay = 0.5 * (2**attempt)
            await asyncio.sleep(delay)
        except (aiohttp.ClientError, ValueError, TypeError) as exc:
            log.warning("Respuesta inválida en %s: %s", endpoint, exc)
            break
    return [], 0


def candle_end_ms(start_ms: int, interval: str) -> int:
    """Fin inclusivo en milisegundos, igual al campo end de kline por WebSocket."""
    if interval == "M":
        start = datetime.fromtimestamp(start_ms / 1000, UTC)
        next_month = datetime(start.year + (start.month == 12), start.month % 12 + 1, 1, tzinfo=UTC)
        return int(next_month.timestamp() * 1000) - 1
    minutes = {"D": 1440, "W": 10080}.get(interval)
    if minutes is None:
        minutes = int(interval)
    if minutes <= 0:
        raise ValueError("Intervalo inválido")
    return start_ms + 60_000 * minutes - 1


def candle_start_ms(end_ms: int, interval: str) -> int:
    """Inicio UTC correspondiente a un cierre inclusivo, incluso en meses variables."""
    if interval == "M":
        end = datetime.fromtimestamp(end_ms / 1000, UTC)
        return int(datetime(end.year, end.month, 1, tzinfo=UTC).timestamp() * 1000)
    return end_ms - candle_end_ms(0, interval)


def valid_ohlc(open_price: float, high: float, low: float, close: float) -> bool:
    return (
        all(math.isfinite(value) for value in (open_price, high, low, close))
        and 0 < low <= min(open_price, close) <= max(open_price, close) <= high
    )


async def fetch_ohlcv(
    category: str,
    symbol: str,
    interval: str,
    limit: int = 200,
    *,
    testnet: bool = False,
    session: aiohttp.ClientSession | None = None,
    end_ms: int | None = None,
) -> list[dict[str, Any]]:
    """Devuelve hasta limit velas cerradas, sin duplicados y de antigua a reciente."""
    return await _klines(category, symbol, interval, limit, testnet, session, end_ms, chart=False)


async def fetch_chart(
    category: str, symbol: str, interval: str, *, testnet: bool, session: aiohttp.ClientSession
) -> list[dict[str, Any]]:
    """Solo para visualización. Incluye la vela abierta y el volumen sin alterar el histórico de señales."""
    return await _klines(category, symbol, interval, 500, testnet, session, None, chart=True)


def volume(value: Any) -> float | None:
    try:
        number = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    return number if math.isfinite(number) and number >= 0 else None


async def _klines(
    category: str,
    symbol: str,
    interval: str,
    limit: int,
    testnet: bool,
    session: aiohttp.ClientSession | None,
    end_ms: int | None,
    *,
    chart: bool,
) -> list[dict[str, Any]]:
    if not 1 <= limit <= 1000:
        raise ValueError("limit debe estar entre 1 y 1000")
    interval = str(interval)
    params = {
        "category": category,
        "symbol": symbol.upper(),
        "interval": interval,
        # La primera fila de Bybit suele ser la vela en curso.
        "limit": str(min(limit + 1, 1000)),
    }
    if end_ms is not None:
        params["end"] = str(end_ms)
    rows, server_ms = await _market_data("kline", params, testnet, session)
    if end_ms is not None:
        server_ms = min(server_ms, end_ms + 1)
    candles = {}
    for row in rows:
        try:
            if isinstance(row, dict):
                start = int(row["start"] if "start" in row else row["t"])
                prices = [row[k] if k in row else row[k[0]] for k in ("open", "high", "low", "close")]
            elif isinstance(row, (tuple, list)):
                start = int(row[0])
                prices = row[1:5]
            else:
                continue
            open_price, high, low, close = map(float, prices)
            end = candle_end_ms(start, interval)
            if start < 0 or (start if chart else end) >= server_ms or not valid_ohlc(open_price, high, low, close):
                continue
        except (ValueError, TypeError, KeyError, IndexError, OverflowError, OSError):
            continue
        candles[start] = {
            "symbol": symbol.upper(),
            "interval": interval,
            "start": start,
            "closed_at": end,
            "open": open_price,
            "high": high,
            "low": low,
            "close": close,
        }
        if chart:
            amount = row.get("volume") if isinstance(row, dict) else row[5] if len(row) > 5 else None
            candles[start].update(volume=volume(amount), confirmed=end < server_ms)
    return [candles[t] for t in sorted(candles)[-limit:]]


async def fetch_instrument_info(
    category: str,
    symbol: str,
    *,
    testnet: bool = False,
    session: aiohttp.ClientSession | None = None,
) -> dict[str, Any] | None:
    params = {"category": category, "symbol": symbol.upper()}
    rows, _ = await _market_data("instruments-info", params, testnet, session)
    return next((row for row in rows if isinstance(row, dict) and row.get("symbol") == symbol.upper()), None)


async def fetch_last_price(
    category: str,
    symbol: str,
    *,
    testnet: bool = False,
    session: aiohttp.ClientSession | None = None,
) -> float | None:
    params = {"category": category, "symbol": symbol.upper()}
    rows, _ = await _market_data("tickers", params, testnet, session)
    for row in rows:
        if not isinstance(row, dict) or row.get("symbol") != symbol.upper():
            continue
        try:
            value = float(row.get("lastPrice", ""))
        except (ValueError, TypeError):
            continue
        if math.isfinite(value) and value > 0:
            return value
    return None


async def fetch_market_symbols(
    category: str,
    *,
    testnet: bool = False,
    session: aiohttp.ClientSession | None = None,
) -> frozenset[str]:
    """Consulta el catálogo público de tickers del mercado y la red seleccionados."""
    rows, _ = await _market_data("tickers", {"category": category}, testnet, session)
    return frozenset(
        row["symbol"] for row in rows if isinstance(row, dict) and isinstance(row.get("symbol"), str) and row["symbol"]
    )
