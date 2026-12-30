"""Datos públicos necesarios para valorar y recuperar futuros simulados. Todo el reloj está en ms UTC."""

import math
from dataclasses import dataclass

import aiohttp

from bot.paper.margin import Contract, Tier
from bot.rest.bybit_rest import _market_data, fetch_instrument_info, valid_ohlc

MINUTE = 60_000
HOUR = 60 * MINUTE


class MissingData(ValueError):
    """Respuesta ausente, incoherente o todavía no publicada. Se puede volver a consultar."""


def number(raw: object, *, signed: bool = False) -> float:
    try:
        value = float(str(raw))
    except (ValueError, TypeError) as exc:
        raise MissingData("Dato de mercado inválido") from exc
    if not math.isfinite(value) or (not signed and value <= 0):
        raise MissingData("Dato de mercado fuera de rango")
    return value


@dataclass(frozen=True)
class Quote:
    mark: float
    next_ms: int
    at_ms: int


@dataclass(frozen=True)
class Bar:
    opening: float
    high: float
    low: float
    close: float


def contract_from(symbol: str, info: dict, rows: list) -> Contract:
    if (
        info.get("symbol") != symbol
        or info.get("contractType") != "LinearPerpetual"
        or info.get("settleCoin") != "USDT"
        or info.get("status") != "Trading"
    ):
        raise MissingData("Se requiere un perpetuo USDT en negociación")
    tiers: list[Tier] = []
    matched = [r for r in rows if isinstance(r, dict) and r.get("symbol") == symbol]
    for row in sorted(matched, key=lambda x: number(x.get("riskLimitValue"))):
        limit = number(row.get("riskLimitValue"))
        rate = number(row.get("maintenanceMargin"))
        last = tiers[-1] if tiers else Tier(0, 0, 0, 0)
        expected = last.deduction + last.limit * (rate - last.rate)
        raw = row.get("mmDeduction")
        deduction = expected if raw in (None, "") else number(raw, signed=True)
        if (
            rate >= 1
            or rate < last.rate
            or limit <= last.limit
            or deduction < 0
            or deduction > last.limit * rate
            or (not tiers and str(row.get("isLowestRisk")) != "1")
        ):
            raise MissingData("Tramos de riesgo incoherentes")
        tiers.append(Tier(limit, rate, deduction, number(row.get("maxLeverage"))))
    if not tiers:
        raise MissingData("Sin límites de riesgo")
    lot = info.get("lotSizeFilter") or {}
    return Contract(
        tick=number((info.get("priceFilter") or {}).get("tickSize")),
        step=number(lot.get("qtyStep")),
        minimum=number(lot.get("minOrderQty")),
        maximum=number(lot.get("maxMktOrderQty")),
        min_notional=number(lot.get("minNotionalValue")),
        max_leverage=number((info.get("leverageFilter") or {}).get("maxLeverage")),
        tiers=tuple(tiers),
    )


class PublicFutures:
    def __init__(self, testnet: bool, session: aiohttp.ClientSession | None):
        self.testnet = testnet
        self.session = session

    async def _rows(self, path: str, symbol: str, **params: str) -> tuple[list, int]:
        rows, server = await _market_data(
            path, {"category": "linear", "symbol": symbol, **params}, self.testnet, self.session
        )
        if not server:
            raise MissingData("Servicio de mercado no disponible")
        return rows, server

    async def contract(self, symbol: str, info: dict | None = None) -> Contract:
        if info is None:
            info = await fetch_instrument_info("linear", symbol, testnet=self.testnet, session=self.session)
        if not info:
            raise MissingData("Sin filtros del contrato")
        rows, _ = await self._rows("risk-limit", symbol)
        return contract_from(symbol, info, rows)

    async def ticker(self, symbol: str) -> Quote:
        rows, now = await self._rows("tickers", symbol)
        for row in rows:
            if isinstance(row, dict) and row.get("symbol") == symbol:
                return Quote(number(row.get("markPrice")), int(number(row.get("nextFundingTime"))), now)
        raise MissingData("Sin marca del contrato")

    async def rates(self, symbol: str, start: int, end: int) -> dict[int, float]:
        """Tasas ya liquidadas en [inicio, fin]. Nunca se utiliza la proyección del ticker."""
        result: dict[int, float] = {}
        while start <= end:
            # La API devuelve como máximo 200, de la más reciente a la más antigua.
            until = min(end, start + 7 * 24 * HOUR - 1)
            rows, server = await self._rows(
                "funding/history", symbol, startTime=str(start), endTime=str(until), limit="200"
            )
            if server < until - 1000 or len(rows) >= 200:
                raise MissingData("Historial incompleto")
            for r in rows:
                if not isinstance(r, dict) or r.get("symbol") != symbol:
                    raise MissingData("Símbolo de financiación incorrecto")
                at = int(number(r.get("fundingRateTimestamp")))
                if not start <= at <= until:
                    continue
                rate = number(r.get("fundingRate"), signed=True)
                if at % MINUTE or abs(rate) >= 1 or result.setdefault(at, rate) != rate:
                    raise MissingData("Tasa de financiación incoherente")
            start = until + 1
        return dict(sorted(result.items()))

    async def bars(self, symbol: str, start: int, end: int) -> dict[int, Bar]:
        """Velas de marca de un minuto en [inicio, fin]. No se sustituyen por velas de operaciones."""
        result: dict[int, Bar] = {}
        if start % MINUTE or end % MINUTE or end < start:
            raise ValueError("Ventana de marcas inválida")
        while start <= end:
            until = min(start + 999 * MINUTE, end)
            rows, _ = await self._rows(
                "mark-price-kline", symbol, interval="1", start=str(start), end=str(until + MINUTE - 1), limit="1000"
            )
            for row in rows:
                if not isinstance(row, list) or len(row) < 5:
                    raise MissingData("Falta la vela de marca")
                at = int(number(row[0]))
                if not start <= at <= until:
                    continue
                bar = Bar(*(number(x) for x in row[1:5]))
                if at % MINUTE or not valid_ohlc(bar.opening, bar.high, bar.low, bar.close):
                    raise MissingData("Precios de marca inválidos")
                result[at] = bar
            if any(t not in result for t in range(start, until + 1, MINUTE)):
                raise MissingData("Faltan precios de marca en el histórico")
            start = until + MINUTE
        return result
