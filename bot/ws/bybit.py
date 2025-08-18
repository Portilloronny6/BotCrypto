"""Utilidades para Bybit WebSocket v5.

Este módulo expone:
- BYBIT_WS_BASE: endpoints WS públicos por tipo de mercado (spot, linear, inverse, option).
- constructores de tópicos para suscripción a streams (kline, tickers, publicTrade).
"""

BYBIT_WS_BASE = {
    "spot": "wss://stream.bybit.com/v5/public/spot",
    "linear": "wss://stream.bybit.com/v5/public/linear",
    "inverse": "wss://stream.bybit.com/v5/public/inverse",
    "option": "wss://stream.bybit.com/v5/public/option",
}


def build_kline_topic(interval_code: str, symbol: str) -> str:
    """Construye el tópico de kline para Bybit v5.

    Args:
        interval_code: código de intervalo Bybit (por ejemplo, "1", "3", "5", "60", "D").
        symbol: símbolo de trading (p. ej. "BTCUSDT").

    Returns:
        Cadena con el tópico, formato: "kline.{interval}.{SYMBOL}".
    """
    return f"kline.{interval_code}.{symbol.upper()}"


def build_ticker_topic(symbol: str) -> str:
    """Construye el tópico de tickers para Bybit v5.

    Args:
        symbol: símbolo de trading.

    Returns:
        Cadena con el tópico, formato: "tickers.{SYMBOL}".
    """
    return f"tickers.{symbol.upper()}"


def build_trade_topic(symbol: str) -> str:
    """Construye el tópico de trades públicos para Bybit v5.

    Args:
        symbol: símbolo de trading.

    Returns:
        Cadena con el tópico, formato: "publicTrade.{SYMBOL}".
    """
    return f"publicTrade.{symbol.upper()}"
