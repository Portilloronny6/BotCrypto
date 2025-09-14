"""Protocolos base para estrategias de trading.

Este módulo define la interfaz mínima que debe cumplir cualquier estrategia
para ser utilizada por el orquestador (App). Mantener este contrato ayuda a
sustituir o agregar estrategias sin modificar el resto del sistema.
"""

from typing import Optional, Protocol


class Strategy(Protocol):
    """Contrato de una estrategia basada en velas.

    Attributes:
        symbol: Símbolo subyacente (por ejemplo, "BTCUSDT").
        interval: Timeframe (por ejemplo, "1m", "15m", "1h").

    Methods:
        on_candle_close(ohlc): Procesa el cierre de una vela y puede devolver
            una señal de entrada (BUY/SELL) como dict. Si no hay señal, retorna None.
    """

    symbol: str
    interval: str

    def on_candle_close(self, ohlc: dict) -> Optional[dict]:
        """Actualiza el estado con una vela cerrada y retorna señal si aplica.

        Args:
            ohlc: Diccionario con al menos: open, high, low, close, closed_at.

        Returns:
            Un dict de señal o None.
        """
        ...