from typing import Optional, Protocol

class Strategy(Protocol):
    symbol: str
    interval: str
    def on_candle_close(self, ohlc: dict) -> Optional[dict]:
        ...