from dataclasses import dataclass
from typing import Optional, Dict


@dataclass
class Position:
    symbol: str
    side: str  # 'long' | 'short'
    tp: Optional[float] = None
    sl: Optional[float] = None
    meta: Optional[Dict] = None
    open: bool = True
