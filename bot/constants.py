"""Constants shared across bot modules."""

from typing import FrozenSet, Tuple

# Symbols monitored/traded by default across the bot. Keeping them here makes it
# easier to update the supported markets in one place.
DEFAULT_SYMBOLS: Tuple[str, ...] = (
    "BTCUSDT",
    "ETHUSDT",
    "XRPUSDT",
    "BNBUSDT",
    "LINKUSDT",
    "SOLUSDT",
    "DOGEUSDT",
    "ADAUSDT",
    "HYPEUSDT",
    "AVAXUSDT",
    "LTCUSDT",
    "HBARUSDT",
    "AAVEUSDT",
    "MNTUSDT",
    "TONUSDT",
    "KASUSDT",
    "ASTERUSDT",
    "SUIUSDT"
)

DEFAULT_SYMBOLS_SET: FrozenSet[str] = frozenset(DEFAULT_SYMBOLS)

__all__ = ["DEFAULT_SYMBOLS", "DEFAULT_SYMBOLS_SET"]
