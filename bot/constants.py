"""Constants shared across bot modules."""

# Symbols monitored/traded by default across the bot. Keeping them here makes it
# easier to update the supported markets in one place.
DEFAULT_SYMBOLS: tuple[str, ...] = (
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
    "KASUSDT",
    "ASTERUSDT",
    "SUIUSDT",
)

DEFAULT_SYMBOLS_SET: frozenset[str] = frozenset(DEFAULT_SYMBOLS)

__all__ = ["DEFAULT_SYMBOLS", "DEFAULT_SYMBOLS_SET"]
