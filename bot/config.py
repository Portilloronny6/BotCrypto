"""Configuración del bot y mapeos auxiliares.

- INTERVAL_MAP: convierte timeframes humanos ("1m", "1h", "1d", etc.) a códigos de intervalo de Bybit v5.
- Config: dataclass con parámetros del bot leídos de variables de entorno.
"""

import os
from dataclasses import dataclass, field
from typing import Dict, List
from dotenv import load_dotenv

load_dotenv()

INTERVAL_MAP = {
    "1m": "1", "3m": "3", "5m": "5", "15m": "15", "30m": "30",
    "1h": "60", "2h": "120", "4h": "240", "6h": "360", "12h": "720",
    "1d": "D", "1w": "W", "1M": "M",
}


@dataclass
class Config:
    """Parámetros de ejecución del bot.

    Attributes:
        market: Tipo de mercado en Bybit ("spot" | "linear" | "inverse").
        symbols_by_tf: Símbolos y sus timeframes a monitorear.
        telegram_token: Token del bot de Telegram (vacío para usar consola).
        use_trades_for_tpsl: Si usar stream de trades para evaluar TP/SL.
        queue_maxsize: Tamaño máximo de cada cola de klines.
        refractory_seconds: Tiempo de enfriamiento entre señales por símbolo/TF.
        auto_open_positions: Si auto-registra posiciones al recibir señales.
        atr_tp_mult: Multiplicador ATR para TP (si se usa auto_open).
        atr_sl_mult: Multiplicador ATR para SL (si se usa auto_open).
        ws_ping_interval: Intervalo de ping para WS.
        ws_ping_timeout: Timeout de ping para WS.
        bybit_ping_heartbeat: Heartbeat deseado para Bybit (referencial).
        trade_direction: Modo de operación ("BUY", "SELL" o "BOTH").
    """

    market: str = os.getenv("MARKET", "spot")  # spot|linear|inverse
    symbols_by_tf: Dict[str, List[str]] = field(default_factory=lambda: {
        "BTCUSDT": ["1m", "15m", "1h", "4h", "1d", "1w", "1M"],
        "ETHUSDT": ["1m", "15m", "1h", "4h", "1d", "1w", "1M"],
        "BNBUSDT": ["1m", "15m", "1h", "4h", "1d", "1w", "1M"],
        "THETAUSDT": ["1m", "15m", "1h", "4h", "1d", "1w", "1M"],
        "SOLUSDT": ["1m", "15m", "1h", "4h", "1d", "1w", "1M"],
        "XRPUSDT": ["1m", "15m", "1h", "4h", "1d", "1w", "1M"],
    })
    telegram_token: str = os.environ.get("TELEGRAM_BOT_TOKEN", "")
    use_trades_for_tpsl: bool = os.getenv("USE_TRADES_FOR_TPSL", "0") == "1"
    queue_maxsize: int = int(os.getenv("QUEUE_MAXSIZE", 200))
    refractory_seconds: int = int(os.getenv("REFRACTORY_SECONDS", 300))

    # Auto registrar posiciones a partir de señales (0/1)
    auto_open_positions: bool = os.getenv("AUTO_OPEN_POSITIONS", "0") == "1"
    atr_tp_mult: float = float(os.getenv("ATR_TP_MULT", 3))
    atr_sl_mult: float = float(os.getenv("ATR_SL_MULT", 3))

    ws_ping_interval: int = 20
    ws_ping_timeout: int = 20
    bybit_ping_heartbeat: int = 20
    warmup_enabled: bool = os.getenv("WARMUP_ENABLED", "1") == "1"
    warmup_limit: int = int(os.getenv("WARMUP_LIMIT", 200))
    trade_direction: str = os.getenv("TRADE_DIRECTION", "BOTH").upper()

# Avisos y disclaimers comunes
# Para mensajes HTML (Telegram)
MARKET_CONDITION_DISCLAIMER_HTML = (
    "<i>⚠️ Aviso:</i> Utilice este análisis como referencia informativa; no como señal de trading. "
    "Sustente siempre sus decisiones con su propio análisis y estrategia."
)
# Para mensajes de texto plano (Consola u otros)
MARKET_CONDITION_DISCLAIMER_TEXT = (
    "⚠️ Aviso: Utilice este análisis como referencia informativa; no como señal de trading. "
    "Sustente siempre sus decisiones con su propio análisis y estrategia."
)
