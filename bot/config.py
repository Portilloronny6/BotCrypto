"""Configuración del bot y mapeos auxiliares.

- INTERVAL_MAP: convierte timeframes humanos ("1m", "1h", "1d", etc.) a códigos de intervalo de Bybit v5.
- Config: dataclass con parámetros del bot leídos de variables de entorno.
"""

import os
from dataclasses import dataclass, field
from typing import Dict, List, Optional
from dotenv import load_dotenv

load_dotenv()

# Mapeo de TF humanos a códigos de Bybit v5
INTERVAL_MAP = {
    "1m": "1", "3m": "3", "5m": "5", "15m": "15", "30m": "30",
    "1h": "60", "2h": "120", "4h": "240", "6h": "360", "12h": "720",
    "1d": "D", "1w": "W", "1M": "M",
}

# Helper: determinar si un timeframe es de 1h o superior
# Acepta formatos: "Xm", "Xh", "1d", "1w", "1M"
# Devuelve True para 1h, 2h, 4h, 6h, 12h, 1d, 1w, 1M, y False para minutos.

def is_tf_ge_1h(tf: str) -> bool:
    try:
        s = str(tf or "").strip()
    except Exception:
        return False
    if not s:
        return False
    if s.endswith("m"):
        # Cualquier minuto es < 1h
        return False
    if s.endswith("h"):
        # Horas: permitir si >= 1
        try:
            val = int(s[:-1] or "0")
            return val >= 1
        except Exception:
            return False
    # Días, semanas, meses: siempre >= 1h
    return s.endswith("d") or s.endswith("w") or s.endswith("M")


def _norm_margin_mode(val: str) -> str:
    s = str(val or "").strip().lower()
    if s in ("isolated", "aislado", "aislada", "isolate"):
        return "isolated"
    if s in ("cross", "cruzado", "cruzada", "margen", "margin"):
        return "cross"
    return "isolated"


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
        execute_orders: Si ejecutar órdenes reales en Bybit (0/1).
        bybit_api_key/bybit_api_secret: Credenciales para endpoints privados.
        bybit_testnet: Si usar el entorno de pruebas (0/1).
        order_qty: Cantidad fija (contracts/coin) por orden (si > 0).
        order_usd: Tamaño en USD por orden (si > 0, se convierte a qty con el precio actual).
        order_pct: Porcentaje del capital total a usar por operación (0-1). Por defecto 0.01 (1%).
        futures_leverage: Apalancamiento por defecto para futuros lineales (5/10/20). Por defecto 10.
        fee_rate_spot: Comisión total estimada por lado en SPOT (taker), p. ej. 0.001 = 0.1%.
        fee_rate_linear: Comisión total estimada por lado en FUTURES lineal (taker), p. ej. 0.0006 = 0.06%.
        trailing_type: Tipo de trailing stop ("percent" | "chandelier").
        trail_pct: Porcentaje para trailing de tipo percent (0-1).
        chandelier_k: Multiplicador ATR para Chandelier Exit.
        chandelier_period: Periodo ATR de referencia (para registrar al abrir).
        tp1_pct/tp2_pct: Niveles de TP parcial (0-1) y fracciones tp1_frac/tp2_frac.
    """

    market: str = os.getenv("MARKET", "spot")  # spot|linear|inverse
    symbols_by_tf: Dict[str, List[str]] = field(default_factory=lambda: {
        "BTCUSDT": ["1m", "15m", "1h", "4h", "1d", "1w", "1M"],
        "ETHUSDT": ["1m", "15m", "1h", "4h", "1d", "1w", "1M"],
        "BNBUSDT": ["1m", "15m", "1h", "4h", "1d", "1w", "1M"],
        "XAUTUSDT": ["1m", "15m", "1h", "4h", "1d", "1w", "1M"],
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
    ws_ping_timeout: int = 10
    bybit_ping_heartbeat: int = 20
    warmup_enabled: bool = os.getenv("WARMUP_ENABLED", "1") == "1"
    warmup_limit: int = int(os.getenv("WARMUP_LIMIT", 200))
    trade_direction: str = os.getenv("TRADE_DIRECTION", "BUY").upper()

    # Ejecución real
    execute_orders: bool = os.getenv("EXECUTE_ORDERS", "0") == "1"
    bybit_api_key: str = os.getenv("BYBIT_API_KEY", "")
    bybit_api_secret: str = os.getenv("BYBIT_API_SECRET", "")
    bybit_testnet: bool = os.getenv("BYBIT_TESTNET", "0") == "1"
    order_qty: float = float(os.getenv("ORDER_QTY", 0))
    order_usd: float = float(os.getenv("ORDER_USD", 0))
    # Nuevo: porcentaje del capital a usar por operación (0-1)
    order_pct: float = float(os.getenv("ORDER_PCT", 0.01))
    # Nuevo: apalancamiento por defecto para futuros lineales
    futures_leverage: int = int(os.getenv("FUTURES_LEVERAGE", 10))
    # Modo de margen para futuros lineales: "isolated" | "cross"
    futures_margin_mode: str = _norm_margin_mode(os.getenv("FUTURES_MARGIN_MODE", "isolated"))
    # Tasas estimadas de comisión (taker) para cálculo de PnL neto
    fee_rate_spot: float = float(os.getenv("FEE_RATE_SPOT", 0.001))
    fee_rate_linear: float = float(os.getenv("FEE_RATE_LINEAR", 0.0006))

    # Trailing y TPs parciales
    trailing_type: str = os.getenv("TRAILING_TYPE", "percent").lower()
    trail_pct: float = float(os.getenv("TRAIL_PCT", 0.015))  # 1.5% por defecto
    chandelier_k: float = float(os.getenv("CHAND_K", 3.0))
    chandelier_period: int = int(os.getenv("CHAND_PERIOD", 14))
    tp1_pct: float = float(os.getenv("TP1_PCT", 0.02))
    tp2_pct: float = float(os.getenv("TP2_PCT", 0.05))
    tp1_frac: float = float(os.getenv("TP1_FRAC", 0.5))
    tp2_frac: float = float(os.getenv("TP2_FRAC", 0.25))

    # Entorno de ejecución (para restricciones en Producción)
    app_env: str = os.getenv("BOT_ENV", os.getenv("APP_ENV", os.getenv("ENV", "dev")))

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


# Determinar si el entorno actual es Producción
# Se considera producción si BOT_ENV/APP_ENV/ENV ∈ {prod, production, live, release}

def is_production_env(app_env: Optional[str]) -> bool:
    try:
        s = str(app_env or "").strip().lower()
    except Exception:
        return False
    return s in {"prod", "production", "live", "release"}

"""Configuración del bot y mapeos auxiliares.

- INTERVAL_MAP: convierte timeframes humanos ("1m", "1h", "1d", etc.) a códigos de intervalo de Bybit v5.
- Config: dataclass con parámetros del bot leídos de variables de entorno.
"""

import os
from dataclasses import dataclass, field
from typing import Dict, List, Optional
from dotenv import load_dotenv

load_dotenv()

# Mapeo de TF humanos a códigos de Bybit v5
INTERVAL_MAP = {
    "1m": "1", "3m": "3", "5m": "5", "15m": "15", "30m": "30",
    "1h": "60", "2h": "120", "4h": "240", "6h": "360", "12h": "720",
    "1d": "D", "1w": "W", "1M": "M",
}

# Helper: determinar si un timeframe es de 1h o superior
# Acepta formatos: "Xm", "Xh", "1d", "1w", "1M"
# Devuelve True para 1h, 2h, 4h, 6h, 12h, 1d, 1w, 1M, y False para minutos.

def is_tf_ge_1h(tf: str) -> bool:
    try:
        s = str(tf or "").strip()
    except Exception:
        return False
    if not s:
        return False
    if s.endswith("m"):
        # Cualquier minuto es < 1h
        return False
    if s.endswith("h"):
        # Horas: permitir si >= 1
        try:
            val = int(s[:-1] or "0")
            return val >= 1
        except Exception:
            return False
    # Días, semanas, meses: siempre >= 1h
    return s.endswith("d") or s.endswith("w") or s.endswith("M")


def _norm_margin_mode(val: str) -> str:
    s = str(val or "").strip().lower()
    if s in ("isolated", "aislado", "aislada", "isolate"):
        return "isolated"
    if s in ("cross", "cruzado", "cruzada", "margen", "margin"):
        return "cross"
    return "isolated"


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
        execute_orders: Si ejecutar órdenes reales en Bybit (0/1).
        bybit_api_key/bybit_api_secret: Credenciales para endpoints privados.
        bybit_testnet: Si usar el entorno de pruebas (0/1).
        order_qty: Cantidad fija (contracts/coin) por orden (si > 0).
        order_usd: Tamaño en USD por orden (si > 0, se convierte a qty con el precio actual).
        order_pct: Porcentaje del capital total a usar por operación (0-1). Por defecto 0.01 (1%).
        futures_leverage: Apalancamiento por defecto para futuros lineales (5/10/20). Por defecto 10.
        fee_rate_spot: Comisión total estimada por lado en SPOT (taker), p. ej. 0.001 = 0.1%.
        fee_rate_linear: Comisión total estimada por lado en FUTURES lineal (taker), p. ej. 0.0006 = 0.06%.
        trailing_type: Tipo de trailing stop ("percent" | "chandelier").
        trail_pct: Porcentaje para trailing de tipo percent (0-1).
        chandelier_k: Multiplicador ATR para Chandelier Exit.
        chandelier_period: Periodo ATR de referencia (para registrar al abrir).
        tp1_pct/tp2_pct: Niveles de TP parcial (0-1) y fracciones tp1_frac/tp2_frac.
    """

    market: str = os.getenv("MARKET", "spot")  # spot|linear|inverse
    symbols_by_tf: Dict[str, List[str]] = field(default_factory=lambda: {
        "BTCUSDT": ["1m", "15m", "1h", "4h", "1d", "1w", "1M"],
        "ETHUSDT": ["1m", "15m", "1h", "4h", "1d", "1w", "1M"],
        "BNBUSDT": ["1m", "15m", "1h", "4h", "1d", "1w", "1M"],
        "XAUTUSDT": ["1m", "15m", "1h", "4h", "1d", "1w", "1M"],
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
    ws_ping_timeout: int = 10
    bybit_ping_heartbeat: int = 20
    warmup_enabled: bool = os.getenv("WARMUP_ENABLED", "1") == "1"
    warmup_limit: int = int(os.getenv("WARMUP_LIMIT", 200))
    trade_direction: str = os.getenv("TRADE_DIRECTION", "BUY").upper()

    # Ejecución real
    execute_orders: bool = os.getenv("EXECUTE_ORDERS", "0") == "1"
    bybit_api_key: str = os.getenv("BYBIT_API_KEY", "")
    bybit_api_secret: str = os.getenv("BYBIT_API_SECRET", "")
    bybit_testnet: bool = os.getenv("BYBIT_TESTNET", "0") == "1"
    order_qty: float = float(os.getenv("ORDER_QTY", 0))
    order_usd: float = float(os.getenv("ORDER_USD", 0))
    # Nuevo: porcentaje del capital a usar por operación (0-1)
    order_pct: float = float(os.getenv("ORDER_PCT", 0.01))
    # Nuevo: apalancamiento por defecto para futuros lineales
    futures_leverage: int = int(os.getenv("FUTURES_LEVERAGE", 10))
    # Modo de margen para futuros lineales: "isolated" | "cross"
    futures_margin_mode: str = _norm_margin_mode(os.getenv("FUTURES_MARGIN_MODE", "isolated"))
    # Tasas estimadas de comisión (taker) para cálculo de PnL neto
    fee_rate_spot: float = float(os.getenv("FEE_RATE_SPOT", 0.001))
    fee_rate_linear: float = float(os.getenv("FEE_RATE_LINEAR", 0.0006))

    # Trailing y TPs parciales
    trailing_type: str = os.getenv("TRAILING_TYPE", "percent").lower()
    trail_pct: float = float(os.getenv("TRAIL_PCT", 0.015))  # 1.5% por defecto
    chandelier_k: float = float(os.getenv("CHAND_K", 3.0))
    chandelier_period: int = int(os.getenv("CHAND_PERIOD", 14))
    tp1_pct: float = float(os.getenv("TP1_PCT", 0.02))
    tp2_pct: float = float(os.getenv("TP2_PCT", 0.05))
    tp1_frac: float = float(os.getenv("TP1_FRAC", 0.5))
    tp2_frac: float = float(os.getenv("TP2_FRAC", 0.25))

    # Entorno de ejecución (para restricciones en Producción)
    app_env: str = os.getenv("BOT_ENV", os.getenv("APP_ENV", os.getenv("ENV", "dev")))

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


# Determinar si el entorno actual es Producción
# Se considera producción si BOT_ENV/APP_ENV/ENV ∈ {prod, production, live, release}

def is_production_env(app_env: Optional[str]) -> bool:
    try:
        s = str(app_env or "").strip().lower()
    except Exception:
        return False
    return s in {"prod", "production", "live", "release"}

# === Alias y helpers de símbolos para presentación ===
# Mapea símbolos internos a nombres amigables para UI
SYMBOL_DISPLAY_MAP: Dict[str, str] = {
    "XAUTUSDT": "Oro",
}
# Mapa inverso (minúsculas) para resolver entradas de usuario si fuese necesario
DISPLAY_TO_SYMBOL: Dict[str, str] = {v.lower(): k for k, v in SYMBOL_DISPLAY_MAP.items()}

def symbol_to_display(sym: Optional[str]) -> str:
    try:
        s = str(sym or "").upper()
    except Exception:
        s = str(sym)
    return SYMBOL_DISPLAY_MAP.get(s, s)


def normalize_symbol(inp: Optional[str]) -> str:
    """Convierte entradas de usuario a símbolo interno (p.ej., 'oro' -> 'XAUTUSDT').
    Si no se reconoce, devuelve el upper() de la cadena original.
    """
    try:
        s = str(inp or "").strip()
        if not s:
            return s
    except Exception:
        return str(inp)
    return DISPLAY_TO_SYMBOL.get(s.lower(), s.upper())
