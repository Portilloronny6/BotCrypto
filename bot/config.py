"""Configuración del bot y mapeos auxiliares.

- INTERVAL_MAP: convierte timeframes humanos ("1m", "1h", "1d", etc.) a códigos de intervalo de Bybit v5.
- Config: dataclass con parámetros del bot leídos de variables de entorno y utilidades auxiliares.
"""

import os
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from dotenv import load_dotenv

from bot.constants import DEFAULT_SYMBOLS

load_dotenv()

# ==========================
#  Mapeos y helpers comunes
# ==========================

# Mapeo de TF humanos a códigos de Bybit v5
INTERVAL_MAP: Dict[str, str] = {
    "1m": "1",
    "3m": "3",
    "5m": "5",
    "15m": "15",
    "30m": "30",
    "1h": "60",
    "2h": "120",
    "4h": "240",
    "6h": "360",
    "12h": "720",
    "1d": "D",
    "1w": "W",
    "1M": "M",
}


def is_tf_ge_1h(tf: str) -> bool:
    """Devuelve True si el timeframe es >= 1h.

    Acepta: "Xm", "Xh", "1d", "1w", "1M".
    """
    try:
        s = str(tf or "").strip()
    except Exception:
        return False
    if not s:
        return False
    if s.endswith("m"):
        return False  # cualquier minuto es < 1h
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
    """Normaliza el modo de margen a {"isolated", "cross"}."""
    s = str(val or "").strip().lower()
    if s in ("isolated", "aislado", "aislada", "isolate"):
        return "isolated"
    if s in ("cross", "cruzado", "cruzada", "margen", "margin"):
        return "cross"
    return "isolated"


# ==========================
#  Configuración principal
# ==========================

@dataclass
class Config:
    """Parámetros de ejecución del bot.

    Attributes:
        market: Tipo de mercado en Bybit ("spot" | "linear" | "inverse").
        tfs_template: Plantilla de timeframes por defecto.
        symbols: Símbolos a monitorear; se combinan con `tfs_template` si no se pasa `symbols_by_tf`.
        symbols_by_tf: Mapa símbolo -> lista de TF a monitorear.
        telegram_token: Token del bot de Telegram (vacío para usar consola).
        use_trades_for_tpsl: Si usar stream de trades para evaluar TP/SL.
        queue_maxsize: Tamaño máximo de cada cola de klines.
        refractory_seconds: Tiempo de enfriamiento entre señales por símbolo/TF.
        auto_open_positions: Si auto-registra posiciones al recibir señales.
        atr_tp_mult / atr_sl_mult: Multiplicadores ATR para TP/SL.
        ws_ping_interval / ws_ping_timeout / bybit_ping_heartbeat: Parámetros WS.
        trade_direction: Modo de operación ("BUY", "SELL" o "BOTH").
        execute_orders: Si ejecutar órdenes reales en Bybit (0/1).
        bybit_api_key / bybit_api_secret: Credenciales para endpoints privados.
        bybit_testnet: Si usar el entorno de pruebas (0/1).
        order_qty / order_usd / order_pct: Tamaño de órdenes.
        futures_leverage / futures_margin_mode: Parámetros por defecto de futuros lineales.
        fee_rate_spot / fee_rate_linear: Tasas estimadas (taker) para PnL neto.
        trailing_type / trail_pct / chandelier_k / chandelier_period: Trailing/Chandelier.
        tp1_pct / tp2_pct / tp1_frac / tp2_frac: TP parciales.
        app_env: Entorno de ejecución (dev/stage/prod...).
    """

    market: str = os.getenv("MARKET", "spot")  # spot|linear|inverse

    # Plantillas base
    tfs_template: Tuple[str, ...] = ("1m", "15m", "1h", "4h", "1d", "1w", "1M")
    symbols: Tuple[str, ...] = DEFAULT_SYMBOLS

    # Se puede inyectar manualmente; si viene vacío, se genera desde `symbols` + `tfs_template`.
    symbols_by_tf: Dict[str, List[str]] = field(default_factory=dict)

    # Tokens / flags
    telegram_token: str = os.environ.get("TELEGRAM_BOT_TOKEN", "")
    use_trades_for_tpsl: bool = os.getenv("USE_TRADES_FOR_TPSL", "0") == "1"
    queue_maxsize: int = int(os.getenv("QUEUE_MAXSIZE", 200))
    refractory_seconds: int = int(os.getenv("REFRACTORY_SECONDS", 300))

    # Señales / gestión
    auto_open_positions: bool = os.getenv("AUTO_OPEN_POSITIONS", "0") == "1"
    atr_tp_mult: float = float(os.getenv("ATR_TP_MULT", 3))
    atr_sl_mult: float = float(os.getenv("ATR_SL_MULT", 3))

    # WebSocket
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

    # Tamaño de órdenes
    order_qty: float = float(os.getenv("ORDER_QTY", 0))
    order_usd: float = float(os.getenv("ORDER_USD", 0))
    order_pct: float = float(os.getenv("ORDER_PCT", 0.01))  # 1% por defecto

    # Capital ficticio para modo dry-run (backtesting en tiempo real)
    # Se usa SOLO cuando execute_orders=False y use_fake_capital_when_dry=True
    fake_capital_usdt: float = float(os.getenv("FAKE_CAPITAL_USDT", 1005.29))
    use_fake_capital_when_dry: bool = os.getenv("USE_FAKE_CAPITAL_WHEN_DRY", "1") == "1"

    # Futuros lineales
    futures_leverage: int = int(os.getenv("FUTURES_LEVERAGE", 10))
    # Modo de margen para futuros lineales: "isolated" | "cross"
    futures_margin_mode: str = _norm_margin_mode(os.getenv("FUTURES_MARGIN_MODE", "isolated"))

    # Tasas estimadas (taker)
    fee_rate_spot: float = float(os.getenv("FEE_RATE_SPOT", 0.001))
    fee_rate_linear: float = float(os.getenv("FEE_RATE_LINEAR", 0.0006))

    # Trailing / Chandelier
    trailing_type: str = os.getenv("TRAILING_TYPE", "percent").lower()
    trail_pct: float = float(os.getenv("TRAIL_PCT", 0.003))  # 1.5% por defecto
    chandelier_k: float = float(os.getenv("CHAND_K", 3.0))
    chandelier_period: int = int(os.getenv("CHAND_PERIOD", 14))

    # Offsets TSL/BE basados en EMA55 y entrada (configurables)
    ema55_trail_init_pct: float = float(os.getenv("EMA55_TRAIL_INIT_PCT", 0.01))  # 1.5%
    ema55_trail_pre_tp1_pct: float = float(os.getenv("EMA55_TRAIL_PRE_TP1_PCT", 0.01))  # 0.5%
    entry_clamp_pre_tp1_pct: float = float(os.getenv("ENTRY_CLAMP_PRE_TP1_PCT", 0.0005))  # 0.05%
    be_offset_pct: float = float(os.getenv("BE_OFFSET_PCT", 0.002))  # 0.2%

    # TP parciales
    tp1_pct: float = float(os.getenv("TP1_PCT", 0.003))
    tp2_pct: float = float(os.getenv("TP2_PCT", 0.005))
    tp1_frac: float = float(os.getenv("TP1_FRAC", 0.80))
    tp2_frac: float = float(os.getenv("TP2_FRAC", 0.10))

    # Entorno
    app_env: str = os.getenv("BOT_ENV", os.getenv("APP_ENV", os.getenv("ENV", "dev")))

    def __post_init__(self) -> None:
        """Autogenera `symbols_by_tf` si no se proporciona."""
        if not self.symbols_by_tf:
            tfs = list(self.tfs_template)
            self.symbols_by_tf = {sym: tfs[:] for sym in self.symbols}


# ==========================
#  Avisos / disclaimers
# ==========================

MARKET_CONDITION_DISCLAIMER_HTML = (
    "<i>⚠️ Aviso:</i> Utilice este análisis como referencia informativa; no como señal de trading. "
    "Sustente siempre sus decisiones con su propio análisis y estrategia."
)

MARKET_CONDITION_DISCLAIMER_TEXT = (
    "⚠️ Aviso: Utilice este análisis como referencia informativa; no como señal de trading. "
    "Sustente siempre sus decisiones con su propio análisis y estrategia."
)


# ==========================
#  Utilidades de entorno
# ==========================

def is_production_env(app_env: Optional[str]) -> bool:
    """Devuelve True si `app_env` indica un entorno de producción."""
    try:
        s = str(app_env or "").strip().lower()
    except Exception:
        return False
    return s in {"prod", "production", "live", "release"}


# ==========================
#  Alias y helpers de símbolos
# ==========================

# Mapea símbolos internos a nombres amigables para UI
SYMBOL_DISPLAY_MAP: Dict[str, str] = {}

# Mapa inverso (minúsculas) para resolver entradas de usuario
DISPLAY_TO_SYMBOL: Dict[str, str] = {v.lower(): k for k, v in SYMBOL_DISPLAY_MAP.items()}


def symbol_to_display(sym: Optional[str]) -> str:
    """Devuelve el nombre amigable configurado para un símbolo interno."""
    try:
        s = str(sym or "").upper()
    except Exception:
        s = str(sym)
    return SYMBOL_DISPLAY_MAP.get(s, s)


def normalize_symbol(inp: Optional[str]) -> str:
    """Convierte entradas de usuario a símbolo interno si existe un alias definido.
    Si no se reconoce, devuelve el upper() de la cadena original.
    """
    try:
        s = str(inp or "").strip()
        if not s:
            return s
    except Exception:
        return str(inp)
    return DISPLAY_TO_SYMBOL.get(s.lower(), s.upper())
