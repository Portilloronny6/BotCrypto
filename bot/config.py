"""Configuración del bot y mapeos auxiliares.

- INTERVAL_MAP: convierte timeframes humanos ("1m", "1h", "1d", etc.) a códigos de intervalo de Bybit v5.
- Config: dataclass con parámetros del bot leídos de variables de entorno y utilidades auxiliares.
"""

import math
import os
import re
from dataclasses import dataclass, field
from urllib.parse import urlsplit

from bot.constants import DEFAULT_SYMBOLS
from bot.positions import exits
from bot.utils.helpers import DEPENDENCY_PROFILES

# ==========================
#  Mapeos y helpers comunes
# ==========================

# Mapeo de TF humanos a códigos de Bybit v5
INTERVAL_MAP: dict[str, str] = {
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
    raise ValueError("FUTURES_MARGIN_MODE debe ser isolated o cross")


def _setting[T: str | int | float | bool](name: str, default: T, *, secret: bool = False) -> T:
    """Lee el entorno al crear cada Config y nunca imprime credenciales."""

    def read() -> T:
        raw = os.getenv(name)
        if raw is None:
            return default
        raw = raw.strip()
        if not raw and name in {"TG_ADMIN_CHAT_ID", "TG_CHANNEL_ID"}:
            return default
        if isinstance(default, bool):
            if raw.lower() in {"1", "true", "yes", "on"}:
                return type(default)(True)
            if raw.lower() in {"0", "false", "no", "off"}:
                return type(default)(False)
            raise ValueError(f"{name} debe ser 0 o 1")
        try:
            return type(default)(raw)
        except ValueError:
            raise ValueError(f"Valor inválido para {name}") from None

    return field(default_factory=read, repr=not secret)


def _csv(name: str, default: tuple[str, ...]) -> tuple[str, ...]:
    raw = os.getenv(name)
    if raw is None:
        return default
    return tuple(dict.fromkeys(item.strip() for item in raw.split(",") if item.strip()))


@dataclass
class Config:
    """Configuración por instancia. El punto de entrada carga el archivo .env."""

    market: str = _setting("MARKET", "spot")
    tfs_template: tuple[str, ...] = field(
        default_factory=lambda: _csv("TIMEFRAMES", ("1m", "15m", "1h", "4h", "1d", "1w", "1M"))
    )
    symbols: tuple[str, ...] | None = None
    symbols_by_tf: dict[str, list[str]] = field(default_factory=dict)

    telegram_token: str = _setting("TELEGRAM_BOT_TOKEN", "", secret=True)
    use_trades_for_tpsl: bool = _setting("USE_TRADES_FOR_TPSL", False)
    queue_maxsize: int = _setting("QUEUE_MAXSIZE", 200)
    refractory_seconds: int = _setting("REFRACTORY_SECONDS", 300)
    auto_open_positions: bool = _setting("AUTO_OPEN_POSITIONS", False)
    atr_tp_mult: float = _setting("ATR_TP_MULT", 3.0)
    atr_sl_mult: float = _setting("ATR_SL_MULT", 3.0)

    ws_ping_interval: int = _setting("WS_PING_INTERVAL", 20)
    ws_ping_timeout: int = _setting("WS_PING_TIMEOUT", 10)
    bybit_ping_heartbeat: int = _setting("BYBIT_PING_HEARTBEAT", 20)
    warmup_enabled: bool = _setting("WARMUP_ENABLED", True)
    warmup_limit: int = _setting("WARMUP_LIMIT", 200)
    trade_direction: str = _setting("TRADE_DIRECTION", "BUY")

    execute_orders: bool = _setting("EXECUTE_ORDERS", False)
    bybit_api_key: str = _setting("BYBIT_API_KEY", "", secret=True)
    bybit_api_secret: str = _setting("BYBIT_API_SECRET", "", secret=True)
    bybit_testnet: bool = _setting("BYBIT_TESTNET", False)
    order_qty: float = _setting("ORDER_QTY", 0.0)
    order_usd: float = _setting("ORDER_USD", 0.0)
    order_pct: float = _setting("ORDER_PCT", 0.01)
    fake_capital_usdt: float = _setting("FAKE_CAPITAL_USDT", 1000.0)
    use_fake_capital_when_dry: bool = _setting("USE_FAKE_CAPITAL_WHEN_DRY", True)

    futures_leverage: int = _setting("FUTURES_LEVERAGE", 10)
    futures_margin_mode: str = _setting("FUTURES_MARGIN_MODE", "isolated")
    fee_rate_spot: float = _setting("FEE_RATE_SPOT", 0.001)
    fee_rate_linear: float = _setting("FEE_RATE_LINEAR", 0.0006)
    trailing_type: str = _setting("TRAILING_TYPE", "percent")
    trail_pct: float = _setting("TRAIL_PCT", 0.003)
    chandelier_k: float = _setting("CHAND_K", 3.0)
    chandelier_period: int = _setting("CHAND_PERIOD", 14)
    ema55_trail_init_pct: float = _setting("EMA55_TRAIL_INIT_PCT", 0.01)
    ema55_trail_pre_tp1_pct: float = _setting("EMA55_TRAIL_PRE_TP1_PCT", 0.01)
    entry_clamp_pre_tp1_pct: float = _setting("ENTRY_CLAMP_PRE_TP1_PCT", 0.0005)
    be_offset_pct: float = _setting("BE_OFFSET_PCT", 0.002)
    tp1_pct: float = _setting("TP1_PCT", 0.003)
    tp2_pct: float = _setting("TP2_PCT", 0.005)
    tp1_frac: float = _setting("TP1_FRAC", 0.60)
    tp2_frac: float = _setting("TP2_FRAC", 0.20)
    exit_mode: str = _setting("EXIT_MODE", exits.AUTO)
    exit_stop_atr: float = _setting("EXIT_STOP_ATR", 3.0)
    exit_tight_atr: float = _setting("EXIT_TIGHT_ATR", 1.0)
    native_stop_pct: float = _setting("NATIVE_STOP_PCT", 0.0)
    app_env: str = field(default_factory=lambda: os.getenv("BOT_ENV", os.getenv("APP_ENV", os.getenv("ENV", "dev"))))

    dependency_profile: str = _setting("DEPENDENCY_PROFILE", "Light")
    tg_admin_chat_id: int = _setting("TG_ADMIN_CHAT_ID", 0)
    tg_channel_id: int = _setting("TG_CHANNEL_ID", 0)
    tg_mirror_enabled: bool = _setting("TG_MIRROR_ENABLED", False)
    paper_database_url: str = _setting("PAPER_DATABASE_URL", "", secret=True)
    paper_only: bool = _setting("PAPER_ONLY", False)
    paper_bootstrap: bool = _setting("PAPER_BOOTSTRAP", False)
    paper_seed: str = _setting("PAPER_SEED", "", secret=True)
    paper_stale_seconds: int = _setting("PAPER_STALE_SECONDS", 120)
    paper_initial_capital_from: float = _setting("PAPER_INITIAL_CAPITAL_FROM", 0.0)
    web_enabled: bool = _setting("WEB_ENABLED", False)
    web_host: str = _setting("WEB_HOST", "127.0.0.1")
    web_port: int = _setting("WEB_PORT", 8765)
    web_password: str = _setting("WEB_PASSWORD", "", secret=True)
    telegram_webapp_url: str = _setting("TELEGRAM_WEBAPP_URL", "")

    def __post_init__(self) -> None:
        # La instalación de Railway y toda sesión persistente son exclusivamente simuladas.
        if (
            self.paper_only
            or self.paper_database_url
            or os.getenv("RAILWAY_PROJECT_ID")
            or os.getenv("RAILWAY_SERVICE_ID")
        ):
            self.paper_only = True
            self.execute_orders = False
            self.bybit_api_key = self.bybit_api_secret = ""
            self.use_fake_capital_when_dry = True
            self.tg_mirror_enabled = False
        if self.paper_stale_seconds < 30:
            raise ValueError("PAPER_STALE_SECONDS debe ser al menos 30")
        if self.web_enabled:
            if self.web_host not in {"127.0.0.1", "0.0.0.0"}:
                raise ValueError("WEB_HOST debe ser 127.0.0.1 o 0.0.0.0")
            if self.telegram_webapp_url:
                if not self.telegram_token or not self.tg_admin_chat_id:
                    raise ValueError("TELEGRAM_WEBAPP_URL requiere TELEGRAM_BOT_TOKEN y TG_ADMIN_CHAT_ID privado")
                self.telegram_webapp_url = self.telegram_webapp_url.removesuffix("/")
                url = urlsplit(self.telegram_webapp_url)
                if (
                    not re.fullmatch(r"https://[a-zA-Z0-9.-]+(:[0-9]+)?", self.telegram_webapp_url)
                    or not url.hostname
                    or not all(
                        re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
                        for label in url.hostname.split(".")
                    )
                    or url.port == 0
                ):
                    raise ValueError("TELEGRAM_WEBAPP_URL debe ser el origen HTTPS sin rutas ni parámetros")
                self.telegram_webapp_url = f"https://{url.hostname}"
                if url.port and url.port != 443:
                    self.telegram_webapp_url += f":{url.port}"
            if self.web_host != "127.0.0.1" and not self.telegram_webapp_url and not self.web_password:
                raise ValueError("El acceso remoto requiere TELEGRAM_WEBAPP_URL o WEB_PASSWORD y un proxy HTTPS")
            if (
                (self.web_host != "127.0.0.1" or self.telegram_webapp_url)
                and self.web_password
                and len(self.web_password) < 24
            ):
                raise ValueError("Usa una WEB_PASSWORD de al menos 24 caracteres para el acceso remoto")
            if not 1 <= self.web_port <= 65535:
                raise ValueError("WEB_PORT debe estar entre 1 y 65535")
        profiles = {name.lower(): name for name in DEPENDENCY_PROFILES}
        if self.dependency_profile.lower() not in profiles:
            raise ValueError(f"DEPENDENCY_PROFILE debe ser uno de {', '.join(DEPENDENCY_PROFILES)}")
        self.dependency_profile = profiles[self.dependency_profile.lower()]
        self.market = self.market.strip().lower()
        self.trade_direction = self.trade_direction.strip().upper()
        self.futures_margin_mode = _norm_margin_mode(self.futures_margin_mode)
        self.trailing_type = self.trailing_type.lower()
        if self.tg_admin_chat_id < 0:
            raise ValueError("TG_ADMIN_CHAT_ID debe ser 0 o el ID positivo de un chat privado")
        if self.trailing_type not in {"percent", "chandelier"}:
            raise ValueError("TRAILING_TYPE debe ser percent o chandelier")
        self.exit_mode = self.exit_mode.strip().lower()
        if self.exit_mode not in exits.MODES:
            raise ValueError(f"EXIT_MODE debe ser uno de {', '.join(exits.MODES)}")
        if not 0 < self.exit_tight_atr <= self.exit_stop_atr:
            raise ValueError("EXIT_TIGHT_ATR debe ser positivo y no superar EXIT_STOP_ATR")
        if self.market not in {"spot", "linear", "inverse"}:
            raise ValueError("MARKET debe ser spot, linear o inverse")
        if self.trade_direction not in {"BUY", "SELL", "BOTH"}:
            raise ValueError("TRADE_DIRECTION debe ser BUY, SELL o BOTH")
        if self.chandelier_period < 1:
            raise ValueError("CHAND_PERIOD debe ser positivo")
        if self.refractory_seconds < 0:
            raise ValueError("REFRACTORY_SECONDS no puede ser negativo")
        if not 1 <= self.warmup_limit <= 1000:
            raise ValueError("WARMUP_LIMIT debe estar entre 1 y 1000")
        for name in (
            "queue_maxsize",
            "ws_ping_interval",
            "ws_ping_timeout",
            "bybit_ping_heartbeat",
            "futures_leverage",
        ):
            if getattr(self, name) < 1:
                raise ValueError(f"{name.upper()} debe ser positivo")
        for name, value in vars(self).items():
            if isinstance(value, float) and (not math.isfinite(value) or value < 0):
                raise ValueError(f"{name.upper()} debe ser finito y no negativo")
        if self.fee_rate_linear >= 1:
            raise ValueError("FEE_RATE_LINEAR debe ser una fracción inferior a 1")
        if self.native_stop_pct > 0.2:
            raise ValueError("NATIVE_STOP_PCT debe ser una fracción de 0 a 0.2")
        if self.futures_leverage > 125:
            raise ValueError("FUTURES_LEVERAGE no puede superar 125")
        if not 0 <= self.order_pct <= 1:
            raise ValueError("ORDER_PCT debe estar entre 0 y 1")
        if not 0 <= self.tp1_frac <= 1 or not 0 <= self.tp2_frac <= 1 or self.tp1_frac + self.tp2_frac > 1:
            raise ValueError("TP1_FRAC y TP2_FRAC deben ser fracciones cuya suma no supere 1")
        if self.symbols is None:
            defaults = ("BTCUSD", "ETHUSD") if self.market == "inverse" else DEFAULT_SYMBOLS
            self.symbols = _csv("SYMBOLS", defaults)
        source = self.symbols_by_tf or {sym: list(self.tfs_template) for sym in self.symbols}
        self.symbols_by_tf = {}
        for sym, tfs in source.items():
            sym = sym.strip().upper()
            if not re.fullmatch(r"[A-Z0-9_-]+", sym):
                raise ValueError("Símbolo inválido en SYMBOLS")
            if not tfs or any(tf not in INTERVAL_MAP for tf in tfs):
                raise ValueError(f"TIMEFRAMES debe contener intervalos de {', '.join(INTERVAL_MAP)}")
            self.symbols_by_tf[sym] = list(dict.fromkeys(tfs))
        if not self.symbols_by_tf:
            raise ValueError("SYMBOLS requiere al menos un símbolo")
        self.symbols = tuple(self.symbols_by_tf)

    def native_stop_blocker(self) -> str | None:
        """Explica por qué no se coloca el stop de respaldo en Bybit."""
        if not self.native_stop_pct:
            return "NATIVE_STOP_PCT es 0"
        if self.market != "linear":
            return "solo se admite en futuros lineales"
        if not self.execute_orders:
            return "las órdenes están desactivadas"
        if not self.auto_open_positions:
            return "AUTO_OPEN_POSITIONS=0 no registra ningún stop que seguir"
        return None

    def execution_blocker(self) -> str | None:
        """Explica qué falta para iniciar la ejecución privada solicitada."""
        if self.paper_only or self.paper_database_url:
            return "la ejecución está bloqueada en esta simulación"
        if not self.bybit_api_key.strip() or not self.bybit_api_secret.strip():
            return "faltan BYBIT_API_KEY y/o BYBIT_API_SECRET"
        if self.market not in {"spot", "linear"}:
            return "solo se admiten órdenes en spot y linear"
        if self.market == "spot" and self.trade_direction != "BUY":
            return "la ejecución automática spot requiere TRADE_DIRECTION=BUY"
        if self.telegram_token and self.tg_admin_chat_id <= 0:
            return "Telegram con ejecución requiere TG_ADMIN_CHAT_ID de un chat privado"
        return None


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


def is_production_env(app_env: str | None) -> bool:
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
SYMBOL_DISPLAY_MAP: dict[str, str] = {}

# Mapa inverso (minúsculas) para resolver entradas de usuario
DISPLAY_TO_SYMBOL: dict[str, str] = {v.lower(): k for k, v in SYMBOL_DISPLAY_MAP.items()}


def symbol_to_display(sym: str | None) -> str:
    """Devuelve el nombre amigable configurado para un símbolo interno."""
    try:
        s = str(sym or "").upper()
    except Exception:
        s = str(sym)
    return SYMBOL_DISPLAY_MAP.get(s, s)


def normalize_symbol(inp: str | None) -> str:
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
