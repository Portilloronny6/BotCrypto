def _fmt_num(x):
    try:
        xf = float(x)
        ax = abs(xf)
        if ax < 10:
            dec = 4
        elif ax < 100:
            dec = 3
        else:
            dec = 2
        return ("{:." + str(dec) + "f}").format(xf)
    except Exception:
        return str(x)


def adx_trend_char(adx_pos_slope: bool, adx_neg_slope: bool) -> str:
    """Mapea las pendientes del ADX a un carácter de tendencia.

    '+' si la pendiente reciente es positiva; '-' si negativa; '≈' si neutra.
    """
    return "+" if adx_pos_slope else ("-" if adx_neg_slope else "≈")


def price_section(price: float, ema10: float, ema55: float) -> str:
    """Devuelve la sección del precio respecto a las EMAs.

    Returns:
        'ARRIBA' si price > ema10 y price > ema55;
        'DEBAJO' si price < ema10 y price < ema55;
        'ENTRE' en cualquier otro caso.
    """
    if price > ema10 and price > ema55:
        return "ARRIBA"
    if price < ema10 and price < ema55:
        return "DEBAJO"
    return "ENTRE"


def normalize_ts_ms(ts: float | int | None) -> int | None:
    """Normaliza un timestamp a milisegundos si viene en segundos.

    Args:
        ts: Timestamp en segundos o milisegundos.

    Returns:
        Timestamp en milisegundos o None.
    """
    if ts is None:
        return None
    try:
        t = int(ts)
    except Exception:
        return None
    # Si es claramente en segundos (< 10^10), multiplícalo
    return t * 1000 if t < 10_000_000_000 else t


# --- Helpers añadidos para reutilización en app.py y telegram.py ---
import time
from typing import Optional, Dict, Any


def adx_trend_arrow(trend: str) -> str:
    """Mapea un carácter de tendencia ADX a una flecha usada en UI.

    '+' → ' ↗', '-' → ' ↘', '≈' → ' ➖', otro → '' (cadena vacía).
    Conserva el espacio inicial para pegado directo tras el valor.
    """
    try:
        t = str(trend)
    except Exception:
        t = ''
    if t == '+':
        return ' ↗'
    if t == '-':
        return ' ↘'
    if t == '≈':
        return ' ➖'
    return ''


def ts_to_str(ts: Optional[int]) -> Optional[str]:
    """Convierte timestamp (s o ms) a string 'YYYY-MM-DD HH:MM' en hora local.

    Retorna None si no es convertible.
    """
    if ts is None:
        return None
    try:
        t = int(ts)
        if t > 10_000_000_000:  # ms → s
            t //= 1000
        return time.strftime('%Y-%m-%d %H:%M', time.localtime(t))
    except Exception:
        return None


def fmt_duration(sec: Optional[int]) -> Optional[str]:
    """Formatea una duración en segundos como 'Xd Yh Zm' / 'Yh Zm' / 'Zm'."""
    try:
        s = int(sec)
        if s < 0:
            s = 0
        m, s = divmod(s, 60)
        h, m = divmod(m, 60)
        d, h = divmod(h, 24)
        if d > 0:
            return f"{d}d {h}h {m}m"
        if h > 0:
            return f"{h}h {m}m"
        return f"{m}m"
    except Exception:
        return None


def fmt_ws_status(d: Dict[str, Any]) -> str:
    """Formatea un dict de estado WS a una cadena compacta.

    Replica el formato usado en App.get_ws_statuses_text().
    """
    if not isinstance(d, dict):
        return '{}'
    parts: list[str] = []
    try:
        conn = '✅' if d.get('connected') else '❌'
        healthy = d.get('healthy')
        hl = '🟢' if healthy else ('🟡' if healthy is None else '🔴')
        rc = d.get('reconnects')
        lm = d.get('last_message_ago')
        lp = d.get('last_pong_ago')
        parts.append(f"conn={conn}")
        if healthy is not None:
            parts.append(f"health={hl}")
        if rc is not None:
            parts.append(f"recon={rc}")
        if lm is not None:
            parts.append(f"msg_ago={lm}s")
        if lp is not None:
            parts.append(f"pong_ago={lp}s")
    except Exception:
        pass
    return ' '.join(parts) if parts else '{}'


# Perfiles de dependencias MTF (solo perfiles; no hay dependencias legacy)

# Perfil ligero: 15m depende de 1h y 4h
PROFILE_LIGHT = {
    '15m': ['1h', '4h'],
}

# Perfil intradía: validaciones más estrictas con 12h y 1d
PROFILE_INTRADAY = {
    '15m': ['1h', '4h', '12h'],
    '1h': ['4h', '12h', '1d'],
}

# Perfil swing: entradas en 4h validadas por 12h y 1d; 1d por 1w
PROFILE_SWING = {
    '4h': ['12h', '1d'],
    '1d': ['1w'],
}

PROFILE_TEST = {
    '1m': []
}

# Catálogo de perfiles
DEPENDENCY_PROFILES = {
    'light': PROFILE_LIGHT,
    'intraday': PROFILE_INTRADAY,
    'swing': PROFILE_SWING,
    'test': PROFILE_TEST,
}
