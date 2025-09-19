from decimal import Decimal, ROUND_DOWN, ROUND_UP, InvalidOperation


def _fmt_num(x):
    """Formatea números pequeños con la precisión adecuada para mensajes.

    Args:
        x: Valor numérico o convertible a número que se desea mostrar.

    Returns:
        Cadena con el número redondeado a 4, 3 o 2 decimales según su magnitud.
    """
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


def round_to_tick(value: float | str | Decimal, tick_size: float | str | Decimal, mode: str = "nearest") -> float:
    """Redondea un precio al tick_size indicado.

    Args:
        value: Precio a redondear.
        tick_size: Paso de precio (tick) del símbolo.
        mode: 'nearest' (por defecto), 'down' o 'up'.
    Returns:
        float redondeado al tick.
    Nota:
        Usa Decimal para evitar errores binarios; convierte a float al final.
    """
    try:
        v = Decimal(str(value))
        step = Decimal(str(tick_size))
        if step <= 0:
            return float(v)
        q = (v / step)
        if mode == 'down':
            q = q.to_integral_value(rounding=ROUND_DOWN)
        elif mode == 'up':
            q = q.to_integral_value(rounding=ROUND_UP)
        else:  # nearest
            q = q.to_integral_value()  # bankers rounding; suficiente para presentación
        return float(q * step)
    except (InvalidOperation, Exception):
        try:
            return float(value)
        except Exception:
            return value  # type: ignore


def count_decimals_from_str(x: str | float | Decimal) -> int:
    """Cuenta decimales de un número representado como string (útil para tick_size).
    Si se pasa float, lo convierte a str() primero.
    """
    try:
        s = str(x)
        if 'e' in s or 'E' in s:
            # normalizar notación científica
            d = Decimal(s).normalize()
            s = format(d, 'f')
        if '.' in s:
            return len(s.split('.')[1].rstrip('0'))
        return 0
    except Exception:
        return 0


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
    arrow_map = {
        '+': ' ↗',
        '-': ' ↘',
        '≈': ' ➖',
    }
    return arrow_map.get(t, '')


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
    '1h': ['4h', '12h'],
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
    'Light': PROFILE_LIGHT,
    'Intraday': PROFILE_INTRADAY,
    'Swing': PROFILE_SWING,
    'Pruebas (no usar)': PROFILE_TEST,
}

# Etiquetas con íconos para mostrar en UI (no cambiar claves internas)
DEPENDENCY_PROFILE_DISPLAY = {
    'Light': '💡 Light',
    'Intraday': '⚡️ Intraday',
    'Swing': '🕰️ Swing',
    'Pruebas (no usar)': '🧪 Pruebas (no usar)',
}
