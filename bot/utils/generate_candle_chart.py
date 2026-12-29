"""Utilidad para generar gráficos de velas con indicadores.

Produce un PNG con:
- Panel principal: velas OHLC + EMA(10) y EMA(55), anotaciones de entrada/salida
- Panel secundario: ADX(14) y oscilador LazyBear coloreado por pendiente

Acepta tanto rutas de archivo como buffers en memoria para Telegram.
"""

import math
import os
import time
from io import BytesIO

from bot.config import INTERVAL_MAP
from bot.indicators.adx import ADXState
from bot.indicators.ema import EMAState
from bot.indicators.lazybear import LazyBearState
from bot.rest.bybit_rest import fetch_ohlcv
from bot.utils.helpers import _fmt_num, normalize_ts_ms

Color = {
    "bg": "#0b1116",
    "grid": "#23313e",
    "up": "#4CAF50",
    "down": "#F44336",
    "ema10": "#00BCD4",
    "ema55": "#FFC107",
    # Color destacado para Entrada/Salida
    "open": "#04ff00",
    "close": "#f70718",
    # LazyBear four tones (brighter, cleaner)
    "lb_green_light": "#00D66B",  # positive & rising
    "lb_green_dark": "#06500B",  # positive & falling
    "lb_red_light": "#FF1010",  # negative & falling (more negative)
    "lb_red_dark": "#6C0000",  # negative & rising (toward zero)
    "adx": "#9FA8DA",
    "title": "#dfe6ee",
    "ticks": "#9fb3c8",
}


def _build_series(candles: list[dict]) -> tuple[list, list, list, list, list]:
    """Convierte una lista de velas dict a series separadas (t, o, h, lows, c).

    Args:
        candles: Lista de dicts con llaves open/high/low/close y start/closed_at.

    Returns:
        Tupla de listas (timestamps_ms, open, high, low, close).
    """
    t = [int(x.get("closed_at") or x.get("start") or 0) for x in candles]
    o = [float(x["open"]) for x in candles]
    h = [float(x["high"]) for x in candles]
    lows = [float(x["low"]) for x in candles]
    c = [float(x["close"]) for x in candles]
    return t, o, h, lows, c


def _compute_indicators(h: list, lows: list, c: list):
    """Calcula series de EMA10, EMA55, ADX y LazyBear para listas OHLC.

    Args:
        h: Lista de máximos.
        lows: Lista de mínimos.
        c: Lista de cierres.

    Returns:
        Tupla de listas (ema10, ema55, adx, lazybear).
    """
    ema10 = EMAState(period=10)
    ema55 = EMAState(period=55)
    adx = ADXState(period=14)
    lb = LazyBearState()
    ema10_s, ema55_s, adx_s, lb_s = [], [], [], []
    for i in range(len(c)):
        e10 = ema10.update(c[i])
        e55 = ema55.update(c[i])
        a = adx.update(h[i], lows[i], c[i])
        b = lb.update(h[i], lows[i], c[i])
        ema10_s.append(e10 if e10 is not None else float("nan"))
        ema55_s.append(e55 if e55 is not None else float("nan"))
        adx_s.append(a if a is not None else 0.0)
        lb_s.append(b if b is not None else 0.0)
    return ema10_s, ema55_s, adx_s, lb_s


def _draw_candles(ax, t, o, h, lows, c):
    """Dibuja velas OHLC en el eje provisto con estilo del tema.

    Args:
        ax: Eje de Matplotlib donde se dibuja.
        t: Serie de timestamps (no usada para dibujo, se indexa por posición).
        o: Serie de precios de apertura.
        h: Serie de máximos.
        lows: Serie de mínimos.
        c: Serie de cierres.
    """
    from matplotlib.patches import Rectangle

    ax.set_facecolor(Color["bg"])
    ax.grid(True, color=Color["grid"], alpha=0.35, linestyle="--", linewidth=0.5)
    n = len(c)
    width = max(0.35, 0.6)
    for i in range(n):
        color = Color["up"] if c[i] >= o[i] else Color["down"]
        # Mecha
        ax.vlines(i, lows[i], h[i], color=color, linewidth=1)
        # Cuerpo
        y = min(o[i], c[i])
        height = abs(c[i] - o[i])
        if height == 0:
            height = 1e-9
        rect = Rectangle((i - width / 2, y), width, height, facecolor=color, edgecolor=color, linewidth=0.8)
        ax.add_patch(rect)
    pad = max(1.0, min(10.0, n * 0.05))
    ax.set_xlim(-1, n + pad)


def _annotate_trade(
    ax,
    x_idx: int | None,
    price: float | None,
    label: str,
    color: str = "#ffffff",
    xytext: tuple[int, int] = (5, 8),
    show_label: bool = True,
):
    """Añade un marcador/etiqueta para una entrada o salida.

    Args:
        ax: Eje objetivo.
        x_idx: Índice de la barra (posición) donde anotar.
        price: Precio en el eje Y para la anotación.
        label: Texto de etiqueta.
        color: Color del marcador y borde.
        xytext: Desplazamiento de la etiqueta desde el punto (en px).
        show_label: Si False, sólo deja el marcador visual.
    """
    if x_idx is None or price is None or math.isnan(price):
        return
    # Punto indicativo en el gráfico (más grande y con borde para resaltar)
    ax.scatter([x_idx], [price], color=color, s=52, zorder=7, edgecolor="#000000", linewidths=0.6)

    ax.annotate(
        (label if show_label else ""),
        (x_idx, price),
        xytext=xytext,
        textcoords="offset points",
        color=color,
        fontsize=9,
        bbox=(dict(boxstyle="round,pad=0.25", fc="#1f2a33", ec=color, lw=0.6) if show_label else None),
    )


def _find_index_by_ts(t_series: list, ts_ms: int) -> int | None:
    """Busca el índice de la última barra cuyo timestamp <= ts_ms.

    Args:
        t_series: Serie de timestamps en ms.
        ts_ms: Timestamp objetivo en ms.

    Returns:
        Índice encontrado o None si no aplica.
    """
    if ts_ms is None:
        return None
    best = None
    for i, tt in enumerate(t_series):
        if tt <= ts_ms:
            best = i
        else:
            break
    return best


def generate_candle_chart(
    *,
    symbol: str,
    interval: str,
    category: str = "spot",
    limit: int = 200,
    entry: tuple[int, float] | None = None,  # (ts_ms, price)
    exit: tuple[int, float] | None = None,  # (ts_ms, price)
    side: str | None = None,  # long/short/spot/None
    outfile: str | BytesIO | None = None,
    testnet: bool = False,
    candles: list[dict] | None = None,
    tp1: float | None = None,
    tp2: float | None = None,
    trail: float | None = None,
    trail_label: str | None = None,
    show_minmax: bool = False,
) -> str | BytesIO:
    """Genera un PNG con velas+EMA(10/55) y paneles de LazyBear y ADX.

    entry/exit: tupla (timestamp_ms, price) para anotar. side: "long"/"short"/"spot".
    Retorna la ruta del archivo generado.
    Si se provee `candles`, se usan directamente y no se hace fetch (útil en contextos async).
    """
    import asyncio

    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.figure import Figure
    from matplotlib.lines import Line2D

    cat = (category or "spot").lower()
    # 1) Traer velas (si no fueron provistas)
    data: list[dict] | None = candles
    if data is None:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            tf_api = INTERVAL_MAP.get(str(interval), str(interval))
            data = asyncio.run(fetch_ohlcv(cat, symbol, tf_api, limit=limit, testnet=testnet))
        else:
            raise RuntimeError("Dentro de asyncio, pasa las velas ya descargadas en candles")
    if not data:
        raise RuntimeError("No hay velas para graficar")

    t, o, h, lows, c = _build_series(data)

    # 2) Indicadores
    ema10_s, ema55_s, adx_s, lb_s = _compute_indicators(h, lows, c)

    # 3) Figura (2 paneles)
    if limit <= 0:
        raise ValueError("limit debe ser positivo")
    t, o, h, lows, c, ema10_s, ema55_s, adx_s, lb_s = (
        values[-limit:] for values in (t, o, h, lows, c, ema10_s, ema55_s, adx_s, lb_s)
    )
    fig = Figure(figsize=(12, 8), dpi=140)
    FigureCanvasAgg(fig)
    gs = fig.add_gridspec(2, 1, height_ratios=[4.1, 1.9], hspace=0.18)

    # Panel 1: velas + EMA
    ax1 = fig.add_subplot(gs[0])
    _draw_candles(ax1, t, o, h, lows, c)
    (ema10_line,) = ax1.plot(range(len(c)), ema10_s, color=Color["ema10"], linewidth=1.3, label="EMA10")
    (ema55_line,) = ax1.plot(range(len(c)), ema55_s, color=Color["ema55"], linewidth=1.3, label="EMA55")
    # La leyenda se construirá más abajo para incluir Entrada/Salida
    title_market = {"linear": "FUTUROS", "inverse": "INVERSOS"}.get(cat, "SPOT")
    ax1.set_title(f"{symbol}  {interval}  ({title_market})", color=Color["title"], fontsize=11, pad=8)
    ax1.tick_params(colors=Color["ticks"], labelsize=8)

    # Valores actuales de EMA10/EMA55 para mostrar en la gráfica/leyenda
    try:
        e10_last = next((float(x) for x in reversed(ema10_s) if not math.isnan(float(x))), None)
    except Exception:
        e10_last = None
    try:
        e55_last = next((float(x) for x in reversed(ema55_s) if not math.isnan(float(x))), None)
    except Exception:
        e55_last = None

    # Etiquetas de leyenda con valores actuales
    e10_label = "EMA10"
    e55_label = "EMA55"
    try:
        if e10_last is not None and not math.isnan(float(e10_last)):
            e10_label = f"EMA10 {_fmt_num(float(e10_last))}"
        if e55_last is not None and not math.isnan(float(e55_last)):
            e55_label = f"EMA55 {_fmt_num(float(e55_last))}"
    except Exception:
        pass

    # Panel 2: ADX (izq) + LazyBear (der) con ejes gemelos
    ax2 = fig.add_subplot(gs[1], sharex=ax1)
    ax2.set_facecolor(Color["bg"])
    ax2.grid(True, color=Color["grid"], alpha=0.35, linestyle="--", linewidth=0.5)
    # ADX izquierda
    ax2.plot(range(len(adx_s)), adx_s, color=Color["adx"], linewidth=1.2, label="ADX(14)", zorder=3)
    ax2.axhline(25, color="#546E7A", linestyle=":", linewidth=0.9)
    ax2.set_ylabel("ADX", color=Color["ticks"], fontsize=8)
    ax2.tick_params(colors=Color["ticks"], labelsize=8)
    # LazyBear derecha
    ax2r = ax2.twinx()
    n = len(lb_s)
    # Renderizar por columnas para evitar "aberturas" negras entre polígonos
    bar_width = 0.92
    for i in range(n):
        cur = float(lb_s[i] if lb_s[i] is not None else 0.0)
        prev = float(lb_s[i - 1]) if i > 0 else None
        if cur == 0.0:
            continue
        if cur > 0:
            rising = (prev is not None) and (cur >= prev)
            col = Color["lb_green_light"] if rising else Color["lb_green_dark"]
            ax2r.bar(i, cur, width=bar_width, bottom=0, color=col, edgecolor="none", alpha=0.9, zorder=2)
        else:  # cur < 0
            more_negative = (prev is not None) and (cur <= prev)
            col = Color["lb_red_light"] if more_negative else Color["lb_red_dark"]
            ax2r.bar(i, cur, width=bar_width, bottom=0, color=col, edgecolor="none", alpha=0.9, zorder=2)
    # Línea base y etiquetas
    ax2r.axhline(0, color="#99AABB", linewidth=0.8, zorder=3)
    ax2r.set_ylabel("LazyBear", color=Color["ticks"], fontsize=8)
    ax2r.tick_params(colors=Color["ticks"], labelsize=8)
    # Asegurar leve espacio a la derecha para que etiquetas no queden al borde
    pad2 = max(0.5, min(10.0, n * 0.05))
    ax2.set_xlim(-0.5, max(n - 0.5 + pad2, 0))

    # Mostrar valores actuales de ADX y LazyBear en el panel inferior
    adx_last = None
    lb_last = None
    try:
        # Preferir el último ADX distinto de 0.0 si existe
        adx_last = next(
            (float(x) for x in reversed(adx_s) if not math.isnan(float(x)) and float(x) != 0.0),
            float(adx_s[-1]) if len(adx_s) > 0 else None,
        )
    except Exception:
        adx_last = None
    try:
        lb_last = next((float(x) for x in reversed(lb_s) if x is not None), None)
    except Exception:
        lb_last = None
    try:
        if (
            adx_last is not None
            and lb_last is not None
            and not math.isnan(float(adx_last))
            and not math.isnan(float(lb_last))
        ):
            ax2.text(
                0.995,
                0.98,
                f"ADX: {adx_last:.2f}   LB: {lb_last:.4f}",
                transform=ax2.transAxes,
                ha="right",
                va="top",
                fontsize=8,
                color="#ffffff",
                bbox=dict(boxstyle="round,pad=0.2", fc="#15202b", ec="#2b3a48", alpha=0.85),
            )
    except Exception:
        pass

    # 4) Líneas horizontales TP1/TP2/Trailing en panel 1 (si están disponibles)
    n = len(c)
    tp1_legend_label = None
    tp2_legend_label = None
    if tp1 is not None and not math.isnan(float(tp1)):
        y = float(tp1)
        ax1.axhline(y, color="#66BB6A", linestyle=":", linewidth=1.2, alpha=0.45, zorder=1)
        ax1.text(
            0.5,
            y,
            f"TP1 {_fmt_num(y)}",
            color="#A5D6A7",
            fontsize=8,
            ha="left",
            va="bottom",
            alpha=0.9,
            bbox=dict(boxstyle="round,pad=0.15", fc="#0b1116", ec="#2e7d32", alpha=0.35),
        )
        tp1_legend_label = f"TP1 @ {_fmt_num(y)}"
    if tp2 is not None and not math.isnan(float(tp2)):
        y = float(tp2)
        ax1.axhline(y, color="#00BCD4", linestyle=":", linewidth=1.2, alpha=0.45, zorder=1)
        ax1.text(
            0.5,
            y,
            f"TP2 {_fmt_num(y)}",
            color="#80DEEA",
            fontsize=8,
            ha="left",
            va="bottom",
            alpha=0.9,
            bbox=dict(boxstyle="round,pad=0.15", fc="#0b1116", ec="#00838F", alpha=0.35),
        )
        tp2_legend_label = f"TP2 @ {_fmt_num(y)}"
    trail_line_handle = None
    trail_legend_label = None
    if trail is not None and not math.isnan(float(trail)):
        y = float(trail)
        trail_line_handle = ax1.axhline(y, color="#FF7043", linestyle=(0, (2, 2)), linewidth=1.2, alpha=0.45, zorder=1)
        right_label = (
            f"{trail_label} {_fmt_num(y)}"
            if (trail_label is not None and len(str(trail_label)) > 0)
            else f"TSL {_fmt_num(y)}"
        )
        ax1.text(
            0.5,
            y,
            right_label,
            color="#FFAB91",
            fontsize=8,
            ha="left",
            va="top",
            alpha=0.9,
            bbox=dict(boxstyle="round,pad=0.15", fc="#0b1116", ec="#E64A19", alpha=0.35),
        )
        trail_legend_label = (
            f"{trail_label} @ {_fmt_num(y)}"
            if (trail_label is not None and len(str(trail_label)) > 0)
            else f"TSL @ {_fmt_num(y)}"
        )

    # 5) Anotaciones de entrada/salida en panel 1
    side_disp = None
    if side:
        s = str(side).lower()
        if s == "spot":
            side_disp = "SPOT"
        elif s == "long":
            side_disp = "LONG"
        elif s == "short":
            side_disp = "SHORT"

    x_ent = x_ext = None
    ent_p = ext_p = None
    if entry:
        ent_ts, ent_p = entry
        ent_ts = normalize_ts_ms(ent_ts)
        x_ent = _find_index_by_ts(t, ent_ts) if ent_ts is not None else None
    if exit:
        ext_ts, ext_p = exit
        ext_ts = normalize_ts_ms(ext_ts)
        x_ext = _find_index_by_ts(t, ext_ts) if ext_ts is not None else None

    same_bar = (x_ent is not None) and (x_ext is not None) and (x_ent == x_ext)

    entry_label = None
    if x_ent is not None and ent_p is not None:
        entry_label = f"Entrada {side_disp}" if side_disp else "Entrada"
        _annotate_trade(
            ax1,
            x_ent,
            float(ent_p),
            entry_label,
            color=Color["open"],
            xytext=(5, 18 if same_bar else 10),
            show_label=False,
        )
    exit_label = None
    if x_ext is not None and ext_p is not None:
        exit_label = "Salida"
        _annotate_trade(
            ax1,
            x_ext,
            float(ext_p),
            exit_label,
            color=Color["close"],
            xytext=(-5, -20 if same_bar else -12),
            show_label=False,
        )

    # Construir leyenda con EMA y (opcional) Entrada/Salida
    handles = [ema10_line, ema55_line]
    labels = [e10_label, e55_label]
    # Añadir TP1/TP2 a la leyenda si están disponibles
    if tp1_legend_label:
        handles.append(Line2D([0], [0], color="#66BB6A", linestyle=":"))
        labels.append(tp1_legend_label)
    if tp2_legend_label:
        handles.append(Line2D([0], [0], color="#00BCD4", linestyle=":"))
        labels.append(tp2_legend_label)
    # Añadir TSL a la leyenda si está disponible
    if trail_line_handle is not None and trail_legend_label:
        handles.append(Line2D([0], [0], color="#FF7043", linestyle=(0, (2, 2))))
        labels.append(trail_legend_label)
    if entry_label:
        handles.append(Line2D([0], [0], color=Color["open"], marker="o", linestyle="None"))
        entry_label_full = f"{entry_label} @ {_fmt_num(ent_p)}" if ent_p is not None else entry_label
        labels.append(entry_label_full)
    if exit_label:
        handles.append(Line2D([0], [0], color=Color["close"], marker="o", linestyle="None"))
        exit_label_full = f"{exit_label} @ {_fmt_num(ext_p)}" if ext_p is not None else exit_label
        labels.append(exit_label_full)
    # 5.b) Min/Max desde apertura (leyenda solamente) si fue solicitado
    if show_minmax and (x_ent is not None):
        start_idx = int(x_ent)
        end_idx = int(x_ext) if (x_ext is not None) else (len(c) - 1)
        if 0 <= start_idx <= end_idx < len(c):
            seg = c[start_idx : end_idx + 1]
            if seg:
                try:
                    vmin = float(min(seg))
                    vmax = float(max(seg))
                    handles.append(Line2D([0], [0], color="#9fb3c8", linestyle=":"))
                    labels.append(f"Min desde apertura @ {_fmt_num(vmin)}")
                    handles.append(Line2D([0], [0], color="#CFD8DC", linestyle=":"))
                    labels.append(f"Max desde apertura @ {_fmt_num(vmax)}")
                except Exception:
                    pass
    leg = ax1.legend(
        handles=handles,
        labels=labels,
        loc="upper left",
        fontsize=8,
        facecolor="#15202b",
        edgecolor="#2b3a48",
        framealpha=0.9,
        labelcolor="#ffffff",
    )
    try:
        for txt in leg.get_texts():
            txt.set_color("#ffffff")
    except Exception:
        pass

    # 5) Etiquetas eje X mínimas
    # Mantener xlim ajustado para barras (-0.5..n-0.5)
    for ax in (ax1, ax2):
        ax.set_xticks([])

    # 6) Guardar (añadir marca de agua antes de guardar)
    if not outfile:
        base_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
        ts = time.time_ns()
        safe_sym = str(symbol).replace("/", "_").replace(":", "_")
        outfile = os.path.join(base_dir, f"chart_{safe_sym}_{interval}_{ts}.png")

    # Marca de agua centrada y transparente
    try:
        # Tamaño grande y sutil sobre fondo oscuro
        fig.text(
            0.5,
            0.5,
            "Portillos",
            color="#FFFFFF",
            alpha=0.08,
            ha="center",
            va="center",
            fontsize=140,
            weight="bold",
            rotation=30,
        )
    except Exception:
        pass

    fig.savefig(outfile, format="png", facecolor=Color["bg"], bbox_inches="tight")
    return outfile
