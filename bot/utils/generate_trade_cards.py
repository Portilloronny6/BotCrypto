"""Generador de tarjetas gráficas para trades.

Crea una imagen vertical (1080x1600) con información de un trade, íconos de
resultado (ganancia/pérdida) y detalles como ROI, precios y timeframe. Pensado
para compartir en Telegram. No se altera la lógica, sólo se documenta.
"""

from PIL import Image, ImageDraw, ImageFont
import datetime
import os

W, H = 1080, 1600
BG1 = (8, 12, 16)
BG2 = (14, 18, 24)


def try_font(size):
    """Carga una fuente desde assets o retorna la predeterminada.

    Args:
        size: Tamaño de la fuente.

    Returns:
        Instancia de ImageFont.
    """
    here = os.path.dirname(os.path.abspath(__file__))
    base_dir = os.path.abspath(os.path.join(here, ".."))
    font_path = os.path.join(base_dir, "assets", "fonts", "FreeSans.otf")
    try:
        return ImageFont.truetype(font_path, size)
    except Exception as e:
        print(f"[font] Error al cargar {font_path}: {e}")
        return ImageFont.load_default()


def draw_grid(draw, spacing=60, color=(24, 32, 40), alpha=80):
    """Dibuja una grilla sutil sobre el lienzo.

    Args:
        draw: Contexto ImageDraw.
        spacing: Separación entre líneas.
        color: Color base RGB de las líneas.
        alpha: Transparencia (0-255).
    """
    for x in range(0, W, spacing):
        draw.line((x, 0, x, H), fill=(color[0], color[1], color[2], alpha), width=1)
    for y in range(0, H, spacing):
        draw.line((0, y, W, y), fill=(color[0], color[1], color[2], alpha), width=1)


def rounded_rectangle(draw, xy, radius, fill, outline=None, width=1):
    """Dibuja un rectángulo redondeado.

    Args:
        draw: Contexto ImageDraw.
        xy: Caja (x0, y0, x1, y1).
        radius: Radio de las esquinas.
        fill: Color de relleno.
        outline: Color de contorno opcional.
        width: Grosor del contorno.
    """
    draw.rounded_rectangle(xy, radius=radius, fill=fill, outline=outline, width=width)


def draw_chip(draw, text, xy, fill=(24, 36, 48), fg=(180, 255, 200), pad=(24, 14), font_size=38):
    """Dibuja una "pastilla" con texto centrado (UI chip).

    Args:
        draw: Contexto ImageDraw.
        text: Texto a dibujar.
        xy: Coordenada superior izquierda de la pastilla.
        fill: Color de fondo.
        fg: Color de texto.
        pad: Padding horizontal y vertical.
        font_size: Tamaño de la tipografía.
    """
    f = try_font(font_size)
    # Measure text bounding box relative to (0,0)
    left, top, right, bottom = draw.textbbox((0, 0), text, font=f)
    tw, th = right - left, bottom - top
    x, y = xy
    chip_w = tw + pad[0] * 2
    chip_h = th + pad[1] * 2
    # Draw pill
    rounded_rectangle(draw, (x, y, x + chip_w, y + chip_h), 20, fill=fill)
    # Center text within the pill accounting for font metrics (top may be negative)
    tx = x + (chip_w - tw) / 2 - left
    ty = y + (chip_h - th) / 2 - top
    draw.text((tx, ty), text, font=f, fill=fg)


def paste_icon_center(bg, icon_path, center_xy, target_size=260):
    """Pega un ícono centrado alrededor de una coordenada, escalándolo.

    Args:
        bg: Imagen base (PIL.Image).
        icon_path: Ruta al ícono PNG con transparencia.
        center_xy: Centro (x, y) donde posicionar el ícono.
        target_size: Tamaño máximo del lado mayor.

    Returns:
        Bounding box (x0, y0, x1, y1) del ícono pegado.
    """
    icon = Image.open(icon_path).convert("RGBA")
    w, h = icon.size
    if w >= h:
        new_w = target_size
        new_h = int(h * (target_size / w))
    else:
        new_h = target_size
        new_w = int(w * (target_size / h))
    icon = icon.resize((new_w, new_h), Image.Resampling.LANCZOS)
    cx, cy = center_xy
    x = cx - new_w // 2
    y = cy - new_h // 2
    bg.paste(icon, (x, y), icon)
    return x, y, x + new_w, y + new_h


def generate_trade_card_with_icons(
        symbol="BNBUSDT",
        side="Long",
        leverage=10.0,
        roi_pct=16.34,
        entry_price=857.51,
        current_price=871.60,
        timeframe="4h",
        bot_msg="Trade 100% automatizado.",
        pos_icon=None,
        neg_icon=None,
        icon_size=260,
        icon_center_factor=0.72,
        outfile=None,
        duration_text=None
):
    """Genera una tarjeta PNG con datos de un trade y un ícono positivo/negativo.

    Args:
        symbol: Símbolo (ej., "BTCUSDT").
        side: "Long" | "Short" | "Spot".
        leverage: Apalancamiento mostrado (sólo para futuros).
        roi_pct: Porcentaje de retorno a mostrar.
        entry_price: Precio de entrada.
        current_price: Precio actual.
        timeframe: Timeframe a mostrar (texto libre, ej. "4h").
        bot_msg: Mensaje corto de branding.
        pos_icon: Ruta a ícono para resultado positivo.
        neg_icon: Ruta a ícono para resultado negativo.
        icon_size: Tamaño objetivo del ícono (px lado mayor).
        icon_center_factor: Factor [0..1] para ubicar el centro del ícono en X.
        outfile: Ruta de salida del PNG.
        duration_text: Texto opcional de duración del trade.

    Returns:
        Ruta al archivo PNG generado.
    """
    # Resolve defaults for icons and outfile relative to project root
    base_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
    if not pos_icon or not os.path.exists(pos_icon):
        pos_icon = os.path.join(base_dir, "profit.png")
    if not neg_icon or not os.path.exists(neg_icon):
        neg_icon = os.path.join(base_dir, "lost.png")
    if not outfile:
        outfile = os.path.join(base_dir, "trade_card.png")
    # Background
    base = Image.new("RGB", (W, H), BG1)
    top = Image.new("RGB", (W, H), BG2)
    mask = Image.linear_gradient("L").resize((W, H)).transpose(Image.Transpose.FLIP_TOP_BOTTOM)
    bg = Image.composite(top, base, mask)
    draw = ImageDraw.Draw(bg)
    draw_grid(draw, spacing=70)

    # Fonts
    font_sym = try_font(80)
    font_big = try_font(160)
    font_label = try_font(42)

    # Header
    draw.text((64, 80), symbol, font=font_sym, fill=(255, 255, 255))
    draw_chip(draw, f"{timeframe}", (W - 64 - 160, 180), font_size=38)
    side_up = str(side).upper()
    chip_text = "SPOT" if side_up == "SPOT" else f"{side_up} {leverage:.1f}x"
    draw_chip(draw, chip_text, (64, 180))

    # ROI
    draw.text((64, 320), "ROI", font=font_label, fill=(150, 170, 190))
    sign_color = (90, 230, 120) if roi_pct >= 0 else (240, 110, 110)
    roi_text = f"{'+' if roi_pct >= 0 else ''}{roi_pct:.2f}%"
    draw.text((60, 380), roi_text, font=font_big, fill=sign_color)

    # Prices
    y = 640

    def _fmt_price(p):
        """Formatea valores numéricos para mostrarlos en la tarjeta de trade."""
        try:
            x = float(p)
            if x < 10:
                return f"{x:.4f}"
            elif x < 100:
                return f"{x:.3f}"
            else:
                return f"{x:.2f}"
        except Exception:
            return str(p)

    draw.text((64, y), "Precio de entrada", font=font_label, fill=(150, 170, 190))
    draw.text((64, y + 60), _fmt_price(entry_price), font=font_sym, fill=(255, 255, 255))
    draw.text((64, y + 180), "Precio actual", font=font_label, fill=(150, 170, 190))
    draw.text((64, y + 240), _fmt_price(current_price), font=font_sym, fill=(255, 255, 255))

    # Duration
    if duration_text:
        draw.text((64, y + 360), "Duración", font=font_label, fill=(150, 170, 190))
        draw.text((64, y + 420), str(duration_text), font=font_sym, fill=(255, 255, 255))

    # Icon position (slightly larger and a bit to the left)
    center_y = y + 150
    center_x = int(W * icon_center_factor)  # moved from 0.76 to ~0.72
    icon_path = pos_icon if roi_pct >= 0 else neg_icon
    paste_icon_center(bg, icon_path, (center_x, center_y), target_size=icon_size)

    # Footer
    footer_h = 260
    footer = Image.new("RGBA", (W - 80, footer_h), (24, 28, 36, 240))
    bg.paste(footer, (40, H - footer_h - 40), footer)
    title_font = try_font(58)
    text_font = try_font(46)
    footer_top = H - footer_h - 40
    draw.text((64, footer_top + 30), "PortillosBot", font=title_font, fill=(210, 220, 235))
    draw.text((64, footer_top + 100), bot_msg, font=text_font, fill=(255, 255, 255))
    draw.text((64, footer_top + 160), "Ejecución sin intervención humana.", font=text_font, fill=(200, 210, 220))

    ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M")
    draw.text((W - 280, H - 70), ts, font=try_font(28), fill=(160, 170, 180))

    # Watermark: similar to the chart, large, centered, rotated and subtle
    try:
        wm_text = "Portillos"
        wm_font = try_font(300)
        # Measure text bbox using a temporary draw context
        tmp_img = Image.new("RGBA", (10, 10), (0, 0, 0, 0))
        tmp_draw = ImageDraw.Draw(tmp_img)
        left, top, right, bottom = tmp_draw.textbbox((0, 0), wm_text, font=wm_font)
        tw, th = right - left, bottom - top
        text_layer = Image.new("RGBA", (tw, th), (0, 0, 0, 0))
        text_draw = ImageDraw.Draw(text_layer)
        # Very low alpha like matplotlib example (alpha ~0.08)
        text_draw.text((-left, -top), wm_text, font=wm_font, fill=(255, 255, 255, 20))
        rotated = text_layer.rotate(30, expand=True)
        rx, ry = rotated.size
        px = (W - rx) // 2
        py = (H - ry) // 2
        bg.paste(rotated, (px, py), rotated)
    except Exception:
        pass

    bg.save(outfile, quality=95)
    return outfile
