"""Composición vectorial del informe. Todas las magnitudes monetarias usan formato español."""

import math
from pathlib import Path

import numpy as np
import reportlab
from reportlab.lib.colors import HexColor, linearlyInterpolatedColor
from reportlab.lib.pagesizes import A4
from reportlab.lib.utils import simpleSplit
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.pdfgen.canvas import Canvas

W, H = A4
M = 39
AREA = W - M * 2
INK = "#122B3B"
MUTED = "#456171"
TEAL = "#006D6C"
BLUE = "#2459B4"
RED = "#AB3942"
GREEN = "#006846"
FILL = "#EEF4F6"
SEAGLASS = "#E8F5F1"
EDGE = "#CDDAE1"
WHITE = "#FFFFFF"
AMBER = "#A15C12"
NORMAL, BOLD = "Vera", "VeraBd"


def number(x, places=2, sign=False):
    if x is None:
        return "s/d"
    if not math.isfinite(x):
        raise ValueError(f"Número no finito en el informe {x}")
    if abs(x) < 0.5 * (10**-places):
        x = 0.0
    raw = f"{x:,.{places}f}".translate(str.maketrans(",.", ".,"))
    return ("+" if x > 0 and sign else "") + raw


def money(x, d=2):
    if x is not None and d == 2 and 1e-8 < abs(x) < 0.005:
        d = 4
    return number(x, d, True)


def count(x):
    return number(x, 0)


def pct(x, d=1, sign=False):
    return "s/d" if x is None else number(x * 100, d, sign) + " %"


def rate(x, d=2):
    return pct(x, d, True)


def duration(hours):
    if hours is None:
        return "s/d"
    if hours < 1:
        return count(hours * 60) + " min"
    if hours < 48:
        return number(hours, 1) + " h"
    return number(hours / 24, 1) + " d"


def shade(v):
    return RED if str(v).startswith("-") else GREEN if str(v).startswith("+") else INK


def color(value):
    return HexColor(value) if isinstance(value, str) else value


class Document:
    def __init__(self, path, *, sample=False):
        fonts = Path(reportlab.__file__).parent / "fonts"
        for font in (NORMAL, BOLD):
            pdfmetrics.registerFont(TTFont(font, str(fonts / (font + ".ttf"))))
        path.parent.mkdir(parents=True, exist_ok=True)
        self.c = Canvas(str(path), pagesize=A4, pageCompression=1)
        self.c.setTitle("BotCrypto | Rentabilidad y filtros ADX en Bybit")
        self.c.setSubject("Seis perfiles, spot y perpetuos, 2022-2026")
        self.c.setAuthor("BotCrypto")
        self.sample = sample
        self.page = 0
        self.y = 0
        self.depths = []

    def rect(self, x, y, width, height, fill):
        self.c.setFillColor(color(fill))
        self.c.rect(x, H - y - height, width, height, fill=1, stroke=0)

    def line(self, x1, y1, x2, y2, stroke=EDGE, weight=0.6):
        self.c.setLineWidth(weight)
        self.c.setStrokeColor(color(stroke))
        self.c.line(x1, H - y1, x2, H - y2)

    def put(self, x, y, s, size=9, fill=INK, bold=False, align="left", limit=None):
        font = BOLD if bold else NORMAL
        s = str(s)
        width = pdfmetrics.stringWidth(s, font, size)
        if limit and width > limit:
            size *= limit / width
            width = limit
            if size < 7.0:
                raise ValueError(f"Columna estrecha en página {self.page} para {s}, tamaño {size:.2f}")
        pos = x - (width if align == "right" else width / 2 if align == "center" else 0)
        if pos < -0.5 or pos + width > W + 0.5 or y + size > H:
            raise ValueError(f"Texto fuera del lienzo en página {self.page}, {s}")
        self.c.setFont(font, size)
        self.c.setFillColor(color(fill))
        self.c.drawString(pos, H - y - size, s)

    def start(self, chapter, title, lead, *, cover=False):
        if self.page:
            self.finish()
        self.page += 1
        self.c.bookmarkPage(f"p{self.page}")
        self.c.addOutlineEntry(title, f"p{self.page}")
        self.rect(M, 26, 13, 13, TEAL)
        for i, height in enumerate([3, 5, 8]):
            self.rect(M + 2.5 + 3 * i, 36 - height, 1.8, height, WHITE)
        self.put(M + 20, 26, "BOTCRYPTO", 9.5, INK, True)
        self.put(W - M, 26, "BYBIT   /   " + chapter.upper(), 8.3, TEAL, True, "right")
        self.line(M, 50, W - M, 50)
        self.y = 65
        size = 25.5 if cover else 21
        lines = simpleSplit(title, BOLD, size, AREA)
        for text in lines:
            self.put(M, self.y, text, size, INK, True)
            self.y += size * 1.18
        self.y += 8
        self.paragraph(lead, size=10.4 if cover else 10, space=15)

    def finish(self):
        self.depths.append(round(self.y))
        if self.y > 797:
            raise ValueError(f"La página {self.page} ocupa {self.y:.0f} puntos")
        self.line(M, 801, W - M, 801)
        note = (
            "MUESTRA PARCIAL   /   " if self.sample else ""
        ) + "Datos de Bybit   /   1 ene 2022 - 28 dic 2026   /   UTC"
        self.put(M, 811, note, 7.8, MUTED)
        self.put(W - M, 810, str(self.page).zfill(2), 9, INK, True, "right")
        self.c.showPage()

    def save(self):
        self.finish()
        self.c.save()
        print("Páginas", self.page, "fondos", self.depths)

    def paragraph(self, text, size=9.3, space=12, fill=MUTED):
        for line in simpleSplit(text, NORMAL, size, AREA):
            self.put(M, self.y, line, size, fill)
            self.y += size * 1.47
        self.y += space

    def title(self, text, *, size=12, gap=3):
        self.y += gap
        self.put(M, self.y, text, size, INK, True, limit=AREA)
        self.y += size + 8

    def note(self, title, text, *, accent=TEAL):
        size = 9.2
        lines = simpleSplit(text, NORMAL, size, AREA - 28)
        h = 35 + len(lines) * 13.4
        self.rect(M, self.y, AREA, h, SEAGLASS if accent == TEAL else FILL)
        self.rect(M, self.y, 3.2, h, accent)
        self.put(M + 13, self.y + 8.5, title, 10.1, accent, True, limit=AREA - 27)
        for i, line in enumerate(lines):
            self.put(M + 13, self.y + 24 + i * 13.4, line, size, INK)
        self.y += h + 13

    def metrics(self, cells):
        width = AREA / len(cells)
        for i, (caption, value, hint) in enumerate(cells):
            x = M + width * i
            self.line(x, self.y, x + width - 10, self.y, TEAL, 1.5)
            self.put(x, self.y + 8, caption.upper(), 7.7, MUTED, True, limit=width - 10)
            self.put(x, self.y + 20, value, 18.5, shade(value), True, limit=width - 10)
            self.put(x, self.y + 46, hint, 8.2, MUTED, limit=width - 10)
        self.y += 71

    def table(self, headers, rows, widths, *, height=20, size=8.6, gap=14, left=(0,), highlight=()):
        if len(widths) != len(headers):
            raise ValueError("Anchos y encabezados son incompatibles")
        widths = np.array(widths) * AREA / sum(widths)
        x = np.r_[M, M + np.cumsum(widths)]
        for i, row in enumerate([headers, *rows]):
            if len(row) != len(widths):
                raise ValueError(f"Faltan datos en la tabla de página {self.page}, {row}")
            emphasis = i - 1 in highlight
            bg = INK if not i else SEAGLASS if emphasis else FILL if i % 2 == 0 else WHITE
            self.rect(M, self.y, AREA, height, bg)
            for j, v in enumerate(row):
                align = "left" if j in left else "right"
                anchor = x[j] + 5.3 if j in left else x[j + 1] - 5.3
                fs = min(8.1, size) if not i else size
                ink = WHITE if not i else shade(v)
                self.put(
                    anchor, self.y + (height - fs) / 2 - 1.05, v, fs, ink, not i or emphasis, align, widths[j] - 10.6
                )
            self.y += height
        self.line(M, self.y, W - M, self.y)
        self.y += gap

    def trajectory(self, items, *, height=167, period="completo"):
        """Puntos diarios sin reducir la resolución de extremos."""
        y = self.y
        x = M
        for label, _, stroke in items:
            self.line(x, y + 6, x + 12, y + 6, stroke, 2)
            self.put(x + 17, y, label, 8.5, INK)
            x += 33 + pdfmetrics.stringWidth(label, NORMAL, 8.5)
        series = [np.r_[0, v] for _, v, _ in items]
        n = len(series[0]) - 1
        a = min(v.min() for v in series)
        b = max(v.max() for v in series)
        if a == b:
            a, b = -0.5, 0.5
        raw = (b - a) / 4
        base = 10 ** math.floor(math.log10(raw))
        inc = next(k * base for k in (1, 2, 2.5, 5, 10) if k * base >= raw * 0.88)
        lower = math.floor(a / inc)
        upper = math.ceil(b / inc)
        digits = max(0, -math.floor(math.log10(inc))) + (1 if inc / base == 2.5 else 0)
        x1, x2, top, bottom = M + 46, W - M - 2, y + 27, y + height - 23

        def ordinate(v):
            return top + (bottom - top) * (upper - v / inc) / (upper - lower)

        for k in range(lower, upper + 1):
            ty = ordinate(k * inc)
            self.line(x1, ty, x2, ty, EDGE if k else MUTED, 0.45 if k else 0.85)
            self.put(x1 - 6, ty - 5, number(inc * k, digits), 7.8, MUTED, align="right", limit=42)
        if period == "completo":
            labels = ("Ene 2022", "Ene 2023", "Ene 2024", "Ene 2025", "Ene 2026", "Dic 2026")
            indexes = (0, 365, 730, 1096, 1461, n)
        else:
            labels = ("Ene", "Abr", "Jul", "Oct", "Dic 2026")
            indexes = (0, 90, 181, 273, n)
        for i, (label, ix) in enumerate(zip(labels, indexes, strict=True)):
            tx = x1 + (x2 - x1) * ix / n
            align = "left" if not i else "right" if i == len(indexes) - 1 else "center"
            self.put(tx, bottom + 6, label, 7.7, MUTED, align=align)
        self.c.setLineJoin(1)
        for j in reversed(range(len(items))):
            points = series[j]
            pts = self.c.beginPath()
            pts.moveTo(x1, H - ordinate(points[0]))
            for i, v in enumerate(points[1:], 1):
                pts.lineTo(x1 + (x2 - x1) * i / n, H - ordinate(v))
            self.c.setLineWidth(1.15 if not j else 1)
            self.c.setStrokeColor(color(items[j][2]))
            self.c.drawPath(pts)
        self.y += height + 10

    def heat(self, levels, period, *, height=18.8):
        headings = (30, 34, 40, 45, 50, 100)
        floors = (0, 15, 18, 20, 23, 25, 28)
        values = {(r["min_exclusivo"], r["max_inclusivo"]): r[period] for r in levels}
        scale = max(max(abs(x) for x in values.values()), 1e-10)
        w = AREA / 7
        for lo in (None, *floors):
            for j, hi in enumerate((None, *headings)):
                x = M + j * w
                if lo is None or hi is None:
                    fill = INK
                    if lo is None:
                        text = "Mín. / máx." if hi is None else ("Sin máx." if hi == 100 else str(hi))
                    else:
                        text = "Sin mín." if not lo else f"> {lo}"
                    ink = WHITE
                else:
                    z = values[lo, hi]
                    fill = linearlyInterpolatedColor(
                        color(WHITE), color(RED if z < 0 else GREEN), 0, 1, 0.025 + 0.31 * math.sqrt(abs(z) / scale)
                    )
                    text = rate(z, 3 if abs(z) < 0.1 else 2)
                    ink = INK
                self.rect(x + 0.6, self.y + 0.6, w - 1.2, height - 1.2, fill)
                selected = (lo, hi) == (23, 34)
                if selected:
                    self.c.setLineWidth(1.6)
                    self.c.setStrokeColor(color(TEAL))
                    self.c.rect(x + 0.8, H - self.y - height + 0.8, w - 1.6, height - 1.6, fill=0, stroke=1)
                self.put(x + w / 2, self.y + (height - 8.3) / 2 - 1, text, 8.3, ink, selected, "center", w - 6)
            self.y += height
        self.y += 13

    def link(self, label, url):
        self.put(M, self.y, label, 9.6, BLUE, True)
        self.c.linkURL(
            url,
            (M, H - self.y - 13, M + pdfmetrics.stringWidth(label, BOLD, 9.6), H - self.y + 1),
            relative=0,
            thickness=0,
        )
        self.y += 18
