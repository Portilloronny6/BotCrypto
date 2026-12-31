import {
  createChart,
  createSeriesMarkers,
  CandlestickSeries,
  LineSeries,
  HistogramSeries,
  CrosshairMode,
  LineStyle,
  PriceScaleMode,
} from "./vendor/lightweight-charts-5.4.0.mjs";
import { $, finite, fmt, compact, price, precision, pct, signClass, mobile, tfLabel, time } from "./ui.js";

export const indicators = [
  ["ema10", "EMA 10", "Media exponencial rápida", "fast"],
  ["ema55", "EMA 55", "Media exponencial lenta", "slow"],
  ["volume", "Volumen", "Volumen negociado por vela", "volume"],
  ["lb", "LazyBear", "Momentum en cuatro colores", "up"],
  ["adx", "ADX 14", "Fuerza de la tendencia y umbrales de 23 y 34", "adx"],
  ["atr", "ATR 14", "Rango verdadero medio de la estrategia", "atr"],
  ["levels", "Posiciones", "Entradas, objetivos y stops activos del par", "fast"],
  ["trades", "Cierres", "Entradas y salidas del historial reciente", "muted"],
];
export const defaults = Object.fromEntries(
  indicators.map(([key]) => [key, !["atr", "trades"].includes(key)]),
);
const tint = (name) =>
  getComputedStyle(document.documentElement)
    .getPropertyValue("--" + name)
    .trim();
const barsData = (bars) => bars.map(({ time, open, high, low, close }) => ({ time, open, high, low, close }));
const lineData = (bars, key) =>
  bars.filter((b) => finite(b[key])).map((b) => ({ time: b.time, value: b[key] }));
const labels = ["momentum-label", "adx-label", "atr-label"];

export class PriceChart {
  constructor(settings) {
    this.settings = settings;
    this.bars = [];
    this.current = null;
    this.lines = [];
    this.markers = [];
    this.hover = null;
    this.positions = [];
    this.history = [];
    this.colors();
    const c = this.c;
    this.chart = createChart($("canvas"), {
      autoSize: true,
      layout: {
        background: { color: c.panel },
        textColor: c.muted,
        fontFamily: "Geist Mono, monospace",
        fontSize: mobile.matches ? 10 : 11,
        panes: { separatorColor: c.border, separatorHoverColor: c.muted, enableResize: true },
      },
      grid: { vertLines: { color: c.grid }, horzLines: { color: c.grid } },
      crosshair: {
        mode: CrosshairMode.Normal,
        vertLine: { color: c.cursor, labelBackgroundColor: c.cursorBg, style: LineStyle.Dashed },
        horzLine: { color: c.cursor, labelBackgroundColor: c.cursorBg, style: LineStyle.Dashed },
      },
      rightPriceScale: { borderColor: c.border, minimumWidth: mobile.matches ? 65 : 82, alignLabels: true },
      timeScale: {
        borderColor: c.border,
        timeVisible: true,
        secondsVisible: false,
        rightOffset: 6,
        minBarSpacing: 2,
        barSpacing: mobile.matches ? 7 : 9,
        fixLeftEdge: true,
      },
      localization: { locale: "es-ES", timeFormatter: (ts) => time(ts * 1000, true) + " UTC" },
      // El eje de precios también necesita este gesto para escalar con un dedo.
      handleScroll: { vertTouchDrag: true },
      handleScale: { axisPressedMouseMove: { price: true }, axisDoubleClickReset: { price: true } },
    });
    this.candles = this.chart.addSeries(CandlestickSeries, {
      upColor: c.green,
      downColor: c.red,
      wickUpColor: c.green,
      wickDownColor: c.red,
      borderVisible: false,
      priceLineStyle: LineStyle.Dotted,
      priceLineWidth: 1,
    });
    this.markerLayer = createSeriesMarkers(this.candles, [], { autoScale: true });
    this.volume = this.chart.addSeries(HistogramSeries, {
      priceScaleId: "volume",
      priceFormat: { type: "volume" },
      lastValueVisible: false,
      priceLineVisible: false,
    });
    this.volume.priceScale().applyOptions({ scaleMargins: { top: 0.83, bottom: 0 } });
    const line = { lineWidth: 2, priceLineVisible: false, lastValueVisible: false, crosshairMarkerRadius: 3 };
    this.ema10 = this.chart.addSeries(LineSeries, { ...line, color: c.fast });
    this.ema55 = this.chart.addSeries(LineSeries, { ...line, color: c.slow });
    this.lb = this.chart.addSeries(HistogramSeries, { priceLineVisible: false, lastValueVisible: false }, 1);
    this.adx = this.chart.addSeries(LineSeries, { ...line, color: c.adx }, 2);
    this.atr = this.chart.addSeries(LineSeries, { ...line, color: c.atr }, 3);
    this.guides = [23, 34].map((n) =>
      this.adx.createPriceLine({
        price: n,
        color: c.guide,
        lineStyle: LineStyle.Dashed,
        lineWidth: 1,
        axisLabelVisible: false,
      }),
    );
    this.chart.panes().forEach((pane, i) => {
      pane.setStretchFactor([64, 18, 18, 18][i]);
      if (i) pane.priceScale("right").applyOptions({ scaleMargins: { top: 0.31, bottom: 0.08 } });
    });
    this.chart.subscribeCrosshairMove((e) => {
      this.hover = e.time ?? null;
      this.legend();
    });
    this.chart.timeScale().subscribeVisibleLogicalRangeChange((range) => {
      $("to-last").hidden = !range || !this.bars.length || range.to >= this.bars.length - 1;
    });
    this.resize = new ResizeObserver(() => this.placeLabels());
    this.resize.observe($("canvas"));
    this.chart.panes().forEach((pane) => {
      const element = pane.getHTMLElement();
      if (element) this.resize.observe(element);
    });
    $("reset-chart").onclick = () => this.reset();
    $("zoom-in").onclick = () => this.zoom(0.78);
    $("zoom-out").onclick = () => this.zoom(1.28);
    $("to-last").onclick = () => this.chart.timeScale().scrollToRealTime();
    this.apply();
  }

  colors() {
    this.c = Object.fromEntries(
      [
        "panel",
        "grid",
        "border",
        "muted",
        "cursor",
        "cursorBg",
        "green",
        "red",
        "fast",
        "slow",
        "adx",
        "atr",
        "guide",
      ].map((key) => [key, tint(key)]),
    );
  }

  responsive() {
    this.chart.applyOptions({
      layout: { fontSize: mobile.matches ? 10 : 11 },
      rightPriceScale: { minimumWidth: mobile.matches ? 65 : 82 },
    });
    this.reset();
  }

  theme() {
    this.colors();
    const c = this.c;
    const cross = { color: c.cursor, labelBackgroundColor: c.cursorBg };
    this.chart.applyOptions({
      layout: {
        background: { color: c.panel },
        textColor: c.muted,
        panes: { separatorColor: c.border, separatorHoverColor: c.muted },
      },
      grid: { vertLines: { color: c.grid }, horzLines: { color: c.grid } },
      crosshair: { vertLine: cross, horzLine: cross },
      rightPriceScale: { borderColor: c.border },
      timeScale: { borderColor: c.border },
    });
    this.candles.applyOptions({
      upColor: c.green,
      downColor: c.red,
      wickUpColor: c.green,
      wickDownColor: c.red,
    });
    for (const [series, key] of [
      [this.ema10, "fast"],
      [this.ema55, "slow"],
      [this.atr, "atr"],
      [this.adx, "adx"],
    ]) {
      series.applyOptions({ color: c[key] });
    }
    this.guides.forEach((guide) => guide.applyOptions({ color: c.guide }));
    this.data(this.bars, this.current);
    this.apply();
  }

  apply() {
    const s = this.settings;
    for (const key of ["volume", "ema10", "ema55"]) this[key].applyOptions({ visible: s[key] });
    const scale = this.candles.priceScale();
    const mode = s.log ? PriceScaleMode.Logarithmic : PriceScaleMode.Normal;
    scale.applyOptions({
      // Conservar el ajuste manual al cambiar los indicadores o el tema.
      ...(scale.options().mode !== mode && { mode, autoScale: true }),
      scaleMargins: { top: 0.16, bottom: s.volume ? 0.21 : 0.07 },
    });
    ["lb", "adx", "atr"].forEach((key, index) => {
      this.chart.panes()[index + 1].setVisible(s[key]);
      $(labels[index]).hidden = !s[key];
    });
    requestAnimationFrame(() => this.placeLabels());
    this.legend();
    this.levels();
  }

  placeLabels() {
    const root = $("canvas").getBoundingClientRect();
    this.chart
      .panes()
      .slice(1)
      .forEach((pane, i) => {
        const rect = pane.getHTMLElement()?.getBoundingClientRect();
        if (rect && rect.height) $(labels[i]).style.top = Math.round(rect.top - root.top + 6) + "px";
      });
  }

  reset() {
    const scale = this.chart.timeScale();
    scale.applyOptions({ barSpacing: mobile.matches ? 7 : 9, rightOffset: mobile.matches ? 4 : 7 });
    scale.resetTimeScale();
    scale.scrollToPosition(mobile.matches ? 4 : 7, false);
    this.chart.panes().forEach((pane) => pane.priceScale("right").applyOptions({ autoScale: true }));
  }

  zoom(factor) {
    const t = this.chart.timeScale(),
      range = t.getVisibleLogicalRange();
    if (!range) return;
    const size = Math.max(12, Math.min(this.bars.length + 10, (range.to - range.from) * factor));
    t.setVisibleLogicalRange({ from: range.to - size, to: range.to });
  }

  select(symbol, tf) {
    if (symbol === this.symbol && tf === this.tf) return;
    this.symbol = symbol;
    this.tf = tf;
    this.hover = null;
    this.chart.timeScale().applyOptions({ timeVisible: tf.endsWith("m") || tf.endsWith("h") });
    this.data([], null);
  }

  volumeBar(b) {
    if (!finite(b.volume)) return { time: b.time };
    return { time: b.time, value: b.volume, color: (b.close >= b.open ? this.c.green : this.c.red) + "59" };
  }

  data(bars, current) {
    const fresh = this.bars.length === 0;
    this.bars = bars;
    this.current = current;
    const all = current ? [...bars, current] : bars;
    const last = all.at(-1);
    const digits = last ? precision(last.close) : 2;
    const format = (d) => ({ type: "price", precision: d, minMove: 10 ** -d });
    for (const series of [this.candles, this.ema10, this.ema55])
      series.applyOptions({ priceFormat: format(digits) });
    this.lb.applyOptions({ priceFormat: format(Math.min(12, digits + (digits > 2 ? 1 : 0))) });
    this.atr.applyOptions({ priceFormat: format(Math.min(12, digits + 1)) });
    this.candles.setData(barsData(all));
    this.volume.setData(all.map((b) => this.volumeBar(b)));
    for (const key of ["ema10", "ema55", "adx", "atr"]) this[key].setData(lineData(bars, key));
    this.lb.setData(
      bars.map((bar, i) => {
        const prev = bars[i - 1]?.lb;
        const color = bar.lb >= 0 ? this.c.green : this.c.red;
        const fading = bar.lb > 0 ? prev > bar.lb : prev <= bar.lb;
        return finite(bar.lb)
          ? { time: bar.time, value: bar.lb, color: color + (fading ? "77" : "ea") }
          : { time: bar.time };
      }),
    );
    if (fresh && bars.length) this.reset();
    this.levels();
    this.legend();
    this.placeLabels();
  }

  patch({ remove, set }, current) {
    const bars = new Map(this.bars.map((bar) => [bar.time, bar]));
    for (const t of remove) bars.delete(t);
    for (const bar of set) bars.set(bar.time, bar);
    this.data([...bars.values()].sort((a, b) => a.time - b.time), current);
  }

  update(current) {
    if (!current) {
      if (this.current) this.data(this.bars, null);
      return;
    }
    if (current.time <= (this.bars.at(-1)?.time ?? 0)) return;
    if (this.current && this.current.time !== current.time) {
      this.data(this.bars, current);
      return;
    }
    this.current = current;
    this.candles.update(barsData([current])[0]);
    this.volume.update(this.volumeBar(current));
    if (!this.hover || this.hover === current.time) this.legend();
  }

  legend() {
    const focused = this.hover ? this.bars.find((b) => b.time === this.hover) : null;
    const b = focused || this.current || this.bars.at(-1);
    const closed = focused || this.bars.at(-1);
    const s = this.settings;
    const part = (title, value, cls) => `<span>${title} <b class="${cls}">${value}</b></span>`;
    if (b) {
      const cls = signClass(b.close - b.open);
      $("ohlc").innerHTML =
        [
          ["O", "open"],
          ["H", "high"],
          ["L", "low"],
          ["C", "close"],
        ]
          .map(([label, key]) => part(label, price(b[key]), cls))
          .join("") + `<b class="${cls}">${pct(b.close / b.open - 1)}</b>`;
    } else $("ohlc").replaceChildren();
    $("averages").innerHTML = [
      s.ema10 && closed && part("EMA 10", price(closed.ema10), "fast"),
      s.ema55 && closed && part("EMA 55", price(closed.ema55), "slow"),
      s.volume && b && part("Vol.", compact(b.volume), "muted"),
    ]
      .filter(Boolean)
      .join("");
    $("momentum-label").innerHTML = part("LazyBear", price(closed?.lb), signClass(closed?.lb));
    $("adx-label").innerHTML = part("ADX 14", fmt(closed?.adx), "adx");
    $("atr-label").innerHTML = part("ATR 14", price(closed?.atr), "atr");
  }

  trades(positions, history, market) {
    this.positions = positions;
    this.history = history;
    this.market = market;
    this.levels();
  }

  levels() {
    const all = this.current ? [...this.bars, this.current] : this.bars;
    const levels = [],
      markers = [];
    const marker = (p, ms, closing) => {
      if (!ms || !all.length || ms < all[0].time * 1000 || ms > all.at(-1).end) return;
      const bar = all.find((b) => b.time * 1000 <= ms && ms <= b.end);
      if (!bar) return;
      const buy = (p.side === "long") !== closing;
      markers.push({
        time: bar.time,
        position: buy ? "belowBar" : "aboveBar",
        shape: buy ? "arrowUp" : "arrowDown",
        color: buy ? this.c.green : this.c.red,
        size: 0.85,
        text: closing ? "Salida" : (buy ? "Largo" : "Corto") + " " + tfLabel(p.tf),
      });
    };
    if (this.settings.levels && all.length) {
      for (const p of this.positions.filter((p) => p.symbol === this.symbol && p.market === this.market)) {
        const label = p.tf !== this.tf ? " " + tfLabel(p.tf) : "";
        levels.push([p.entry, "Entrada" + label, this.c.slow], [p.stop, "Stop" + label, this.c.red]);
        if (p.backup) levels.push([p.backup, "Bybit" + label, this.c.fast]);
        p.targets.forEach((tp, i) => {
          if (!tp.done) levels.push([tp.price, "TP" + (i + 1) + label, this.c.green]);
        });
        marker(p, p.opened, false);
      }
    }
    if (this.settings.trades) {
      for (const p of this.history.filter((p) => p.market === this.market && p.symbol === this.symbol)) {
        marker(p, p.opened, false);
        marker(p, p.closed, true);
      }
    }
    const key = JSON.stringify([levels, markers]);
    if (key === this.levelKey) return;
    this.levelKey = key;
    this.lines.forEach((line) => this.candles.removePriceLine(line));
    this.lines = levels
      .filter(([value]) => value > 0)
      .map(([price, title, color]) =>
        this.candles.createPriceLine({
          price,
          title,
          color,
          axisLabelVisible: true,
          lineWidth: 1,
          lineStyle: LineStyle.Dashed,
        }),
      );
    this.markerLayer.setMarkers(markers.sort((a, b) => a.time - b.time));
  }
}
