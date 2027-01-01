export const $ = (id) => document.getElementById(id);
export const ADX_THRESHOLD = 23;
export const mobile = matchMedia("(max-width: 760px), (max-height: 600px) and (max-width: 1100px)");
export const svg = (name) =>
  `<svg class="icon" aria-hidden="true"><use href="/assets/vendor/icons.svg#${name}"/></svg>`;
export const esc = (value) =>
  String(value ?? "").replace(
    /[&<>"']/g,
    (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c],
  );
export const finite = (value) => Number.isFinite(value);
export const signClass = (value) => (value > 0 ? "up" : value < 0 ? "down" : "");
export const marketName = (key) => ({ spot: "Spot", linear: "Lineal", inverse: "Inverso" })[key] ?? "Bybit";
export const modeName = (key) => ({ BUY: "Largos", SELL: "Cortos", BOTH: "Ambas direcciones" })[key] ?? "—";
export const sideName = (key) => (key === "long" ? "Largo" : "Corto");
export const tfLabel = (tf) => ({ "1d": "1D", "1w": "1S" })[tf] || esc(tf);
export const unit = (symbol) => symbol.match(/USDT$|USDC$|USD$|BTC$|ETH$|EUR$/)?.[0] || "";
export const base = (symbol) => symbol.substring(0, symbol.length - unit(symbol).length) || symbol;
export const pair = (symbol) => `${esc(base(symbol))}<span class="quote-unit">${esc(unit(symbol))}</span>`;
const coinSet = new Set(
  "BTC ETH BNB DOGE XRP LTC SOL ADA AVAX DOT LINK SUI AAVE MNT KAS HBAR BCH NEAR PEPE TRX USDT USDC XLM OP UNI ATOM SHIB ARB ETC FIL".split(
    " ",
  ),
);

export function icon(symbol) {
  const name = base(symbol);
  return coinSet.has(name)
    ? `<svg class="coin" aria-hidden="true"><use href="/assets/vendor/icons.svg#coin-${name}"/></svg>`
    : `<span class="coin fallback" aria-hidden="true">${esc(name.slice(0, 2))}</span>`;
}

const formats = new Map();
export function fmt(value, digits = 2, min = digits) {
  if (!finite(value)) return "—";
  const key = digits * 100 + min;
  if (!formats.has(key)) {
    formats.set(
      key,
      new Intl.NumberFormat("en-US", { minimumFractionDigits: min, maximumFractionDigits: digits }),
    );
  }
  return formats.get(key).format(value);
}
export function precision(n) {
  const a = Math.abs(n);
  return a >= 100 ? 2 : a >= 10 ? 3 : a >= 1 ? 4 : a > 0 ? Math.min(12, 4 - Math.floor(Math.log10(a))) : 2;
}
export function price(n) {
  return finite(n) ? fmt(n, precision(n), 2) : "—";
}
export function signed(n, digits = 2) {
  return finite(n) ? (n > 0 ? "+" : "") + fmt(n, digits) : "—";
}
export function pct(n) {
  return finite(n) ? signed(n * 100) + "%" : "—";
}
export function compact(n) {
  if (!finite(n)) return "—";
  for (const [factor, suffix] of [
    [1e9, "B"],
    [1e6, "M"],
    [1e3, "K"],
  ]) {
    if (Math.abs(n) >= factor) return fmt(n / factor, 2, 0) + suffix;
  }
  return fmt(n, 2, 0);
}
export function time(ms, full = false) {
  if (!ms) return "—";
  const iso = new Date(ms).toISOString();
  return full ? `${iso.slice(8, 10)}/${iso.slice(5, 7)} ${iso.slice(11, 16)}` : iso.slice(11, 19);
}
export function duration(ms) {
  if (!finite(ms) || ms < 0) return "—";
  const s = Math.ceil(ms / 1000),
    pad = (n) => String(n).padStart(2, "0");
  if (s >= 86400) return `${Math.floor(s / 86400)}d ${pad(Math.floor(s / 3600) % 24)}h`;
  return (
    (s >= 3600 ? pad(Math.floor(s / 3600)) + ":" : "") + pad(Math.floor(s / 60) % 60) + ":" + pad(s % 60)
  );
}
export function put(node, value, color) {
  if (node.textContent !== value) node.textContent = value;
  if (color != null) {
    node.classList.toggle("up", color === "up");
    node.classList.toggle("down", color === "down");
  }
}
export function preference(key, fallback) {
  try {
    return JSON.parse(localStorage.getItem("botcrypto." + key)) ?? fallback;
  } catch {
    return fallback;
  }
}
export function save(key, value) {
  try {
    localStorage.setItem("botcrypto." + key, JSON.stringify(value));
  } catch {}
}
