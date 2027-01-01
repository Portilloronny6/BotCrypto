import { PriceChart, defaults, indicators } from "./chart.js";
import {
  $,
  duration,
  esc,
  finite,
  fmt,
  icon,
  marketName,
  mobile,
  modeName,
  pair,
  preference,
  price,
  put,
  save,
  svg,
  tfLabel,
  time,
} from "./ui.js";
import {
  Markets,
  header,
  messageLog,
  planDetail,
  positionDetail,
  records,
  refreshPositions,
  renderStrategy,
} from "./panels.js";

// Algunas VPN dejan muda, sin cerrarla, una conexión que solo escucha. Un envío periódico
// la mantiene. Un latido del servidor no basta porque se pierde en esa misma bajada.
const PING_EVERY = 2000;
const SILENCE_LIMIT = 6000;
const OPENING_LIMIT = 15000;

const tg = window.Telegram?.WebApp;
const inTelegram = Boolean(tg?.initData);
const settings = { ...defaults, log: false, ...preference("chart", {}) };
const data = {
  bot: null,
  symbol: null,
  tf: null,
  quotes: {},
  positions: [],
  plans: {},
  history: [],
  messages: [],
};
let plot,
  tab,
  token = "",
  socket,
  retry,
  pulse,
  attempts = 0,
  unread = false;
let connected = false,
  offset = 0,
  lastAt = 0,
  chartStatus = "loading",
  waiting = null;
let canPair = false,
  pairingLogin = false,
  allowPassword = false;
const markets = new Markets();
const dialog = $("dialog");
const inPage = (name) => document.body.dataset.page === name;

for (const el of document.querySelectorAll("i[data-icon]")) el.outerHTML = svg(el.dataset.icon);

function theme(mode) {
  const dark = mode === "dark",
    color = dark ? "#0c1017" : "#f4f6fa";
  document.documentElement.dataset.theme = mode;
  document.querySelector('meta[name="theme-color"]').content = color;
  $("theme").innerHTML = svg(dark ? "sun" : "moon");
  plot?.theme();
  if (inTelegram && tg.isVersionAtLeast("6.9")) {
    tg.setHeaderColor(color);
    tg.setBackgroundColor(color);
    if (tg.isVersionAtLeast("7.10")) tg.setBottomBarColor(color);
  }
  save("theme", mode);
}
theme(preference("theme", "dark"));

function back() {
  if (dialog.open) dialog.close();
  else if (document.body.dataset.expanded) expand("");
  else page("chart");
}
function syncTelegramControls() {
  if (!inTelegram) return;
  if (tg.isVersionAtLeast("6.1")) {
    if (dialog.open || document.body.dataset.expanded || !inPage("chart")) tg.BackButton.show();
    else tg.BackButton.hide();
  }
  // Reservar el arrastre vertical para el gráfico solo mientras esté visible.
  if (tg.isVersionAtLeast("7.7")) {
    const allowSwipes = dialog.open || $("canvas").offsetHeight === 0;
    if (allowSwipes !== tg.isVerticalSwipesEnabled) {
      if (allowSwipes) tg.enableVerticalSwipes();
      else tg.disableVerticalSwipes();
    }
  }
}
if (inTelegram) {
  document.body.classList.add("mini");
  tg.ready();
  tg.expand();
  if (tg.isVersionAtLeast("6.1")) tg.BackButton.onClick(back);
}

function expand(name) {
  const mode = document.body.dataset.expanded === name ? "" : name;
  document.body.dataset.expanded = mode;
  for (const id of ["chart", "ledger"]) {
    const button = $("expand-" + id);
    button.innerHTML = svg(mode === id ? "minimize-2" : "maximize-2");
    button.title = (mode === id ? "Reducir " : "Ampliar ") + (id === "chart" ? "gráfico" : "actividad");
    button.setAttribute("aria-label", button.title);
  }
  syncTelegramControls();
}

function page(name) {
  document.body.dataset.page = name;
  document
    .querySelectorAll("nav button")
    .forEach((el) => el.setAttribute("aria-current", el.dataset.page === name ? "page" : "false"));
  if (name === "telegram") setTab("telegram");
  if (name === "trades" && tab === "telegram") setTab(data.positions.length ? "positions" : "plans");
  syncTelegramControls();
  if (name === "chart") requestAnimationFrame(() => plot?.placeLabels());
}

function setTab(next) {
  tab = next;
  document
    .querySelectorAll(".tabs button")
    .forEach((el) => el.setAttribute("aria-pressed", String(el.dataset.tab === tab)));
  $("records").hidden = tab === "telegram";
  $("messages").hidden = tab !== "telegram";
  if (tab === "telegram") {
    unread = false;
    messageLog(data);
  } else {
    $("records").innerHTML = records(tab, data);
    $("records").scrollTop = 0;
    $("records").scrollLeft = 0;
  }
  refreshBadges();
}

function refreshBadges() {
  put($("position-count"), String(data.positions.length));
  put(
    $("plan-count"),
    String(Object.values(data.plans).reduce((n, p) => n + Object.keys(p.roots).length, 0)),
  );
  $("position-badge").hidden = !data.positions.length;
  put($("position-badge"), String(data.positions.length));
  document.querySelectorAll(".unread").forEach((el) => (el.hidden = !unread));
}

function updateControls() {
  document
    .querySelectorAll("[data-tf]")
    .forEach((el) => el.setAttribute("aria-pressed", String(el.dataset.tf === data.tf)));
  const extra = ![...document.querySelectorAll(".intervals [data-tf]")].some(
    (el) => el.dataset.tf === data.tf && getComputedStyle(el).display !== "none",
  );
  put($("more-tf").querySelector("span"), extra ? tfLabel(data.tf) : "");
  $("more-tf").setAttribute("aria-pressed", String(extra));
  document
    .querySelectorAll("[data-scale]")
    .forEach((el) => el.setAttribute("aria-pressed", String(settings.log === (el.dataset.scale === "log"))));
  $("log-mobile").setAttribute("aria-pressed", String(settings.log));
}

function clock() {
  const now = Date.now() + offset;
  put($("clock"), time(now) + " UTC");
  const end = plot?.current?.end;
  put($("remaining"), connected && finite(end) ? duration(end + 1 - now) : "—");
  const timer = $("pair-time");
  if (timer) {
    const remaining = Number(timer.dataset.expires) - Date.now();
    if (remaining > 0) put(timer, "Válido durante " + duration(remaining));
    else {
      put($("pair-code"), "Caducó");
      put(timer, "Genera un nuevo código para volver a intentarlo.");
    }
  }
}
setInterval(clock, 1000);

function showStatus() {
  if (!data.bot) return;
  const { bot, symbol, tf, plans, quotes } = data;
  const dim = !connected || !quotes[symbol]?.fresh;
  const notice = !connected
    ? "Reconectando"
    : bot.paused
      ? "Bot en pausa"
      : bot.pending
        ? "Valoración pendiente"
        : bot.stale || dim
          ? "Datos atrasados"
          : "Bot activo";
  $("status").classList.toggle("warning", notice !== "Bot activo");
  put($("status-text"), notice);
  const state = !connected ? "offline" : chartStatus;
  const warnings = {
    loading: "Cargando",
    unavailable: "Sin histórico",
    stale: "Datos atrasados",
    gap: "Recuperando velas",
    connecting: "Conectando",
    offline: "Desconectado",
  };
  $("feed-status").classList.toggle("warning", state !== "live" || dim);
  put($("feed-status").lastElementChild, warnings[state] || (dim ? "Precio atrasado" : "En vivo"));
  put($("source"), plans[symbol]?.frames[tf] ? "En seguimiento" : "Solo consulta");
  $("chart-empty").hidden = Boolean(plot?.bars.length || plot?.current);
  put(
    $("chart-empty"),
    state === "unavailable" ? "Bybit no devolvió velas. Reintentando…" : "Cargando velas de Bybit…",
  );
  const warning = !connected
    ? "Reconectando al bot. Los últimos datos pueden estar desactualizados."
    : bot.paused
      ? "La simulación espera a PostgreSQL."
      : bot.pending
        ? "Hay datos de financiación o margen pendientes."
        : bot.stale
          ? `${bot.stale} canales de Bybit con retraso.`
          : "";
  $("offline").hidden = !warning;
  put($("offline"), warning);
}

function select(symbol, tf) {
  if (!data.bot?.symbols.includes(symbol)) return;
  const interval = data.bot.intervals.includes(tf) ? tf : data.tf;
  const changed = data.symbol !== symbol || data.tf !== interval;
  dialog.close();
  if (document.body.dataset.expanded === "ledger") expand("");
  page("chart");
  if (!changed) return;
  data.symbol = symbol;
  data.tf = interval;
  waiting = { symbol, tf: interval };
  chartStatus = "loading";
  plot.select(symbol, interval);
  if (socket?.readyState === WebSocket.OPEN) socket.send(JSON.stringify(waiting));
  updateControls();
  markets.render(data);
  header(data);
  renderStrategy(data);
  showStatus();
}

function accept(frame) {
  const before = data.bot;
  connected = true;
  lastAt = Date.now();
  offset = frame.at - lastAt;
  attempts = 0;
  if (frame.bot) {
    if (before && before.market !== frame.bot.market) {
      waiting = null;
      plot.select(null, "15m");
    }
    if (waiting && !frame.bot.symbols.includes(waiting.symbol)) waiting = null;
  }
  if (frame.quotes) Object.assign(data.quotes, frame.quotes);
  for (const key of ["bot", "plans", "positions", "history"]) {
    if (key in frame) data[key] = frame[key];
  }
  if (frame.messages) {
    const known = new Set(data.messages.map((m) => m.id));
    const incoming = frame.messages.filter((m) => !known.has(m.id));
    data.messages = frame.resetMessages ? frame.messages : [...incoming, ...data.messages].slice(0, 200);
    if (
      before &&
      !frame.resetMessages &&
      incoming.length &&
      (tab !== "telegram" || (mobile.matches && !inPage("telegram")))
    )
      unread = true;
  }
  const selected = frame.chart;
  if (selected && (!waiting || (selected.symbol === waiting.symbol && selected.tf === waiting.tf))) {
    waiting = null;
    data.symbol = selected.symbol;
    data.tf = selected.tf;
    chartStatus = selected.status;
    plot.select(data.symbol, data.tf);
    if (frame.bars) plot.data(frame.bars, frame.current);
    else if (frame.patchBars) plot.patch(frame.patchBars, frame.current);
    else if ("current" in frame) plot.update(frame.current);
  }
  if (!data.symbol || !data.bot) return;
  $("app").inert = false;
  if (frame.positions || frame.history || frame.bot)
    plot.trades(data.positions, data.history, data.bot.market);
  if (frame.bot || frame.bars) updateControls();
  if (frame.quotes || frame.bot || frame.positions || frame.plans) {
    header(data);
    markets.render(data);
  }
  if (frame.bot || frame.plans || frame.positions || frame.bars) renderStrategy(data);
  if (!tab) setTab(data.positions.length ? "positions" : "plans");
  else if (tab === "positions" && frame.positions) refreshPositions(data);
  else if ((tab === "plans" && frame.plans) || (tab === "history" && frame.history)) {
    $("records").innerHTML = records(tab, data);
  } else if (tab === "telegram" && (frame.bot || frame.messages)) messageLog(data);
  if (frame.positions && dialog.open && dialog.dataset.position) {
    const position = data.positions.find((p) => positionId(p) === dialog.dataset.position);
    $("dialog-body").innerHTML = positionDetail(position);
  }
  if (dialog.open && dialog.dataset.plan && (frame.plans || before?.direction !== data.bot.direction)) {
    $("dialog-body").innerHTML = planDetail(data, dialog.dataset);
  }
  refreshBadges();
  showStatus();
  clock();
}

function gate(message, password = false, reconnect = false) {
  $("gate").hidden = false;
  $("app").hidden = true;
  $("app").inert = true;
  dialog.close();
  syncTelegramControls();
  $("gate-description").textContent = message;
  $("login").hidden = !password;
  $("retry").hidden = !reconnect;
  if (password) $("password").focus();
}

async function authenticate(password) {
  clearTimeout(retry);
  try {
    const body = password
      ? { ...(allowPassword && { password }), ...(pairingLogin && { code: password }) }
      : { initData: inTelegram ? tg.initData : "" };
    const request = await fetch("/api/session", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    if (request.status === 429) return gate("Demasiados intentos. Prueba en un minuto.", true);
    if (request.status === 403)
      return gate("Origen no autorizado. Abre el monitor desde el chat privado del bot.");
    const reply = await request.json();
    if (request.status === 401) {
      pairingLogin = reply.telegram && !inTelegram;
      allowPassword = reply.password;
      put(
        $("login-label"),
        pairingLogin
          ? allowPassword
            ? "Código temporal o contraseña"
            : "Código temporal"
          : "Contraseña de acceso",
      );
      $("password").autocomplete = pairingLogin ? "one-time-code" : "current-password";
      $("password").placeholder = pairingLogin ? "XXXX-XXXX-XXXX" : "";
      const hint = inTelegram
        ? "No se pudo validar la sesión. Vuelve a abrir Monitor desde el chat del administrador."
        : pairingLogin
          ? "Abre Monitor en el chat privado del bot. En Ajustes, pulsa «Vincular navegador» y escribe aquí el código."
          : "Acceso privado";
      return gate(
        password ? (pairingLogin ? "Acceso incorrecto o código caducado." : "Contraseña incorrecta.") : hint,
        pairingLogin || allowPassword,
      );
    }
    if (!request.ok || typeof reply.token !== "string") throw Error();
    token = reply.token;
    canPair = Boolean(reply.canPair);
    $("gate").hidden = true;
    $("app").hidden = false;
    plot ??= new PriceChart(settings);
    syncTelegramControls();
    connect();
  } catch (error) {
    console.error("No se pudo iniciar el monitor", error.name);
    gate("No se pudo conectar con el monitor.", false, true);
  }
}

// No espera la despedida del socket: por un camino cortado puede tardar o no llegar.
function lost(ws, code) {
  if (socket !== ws) return;
  socket = null;
  clearInterval(pulse);
  ws.close();
  connected = false;
  showStatus();
  if (code === 4003) {
    token = "";
    authenticate();
  } else {
    retry = setTimeout(connect, Math.min(15000, 1000 * 2 ** attempts++));
  }
}

function connect() {
  clearTimeout(retry);
  clearInterval(pulse);
  const ws = new WebSocket(
    (location.protocol === "https:" ? "wss:" : "ws:") + "//" + location.host + "/api/live",
  );
  socket = ws;
  lastAt = Date.now();
  // Abrir la conexión y recibir el histórico puede tardar más que una actualización.
  let limit = OPENING_LIMIT;
  pulse = setInterval(() => {
    if (Date.now() - lastAt > limit) lost(ws);
    else if (ws.readyState === WebSocket.OPEN) ws.send('{"ping":1}');
  }, PING_EVERY);
  ws.onopen = () => {
    ws.send(JSON.stringify({ token, compact: true }));
    if (data.symbol) {
      waiting = { symbol: data.symbol, tf: data.tf };
      ws.send(JSON.stringify(waiting));
    }
  };
  ws.onmessage = (event) => {
    if (socket !== ws) return;
    limit = SILENCE_LIMIT;
    accept(JSON.parse(event.data));
  };
  ws.onclose = (event) => lost(ws, event.code);
}

function positionId(p) {
  return [p.symbol, p.tf, p.opened, p.side].join("-");
}
function modal(name, index) {
  const { bot, plans, symbol, tf, positions } = data;
  if (!bot) return;
  delete dialog.dataset.position;
  delete dialog.dataset.plan;
  delete dialog.dataset.root;
  delete dialog.dataset.focus;
  let title, body;
  if (name === "indicators") {
    title = "Indicadores y niveles";
    body =
      indicators
        .map(
          ([key, label, subtitle, tone]) => `<label class="switch-row">
      <i class="swatch ${tone}"></i><span>${label}<small>${subtitle}</small></span>
      <input type="checkbox" role="switch" data-indicator="${key}" ${settings[key] ? "checked" : ""}>
    </label>`,
        )
        .join("") +
      `<p class="note">Los indicadores usan velas cerradas. El precio y el volumen de la vela abierta se actualizan en vivo.</p>`;
  } else if (name === "intervals") {
    title = "Temporalidad";
    body = `<div class="tf-grid">${bot.intervals.map((k) => `<button data-tf="${k}" aria-pressed="${k === tf}">${tfLabel(k)}${plans[symbol]?.frames[k] ? '<i class="dot"></i>' : ""}</button>`).join("")}</div>
      <p class="note">El punto marca los intervalos que sigue el bot. Cambiar de vista no modifica el plan.</p>`;
  } else if (name === "pairs") {
    title = "Elegir par";
    body = `<div class="search">${svg("search")}<input type="search" id="pair-query" aria-label="Buscar par" placeholder="Buscar par" autocomplete="off"></div>
      <div id="pairs">${bot.symbols
        .map(
          (sym) => `<button data-symbol="${esc(sym)}" class="pair-item ${sym === symbol ? "selected" : ""}">
      ${icon(sym)}<span>${pair(sym)}</span><span class="spacer"></span><span class="number">${price(data.quotes[sym]?.price)}</span>${svg("chevron-right")}</button>`,
        )
        .join("")}</div>
      <p id="no-pairs" class="note" hidden>No se encontró ese par.</p>`;
  } else if (name === "plan") {
    title = `Condiciones · ${index.plan}`;
    dialog.dataset.plan = index.plan;
    dialog.dataset.root = index.root;
    dialog.dataset.focus = index.focus;
    body = planDetail(data, dialog.dataset);
  } else if (name === "position") {
    const p = positions[index];
    if (!p) return;
    title = "Posición abierta";
    dialog.dataset.position = positionId(p);
    body = positionDetail(p);
  } else {
    title = "Detalles del bot";
    const dark = document.documentElement.dataset.theme === "dark";
    const rows = [
      ["Conexión", $("status-text").textContent],
      ["Mercado", "Bybit · " + marketName(bot.market)],
      ["Red", bot.testnet ? "Testnet" : "Principal"],
      ["Modo", $("mode").textContent],
      ["Dirección", modeName(bot.direction)],
      ["Pares seguidos", Object.keys(plans).length + " de " + bot.symbols.length],
      ["Posiciones abiertas", positions.length],
      ...(finite(bot.balance) ? [["Saldo simulado", fmt(bot.balance) + " USDT"]] : []),
      [
        "Registro de Telegram",
        bot.telegram === "off"
          ? "Desactivado"
          : bot.telegram === "shared"
            ? "Privado"
            : bot.journalStored
              ? "PostgreSQL"
              : "En memoria",
      ],
    ];
    body =
      rows.map(([k, v]) => `<div class="kv"><span>${k}</span><b>${esc(v)}</b></div>`).join("") +
      `<label class="switch-row">${svg("moon")}<span>Tema oscuro</span><input id="theme-toggle" type="checkbox" role="switch" ${dark ? "checked" : ""}></label>
        ${canPair ? `<button class="text-btn" id="pair-browser">${svg("external-link")} Vincular navegador</button>` : ""}
        <p class="note">Panel de solo lectura. Muestra las posiciones del bot y hasta 200 envíos de Telegram. Todos los horarios están en UTC.</p>
        <p class="credits">Gráficos de <a href="https://www.tradingview.com/" target="_blank" rel="noopener noreferrer">TradingView Lightweight Charts™</a><br>
        Copyright (с) 2025 TradingView, Inc. · <a href="/assets/vendor/NOTICE.txt" target="_blank" rel="noopener">Licencias</a></p>
        ${token ? `<button class="text-btn" id="logout">${svg("log-out")} Cerrar sesión</button>` : ""}`;
  }
  $("dialog-title").textContent = title;
  $("dialog-body").innerHTML = body;
  $("dialog-body").scrollTop = 0;
  dialog.showModal();
  syncTelegramControls();
  if (name === "pairs") {
    const input = $("pair-query");
    if (!mobile.matches) input.focus();
    input.oninput = () => {
      const search = input.value.toUpperCase().replace("/", "").trim();
      for (const button of $("pairs").children) button.hidden = !button.dataset.symbol.includes(search);
      $("no-pairs").hidden = Boolean($("pairs").querySelector("button:not([hidden])"));
    };
  }
}

async function pairBrowser(button) {
  button.disabled = true;
  try {
    const response = await fetch("/api/pair", {
      method: "POST",
      headers: { Authorization: "Bearer " + token },
    });
    if (!response.ok) throw Error();
    const { code, seconds } = await response.json();
    if (!dialog.open || !button.isConnected) return;
    put($("dialog-title"), "Vincular navegador");
    $("dialog-body").innerHTML = `<div class="pairing">
      <p>En tu equipo, abre <strong id="pair-url"></strong> e introduce este código de un solo uso.</p>
      <output id="pair-code"></output><small id="pair-time"></small>
      <p class="note">Mantén el código en privado. Da acceso al monitor y al registro de Telegram durante 12 horas o hasta que se recargue la página.</p>
      <button class="text-btn" id="pair-browser">${svg("refresh-cw")} Generar otro código</button>
    </div>`;
    put($("pair-url"), location.origin);
    put($("pair-code"), code.match(/.{4}/g).join("-"));
    $("pair-time").dataset.expires = Date.now() + seconds * 1000;
    clock();
  } catch {
    button.disabled = false;
    put(button, "No se pudo generar el código. Reintentar");
  }
}

function saveChart() {
  save("chart", settings);
  updateControls();
  plot?.apply();
}

document.addEventListener("click", async (event) => {
  const button = event.target.closest("button,tr[data-symbol]");
  if (!button) return;
  const d = button.dataset;
  if (d.tf) select(data.symbol, d.tf);
  else if (d.plan) modal("plan", d);
  else if (d.symbol) select(d.symbol, d.interval || data.tf);
  else if (d.page) page(d.page);
  else if (d.tab && data.bot) {
    if (document.body.dataset.expanded === "chart") expand("");
    setTab(d.tab);
    if (button.id === "telegram-shortcut" && document.body.dataset.expanded !== "ledger") expand("ledger");
  } else if (d.dialog) modal(d.dialog);
  else if (d.position != null) modal("position", Number(d.position));
  else if (d.scale || button.id === "log-mobile") {
    settings.log = d.scale ? d.scale === "log" : !settings.log;
    saveChart();
  } else if (button.id === "pair-browser") {
    await pairBrowser(button);
  } else if (button.id === "logout") {
    const old = socket;
    socket = null;
    clearTimeout(retry);
    clearInterval(pulse);
    old?.close();
    gate("Sesión cerrada.");
    try {
      await fetch("/api/session", {
        method: "DELETE",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ token }),
      });
    } finally {
      if (inTelegram) tg.close();
      else location.reload();
    }
  }
});

dialog.onchange = (event) => {
  const input = event.target;
  const key = input.dataset.indicator;
  if (key) {
    settings[key] = input.checked;
    saveChart();
  }
  if (input.id === "theme-toggle") theme(input.checked ? "dark" : "light");
};
dialog.onclick = (e) => {
  if (e.target === dialog) dialog.close();
};
dialog.onclose = () => {
  if (!dialog.open) $("dialog-body").replaceChildren();
  syncTelegramControls();
};
$("close").onclick = () => dialog.close();
$("expand-chart").onclick = () => expand("chart");
$("expand-ledger").onclick = () => expand("ledger");
$("theme").onclick = () => theme(document.documentElement.dataset.theme === "dark" ? "light" : "dark");
$("message-query").oninput = () => {
  $("message-log").scrollTop = 0;
  messageLog(data);
};
$("retry").onclick = () => authenticate();
$("login").onsubmit = (event) => {
  event.preventDefault();
  authenticate($("password").value);
  $("password").value = "";
};
window.addEventListener("keydown", (event) => {
  if (
    dialog.open ||
    event.target.tagName === "INPUT" ||
    event.ctrlKey ||
    event.metaKey ||
    event.altKey ||
    !plot
  )
    return;
  if (event.key === "Escape") back();
  if (event.key === "/") {
    event.preventDefault();
    modal("pairs");
  }
  if (event.key === "+" || event.key === "=") plot.zoom(0.78);
  if (event.key === "-") plot.zoom(1.28);
});
mobile.addEventListener("change", () => {
  expand("");
  page("chart");
  plot?.responsive();
});
window.addEventListener("resize", () => {
  if (data.tf) updateControls();
});
document.addEventListener("visibilitychange", () => {
  if (!document.hidden && connected && Date.now() - lastAt > SILENCE_LIMIT) lost(socket);
});
page("chart");
authenticate();
