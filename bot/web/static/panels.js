import {
  $,
  compact,
  esc,
  finite,
  fmt,
  icon,
  marketName,
  modeName,
  pair,
  pct,
  price,
  put,
  sideName,
  signClass,
  signed,
  svg,
  tfLabel,
  time,
  unit,
} from "./ui.js";

const regime = (key) =>
  ({ UP: "Alcista", DOWN: "Bajista", TRANSITION: "Transición", RANGE: "Rango" })[key] ?? "—";
const arrow = (key) => ({ "+": "↗", "-": "↘", "≈": "→" })[key] ?? "";
const color = (value) => (value?.startsWith("Verde") ? "up" : value?.startsWith("Rojo") ? "down" : "");
const badge = (text, cls = "") => `<span class="badge ${cls}">${text}</span>`;
const tag = (text, cls = "") => `<span class="tag ${cls}">${text}</span>`;
const kv = (label, value) => `<div class="kv"><span>${label}</span><b>${value}</b></div>`;
const empty = (name, title, copy) =>
  `<div class="empty">${svg(name)}<strong>${title}</strong><p>${copy}</p></div>`;
const selectAttrs = (symbol, tf = "") => `data-symbol="${esc(symbol)}" data-interval="${esc(tf)}"`;
const ticker = (symbol, tf) =>
  `<button class="ticker-btn" ${selectAttrs(symbol, tf)}>${icon(symbol)}${pair(symbol)}<small>${tfLabel(tf)}</small></button>`;

function signal(frame) {
  if (!frame) return tag("Sin plan");
  if (!frame.closed) return tag("Cargando");
  if (frame.stale) return tag("Atrasado", "warn");
  if (frame.signal === "BUY") return tag("Largo", "up");
  if (frame.signal === "SELL") return tag("Corto", "down");
  return tag("En espera");
}

function spark(values, change) {
  if (values.length < 2) return "";
  const lo = Math.min(...values),
    span = Math.max(...values) - lo;
  const points = values
    .map(
      (v, i) =>
        `${((i / (values.length - 1)) * 70).toFixed(1)},${span ? (23 - 21 * ((v - lo) / span)).toFixed(1) : 13}`,
    )
    .join(" ");
  return `<svg aria-hidden="true" class="spark ${signClass(change)}" viewBox="0 0 70 26" preserveAspectRatio="none">
    <polyline points="${points}" stroke="currentColor" fill="none" stroke-width="1.45" stroke-linejoin="round" stroke-linecap="round" vector-effect="non-scaling-stroke" />
  </svg>`;
}

export class Markets {
  constructor() {
    this.rows = new Map();
    this.tracked = false;
    this.sort = null;
    this.dir = 1;
    this.data = null;
    $("search-markets").onclick = () => {
      $("market-find").hidden = !$("market-find").hidden;
      $("market-query").value = "";
      if (!$("market-find").hidden) $("market-query").focus();
      this.render();
    };
    $("market-query").oninput = () => this.render();
    $("filter-markets").onclick = () => {
      this.tracked = !this.tracked;
      $("filter-markets").setAttribute("aria-pressed", String(this.tracked));
      this.render();
    };
    document.querySelectorAll("[data-sort]").forEach(
      (button) =>
        (button.onclick = () => {
          const field = button.dataset.sort;
          if (this.sort === field) {
            this.dir *= -1;
            if (this.dir === (field === "symbol" ? 1 : -1)) this.sort = null;
          } else {
            this.sort = field;
            this.dir = field === "symbol" ? 1 : -1;
          }
          document.querySelectorAll("[data-sort]").forEach((el) => {
            el.classList.toggle("selected", el.dataset.sort === this.sort);
            el.querySelector("svg use").setAttribute(
              "href",
              "/assets/vendor/icons.svg#" +
                (el.dataset.sort === this.sort
                  ? this.dir === 1
                    ? "arrow-up"
                    : "arrow-down"
                  : "arrow-up-down"),
            );
          });
          this.render();
        }),
    );
  }

  render(data = this.data) {
    if (!data?.bot) return;
    this.data = data;
    const { bot, symbol, quotes, positions, plans } = data;
    const query = $("market-query").value.trim().toUpperCase().replace("/", "");
    const symbols = bot.symbols.filter((sym) => sym.includes(query) && (!this.tracked || plans[sym]));
    if (this.sort === "symbol") symbols.sort((a, b) => a.localeCompare(b) * this.dir);
    else if (this.sort)
      symbols.sort((a, b) => this.dir * ((quotes[a]?.[this.sort] ?? 0) - (quotes[b]?.[this.sort] ?? 0)));
    put($("market-count"), String(symbols.length));
    const list = $("watchlist");
    if (!symbols.length) {
      list.innerHTML = empty(
        "search",
        "Sin pares",
        this.tracked ? "Prueba a quitar el filtro de seguimiento." : "Prueba con otro símbolo.",
      );
      return;
    }
    const nodes = [];
    for (const sym of symbols) {
      const q = quotes[sym] || {},
        plan = plans[sym];
      let row = this.rows.get(sym);
      if (!row) {
        row = document.createElement("button");
        row.className = "market-row market";
        row.dataset.symbol = sym;
        row.innerHTML = `<span class="market-name">${icon(sym)}<span>${pair(sym)}</span><i></i></span>
          <span class="spark-box"></span><span class="number"></span><span class="number"></span>`;
        this.rows.set(sym, row);
      }
      const open = positions.some((p) => p.symbol === sym);
      row.classList.toggle("active", sym === symbol);
      row.classList.toggle("stale", !q.fresh);
      row.classList.toggle("has-pos", open);
      row.classList.toggle("tracked", Boolean(plan));
      row.setAttribute("aria-pressed", String(sym === symbol));
      row.title = open ? "Posición abierta" : plan ? "En seguimiento" : "Solo consulta";
      if (row.spark !== plan?.spark || row.color !== signClass(q.change)) {
        row.children[1].innerHTML = spark(plan?.spark ?? [], q.change);
        row.spark = plan?.spark;
        row.color = signClass(q.change);
      }
      put(row.children[2], price(q.price));
      put(row.children[3], pct(q.change), signClass(q.change));
      nodes.push(row);
    }
    if (nodes.length !== list.children.length || nodes.some((node, i) => list.children[i] !== node)) {
      list.replaceChildren(...nodes);
    }
  }
}

export function header(data) {
  const { bot, symbol, quotes, positions } = data;
  const q = quotes[symbol] ?? {};
  if ($("choose").dataset.name !== symbol) {
    $("choose").dataset.name = symbol;
    $("coin").innerHTML = icon(symbol);
    $("symbol").innerHTML = pair(symbol);
  }
  put($("last"), price(q.price));
  put($("change"), pct(q.change), signClass(q.change));
  put($("high"), price(q.high));
  put($("low"), price(q.low));
  put($("volume"), compact(q.volume));
  put(
    $("volume-label"),
    "Vol. 24 h" +
      (bot.market === "inverse" || !unit(symbol) ? "" : " (" + symbol.slice(0, -unit(symbol).length) + ")"),
  );
  put($("venue"), "Bybit · " + marketName(bot.market) + (bot.testnet ? " · Testnet" : ""));
  $("balance-box").hidden = !finite(bot.balance);
  put($("balance"), fmt(bot.balance));
  const sum = positions.reduce((acc, p) => acc + p.pnl, 0);
  const known =
    bot.telegram !== "shared" &&
    bot.market !== "inverse" &&
    positions.every((p) => finite(p.pnl) && unit(p.symbol) === "USDT");
  put(
    $("pnl"),
    known ? signed(sum, Math.abs(sum) > 0 && Math.abs(sum) < 0.01 ? 4 : 2) + " USDT" : "—",
    known ? signClass(sum) : "",
  );
  const hasLive = positions.some((p) => p.live);
  const text = bot.execution
    ? bot.testnet
      ? "Órdenes testnet"
      : "Órdenes reales"
    : hasLive
      ? "Órdenes en pausa"
      : bot.automatic
        ? "Simulación"
        : "Solo señales";
  $("mode").classList.toggle("live", bot.execution || hasLive);
  if ($("mode").textContent !== text)
    $("mode").innerHTML = svg(bot.execution || hasLive ? "radio" : "flask-conical") + text;
}

export function renderStrategy(data) {
  const { symbol, tf, plans, bot } = data;
  const plan = plans[symbol];
  const frames = plan?.frames || {},
    roots = Object.keys(plan?.roots || {});
  const root = roots.includes(tf) ? tf : roots[0];
  const f = frames[tf] || frames[root];
  const focus = frames[tf] ? tf : root;
  const a = f?.adx;
  const normalized = Math.min(100, Math.max(0, ((a || 0) / 60) * 100));
  const confirmations = (plan?.roots[root] || [])
    .map(
      (k) =>
        `<button class="confirm" ${selectAttrs(symbol, k)}>${tfLabel(k)} ${signal(frames[k])}${svg("chevron-right")}</button>`,
    )
    .join("");
  const note = f?.waiting?.join(" · ") || f?.description;
  put($("profile"), plan?.profile || "Sin plan");
  const indicatorData = f
    ? `
    <div class="strat-lead">${ticker(symbol, focus)} ${signal(f)}</div>
    <div class="facts">
      ${kv("Régimen", regime(f.regime))}
      ${kv("LazyBear", `<span class="${color(f.color)}">${esc(f.color || "—")}</span>`)}
      <div class="adx-meter">
        ${kv("ADX 14", `<span class="adx number">${fmt(a)} ${arrow(f.slope)}</span>`)}
        <div class="gauge" title="El filtro de fuerza exige un ADX superior a 23 y hasta 34"><div></div>
          <i style="left:${normalized}%" ${finite(a) ? "" : "hidden"}></i>
          <span>23</span><span>34</span>
        </div>
      </div>
      ${root ? `<div class="entry-row">Entrada ${tfLabel(root)} ${confirmations ? `<span>${svg("arrow-right")} Confirma</span> ${confirmations}` : signal(frames[root])}</div>` : ""}
      ${!frames[tf] ? `<p class="note">${tfLabel(tf)} es solo de consulta. Se muestra el plan de ${tfLabel(root)}.</p>` : ""}
      ${note ? `<p class="note">${esc(note)}</p>` : ""}
    </div>`
    : empty(
        "activity",
        "Solo consulta",
        bot.telegram === "off"
          ? "No hay una estrategia activa para este par e intervalo."
          : "Activa un plan en el menú Operar de Telegram para seguir este par.",
      );
  const extra = `<section class="bot-summary">
    <h3>Sesión del bot</h3>
    ${kv("Mercado", "Bybit · " + marketName(bot.market))}
    ${kv("Dirección", modeName(bot.direction))}
    ${finite(bot.balance) ? kv("Saldo simulado", fmt(bot.balance) + " USDT") : ""}
    ${kv("Posiciones", data.positions.length)}
    ${kv("Pares en seguimiento", Object.keys(plans).length)}
    <button class="text-btn" data-dialog="details">Detalles y preferencias ${svg("chevron-right")}</button>
  </section>`;
  const panel = $("strategy");
  const view = indicatorData + extra;
  if (panel.view !== view) {
    panel.innerHTML = view;
    panel.view = view;
  }
}

function table(columns, rows) {
  return `<table><thead><tr>${columns.map((c) => `<th scope="col">${c || '<span class="sr-only">Detalles</span>'}</th>`).join("")}</tr></thead>
  <tbody>${rows
    .map(
      ({ values, symbol, tf, detail }) => `<tr ${selectAttrs(symbol, tf)}>
  ${values.map((v, i) => `<td data-label="${columns[i]}">${v}</td>`).join("")}
  ${detail != null ? `<td class="detail-cell"><button class="icon-button" data-position="${detail}" aria-label="Detalles de ${esc(symbol)}">${svg("chevron-right")}</button></td>` : ""}
  </tr>`,
    )
    .join("")}</tbody></table>`;
}

function positionCells(p) {
  return [
    ticker(p.symbol, p.tf),
    badge(sideName(p.side), p.side === "long" ? "up" : "down") +
      (p.leverage ? " " + esc(p.leverage) + "×" : "") +
      (p.paused || p.pending ? tag(p.pending ? "Pendiente" : "Pausa", "warn") : ""),
    price(p.entry),
    price(p.price),
    fmt(p.qty, 10, 0),
    price(p.stop),
    `<span class="${signClass(p.pnl)}">${signed(p.pnl, 4)} ${esc(unit(p.symbol))}</span>`,
    `<span class="${signClass(p.change)}">${pct(p.change)}</span>`,
  ];
}

// Un cambio de precio nunca sustituye los botones de la fila ni su foco.
export function refreshPositions(data) {
  const panel = $("records");
  const rows = panel.querySelectorAll("tbody tr");
  const same =
    rows.length &&
    rows.length === data.positions.length &&
    data.positions.every((p, i) => rows[i].dataset.symbol === p.symbol && rows[i].dataset.interval === p.tf);
  if (!same) {
    panel.innerHTML = records("positions", data);
    return;
  }
  rows.forEach((row, i) => {
    const values = positionCells(data.positions[i]);
    for (let k = 1; k < values.length; k++) {
      if (row.cells[k].innerHTML !== values[k]) row.cells[k].innerHTML = values[k];
    }
  });
}

export function records(tab, data) {
  const { positions, history, plans, bot } = data;
  if (tab === "positions") {
    if (bot.telegram === "shared")
      return empty(
        "lock-keyhole",
        "Sesión compartida",
        "Define TG_ADMIN_CHAT_ID para consultar una única cartera privada.",
      );
    if (!positions.length)
      return empty(
        "layers",
        "Sin posiciones abiertas",
        bot.automatic
          ? "Las entradas aparecerán aquí y en el gráfico cuando el bot las registre."
          : "Este bot solo emite señales. El registro automático de posiciones está apagado.",
      );
    return table(
      ["Par", "Lado", "Entrada", "Actual", "Cantidad", "Stop", "PnL bruto", "Variación", ""],
      positions.map((p, i) => ({
        symbol: p.symbol,
        tf: p.tf,
        detail: i,
        values: positionCells(p),
      })),
    );
  }
  if (tab === "plans") {
    if (!Object.keys(plans).length)
      return empty(
        "activity",
        "Sin planes activos",
        bot.telegram !== "off"
          ? "Usa Operar en el chat de Telegram. Consultar el gráfico no activa un plan."
          : "Esperando suscripciones del bot.",
      );
    const rows = [];
    for (const [sym, plan] of Object.entries(plans)) {
      const roots = Object.keys(plan.roots);
      const intervals = Object.keys(plan.frames);
      for (const tf of roots.length ? roots : [intervals[0]]) {
        const f = plan.frames[tf];
        const deps = plan.roots[tf] || [];
        rows.push({
          symbol: sym,
          tf,
          values: [
            ticker(sym, tf || ""),
            esc(plan.profile || (intervals.length ? "Seguimiento" : "Alertas")),
            roots.length ? tfLabel(tf) : "—",
            deps
              .map(
                (d) =>
                  `<button class="tf-chip" ${selectAttrs(sym, d)} title="${tfLabel(d)} · ${plan.frames[d]?.signal || "Sin confirmación"}">${tfLabel(d)}<i class="${!plan.frames[d] || plan.frames[d].stale ? "warn" : plan.frames[d].signal === "BUY" ? "up" : plan.frames[d].signal ? "down" : ""}"></i></button>`,
              )
              .join("") || "—",
            regime(f?.regime),
            `<span class="number">${fmt(f?.adx)} <span class="${f?.slope === "+" ? "up" : f?.slope === "-" ? "down" : ""}">${arrow(f?.slope)}</span></span>`,
            `<span class="${color(f?.color)}">${esc(f?.color || "—")}</span>`,
            signal(f),
          ],
        });
      }
    }
    return table(
      ["Par", "Perfil", "Entrada", "Confirma", "Régimen", "ADX 14", "LazyBear", "Condición"],
      rows,
    );
  }
  if (!history.length)
    return empty(
      "history",
      "Aún no hay cierres",
      "Al cerrar una posición verás su resultado neto y el motivo de salida.",
    );
  return table(
    ["Par", "Lado", "Entrada", "Salida", "Cierre UTC", "Motivo", "PnL neto"],
    history.map((p) => ({
      symbol: p.symbol,
      tf: p.tf,
      values: [
        ticker(p.symbol, p.tf),
        sideName(p.side),
        price(p.entry),
        price(p.exit),
        time(p.closed, true),
        esc(p.reason || "—"),
        `<span class="${signClass(p.pnl)}">${signed(p.pnl, 4)} ${esc(unit(p.symbol))}</span>`,
      ],
    })),
  );
}

export function messageLog(data) {
  const { bot, messages } = data;
  const q = $("message-query").value.toLocaleLowerCase().trim();
  const subset = messages.filter(
    (m) => !q || m.text.toLocaleLowerCase().includes(q) || m.kind.toLocaleLowerCase().includes(q),
  );
  const log = $("message-log");
  put($("message-count"), `${subset.length} ${subset.length === 1 ? "envío" : "envíos"}`);
  $("message-query").disabled = !messages.length;
  if (!subset.length) {
    let title = "Sin envíos todavía",
      copy = "Aquí aparecerán los mensajes y pies de foto confirmados por Telegram.";
    if (q) {
      title = "Sin resultados";
      copy = "Prueba con otra palabra o símbolo.";
    } else if (bot.telegram === "off") {
      title = "Telegram desactivado";
      copy =
        "Esta sesión funciona en consola. Abre el monitor del proceso que usa Telegram para ver sus mensajes.";
    } else if (bot.telegram === "shared") {
      title = "Chat compartido";
      copy = "Configura TG_ADMIN_CHAT_ID para mostrar los envíos del administrador.";
    }
    log.innerHTML = empty("send", title, copy);
    return;
  }
  const expanded = new Set([...log.querySelectorAll("details[open]")].map((node) => node.dataset.id));
  const offset = log.scrollTop;
  const height = log.scrollHeight;
  log.innerHTML = subset
    .map((m) => {
      const lines = m.text.trim().split("\n");
      return `<details data-id="${esc(m.id)}" ${expanded.has(m.id) ? "open" : ""}>
      <summary><time>${time(m.at, true)}</time><span class="tag">${m.channel ? "Canal · " : ""}${esc(m.kind)}</span>
      <span class="subject">${esc(lines[0] || "Adjunto sin texto")}</span>${svg("chevron-down")}</summary>
      <div class="message-body"><span>${time(m.at)} UTC · ${m.channel ? "Canal" : "Chat privado"} · ${esc(m.kind)}</span>
      <p>${esc(m.text || "Adjunto sin texto")}</p></div></details>`;
    })
    .join("");
  if (offset > 0) log.scrollTop = Math.max(0, offset + log.scrollHeight - height);
}

export function positionDetail(p) {
  if (!p) return empty("history", "Posición cerrada", "Consulta el historial.");
  return `<div class="position-title">${ticker(p.symbol, p.tf)}${badge(sideName(p.side), p.side === "long" ? "up" : "down")}</div>
    ${kv("Apertura", time(p.opened, true) + " UTC")}
    ${kv("Mercado", marketName(p.market) + " · " + (p.live ? "Orden de Bybit" : "Simulación"))}
    ${p.leverage ? kv("Apalancamiento", esc(p.leverage) + "×" + (p.margin === "isolated" ? " · Aislado" : p.margin === "cross" ? " · Cruzado" : "")) : ""}
    ${kv("Precio de entrada", price(p.entry))}
    ${kv(p.mark ? "Precio de marca" : "Último precio", price(p.price))}
    ${kv("Cantidad inicial", fmt(p.initial, 10, 0))}
    ${kv("Cantidad abierta", fmt(p.qty, 10, 0))}
    ${kv("PnL bruto abierto", signed(p.pnl, 6) + " " + esc(unit(p.symbol)))}
    ${kv("Salida", p.exit === "classic" ? "Clásica" : p.tight ? "LazyBear · Stop ajustado" : "LazyBear + ATR")}
    ${kv("Stop del bot", price(p.stop))}
    ${p.targets.map((t, i) => kv("TP" + (i + 1), price(t.price) + (t.held ? " · Retenido" : t.done ? " · Alcanzado" : ""))).join("")}
    ${p.backup ? kv("Stop en Bybit", price(p.backup)) : ""}
    ${p.liquidation ? kv("Liquidación estimada", price(p.liquidation)) : ""}
    ${finite(p.funding) ? kv("Financiación", signed(p.funding, 6) + " USDT") : ""}
    <p class="note">El PnL abierto solo mide el tramo pendiente, antes de comisiones y financiación. La variación es la del precio sin apalancamiento.</p>`;
}
