"""Vista de solo lectura del proceso. Solo se publican campos explícitos, nunca Config ni meta completos."""

import math
from typing import TYPE_CHECKING, Any

from bot.config import INTERVAL_MAP
from bot.notify.telegram import TelegramNotifier, close_reason
from bot.positions import exits
from bot.positions.models import Position
from bot.utils.helpers import normalize_ts_ms

if TYPE_CHECKING:
    from bot.app import App
    from bot.web.journal import Journal


def number(value: Any) -> float | None:
    try:
        n = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    return n if math.isfinite(n) else None


def _plan(app: "App", symbol: str) -> dict:
    dependencies = app.get_dependencies_for_symbol(symbol)
    root = app.get_entry_root(symbol)
    active = [tf for tf in INTERVAL_MAP if (symbol, tf) in app.stream_refs]
    roots = [tf for tf in active if tf in dependencies and (not root or tf == root)]
    frames = {}
    for tf in active:
        strategy = app.strategies[(symbol, tf)]
        cond = strategy.last_condition or {}
        closed = strategy.last_closed_at
        stale = (
            app.watch.missing_candles(closed, INTERVAL_MAP[tf])
            or app.kline_workers[(symbol, tf)].topic in app.watch.stale
        )
        # LazyBear devuelve cero mientras se llena la ventana. Todavía no es un color neutro.
        lb = strategy.lb
        warmup = max(0, lb.length_KC - len(lb.c), lb.length - len(lb.clong), 3 - len(strategy.adx_hist))
        missing = strategy.missing_conditions() if closed and not stale and not warmup else None
        frames[tf] = {
            "closed": closed,
            "signal": "BUY" if strategy.last_cond_long else "SELL" if strategy.last_cond_short else None,
            "regime": (strategy.regime or {}).get("direction"),
            "adx": number(strategy.adx.adx),
            "slope": cond.get("adx_trend"),
            "color": cond.get("lb_color") if not warmup else None,
            "description": cond.get("description") if not warmup else None,
            "waiting": list(cond.get("waiting_reasons") or []),
            "stale": stale,
            "warmup": warmup,
            "missing": missing,
            "close": number(cond.get("price_raw")),
            "ema10": number(cond.get("ema_fast_raw")),
            "ema55": number(cond.get("ema_slow_raw")),
            "adxHistory": [number(v) for v in strategy.adx_hist],
        }
    focus = roots[0] if roots else active[0] if active else None
    strategy = app.strategies.get((symbol, focus)) if focus else None
    return {
        "profile": app.get_symbol_dependency_profile(symbol) if active else None,
        "roots": {tf: dependencies[tf] for tf in roots},
        "frames": frames,
        "spark": list(strategy.hist_close)[-36:] if strategy else [],
        "fresh": app.watch.fresh(symbol),
    }


def _position(app: "App", pos: Position) -> dict:
    meta = pos.meta
    symbol, side = pos.symbol, pos.side
    market = meta.get("category") or app.cfg.market
    entry = number(meta.get("entry"))
    qty = number(meta.get("qty_remain", meta.get("qty")))
    sign = 1 if side == "long" else -1
    momentum = exits.is_momentum(meta)
    live = bool(meta.get("live"))
    targets = []
    if not momentum and entry:
        for i, default in ((1, 0.02), (2, 0.05)):
            key = f"tp{i}"
            pct = float(meta.get(f"{key}_pct") or meta.get(f"TP{i}_PCT") or default)
            targets.append(
                {
                    "price": entry * (1 + sign * pct),
                    "done": bool(meta.get(f"{key}_done")),
                    "held": bool(meta.get(f"{key}_held")),
                }
            )
    # El stop clásico de spot solo se arma tras TP1, aunque ya haya un valor calculado.
    armed = momentum or market != "spot" or bool(meta.get("tp1_done"))
    stop = number(meta.get("trail_stop")) if armed else None
    last = app.last_prices.get(symbol) if app.watch.fresh(symbol) else None
    mark = liquidation = None
    if app.futures.active and not app.futures.pending:
        mark = app.futures.mark(symbol)
        book = app.futures.book
        if mark and not book.cross and symbol in book.contracts and qty:
            liquidation = book.margin(pos, mark).projected_price()
    price = mark if app.futures.active else last
    gross = pct_change = None
    if price and entry:
        pct_change = (price / entry - 1) * sign
        if qty is not None and market != "inverse":
            gross = (price - entry) * sign * qty
    guard = app._x_lock.get(symbol, {}).get("guard") or {}
    return {
        "symbol": symbol,
        "tf": meta.get("interval"),
        "market": market,
        "side": side,
        "live": live,
        "paused": live != app.cfg.execute_orders or exits.on_hold(meta) or symbol not in app.symbol_refs,
        "pending": bool(meta.get("execution_unconfirmed") or meta.get("stop_hit") or meta.get("exit_due")),
        "opened": normalize_ts_ms(meta.get("entry_at_ms") or meta.get("entry_at")),
        "entry": entry,
        "price": price,
        "mark": mark,
        "qty": qty,
        "initial": number(meta.get("qty_init")),
        "pnl": gross,
        "change": pct_change,
        "funding": number(meta.get("funding_usdt")),
        "leverage": meta.get("leverage"),
        "margin": meta.get("margin"),
        "liquidation": liquidation,
        "stop": stop,
        "backup": number(guard.get("price")) if live else None,
        "targets": targets,
        "exit": exits.LAZYBEAR if momentum else exits.CLASSIC,
        "tight": bool(meta.get("exit_tight")),
    }


def _closed(event: dict) -> dict:
    meta = event.get("meta") or {}
    return {
        "symbol": event.get("symbol"),
        "market": meta.get("category"),
        "tf": meta.get("interval"),
        "side": event.get("side"),
        "live": bool(meta.get("live")),
        "opened": normalize_ts_ms(meta.get("entry_at_ms") or meta.get("entry_at")),
        "closed": normalize_ts_ms(event.get("effective_ms") or meta.get("exit_at")),
        "entry": number(event.get("entry")),
        "exit": number(event.get("exit")),
        "qty": number(meta.get("qty_init", event.get("qty"))),
        "pnl": number(event.get("pnl_net")),
        "reason": close_reason(event.get("reason", ""), meta),
    }


def snapshot(app: "App", journal: "Journal") -> dict:
    """No crea gestores, no toca saldo y nunca consulta la cuenta o la base de datos."""
    cfg = app.cfg
    tg = app.notifier if isinstance(app.notifier, TelegramNotifier) else None
    cid = cfg.tg_admin_chat_id if tg else 0
    private = not tg or bool(cid)
    manager = app.pm_by_user.get(cid) if private else None
    positions = [_position(app, p) for p in manager.list_open()] if manager else []
    recent = list(manager.recent_closes) if manager else []
    refs = {e.get("reference") for e in recent}
    if app.paper:
        recent.extend(e for e in journal.previous_closes if e.get("reference") not in refs)

    plans = {sym: _plan(app, sym) for sym in app._active_symbols if sym in app.symbol_refs}
    balance = None
    if private and app._paper_active() and not any(p["live"] for p in positions):
        balance = getattr(app, "_paper_balance", cfg.fake_capital_usdt)
    paper = app.paper
    return {
        "bot": {
            "symbols": app._active_symbols.copy(),
            "intervals": list(INTERVAL_MAP),
            "market": cfg.market,
            "testnet": cfg.bybit_testnet,
            "execution": cfg.execute_orders,
            "automatic": cfg.auto_open_positions,
            "direction": tg.user_modes.get(cid, cfg.trade_direction) if tg else cfg.trade_direction,
            "profile": cfg.dependency_profile,
            "balance": balance,
            "persistent": bool(paper),
            "paused": bool(
                paper and (not paper.ready.is_set() or not paper.db.available.is_set() or paper.db.failed.is_set())
            ),
            "pending": app.futures.active and app.futures.pending,
            "stale": len(app.watch.stale),
            "telegram": ("enabled" if cid else "shared") if tg else "off",
            "journalStored": journal.stored,
        },
        "plans": plans,
        "positions": positions,
        "history": [_closed(e) for e in recent[:100]],
    }
