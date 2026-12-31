"""Estado explícito de una simulación privada. No se serializan credenciales, clientes ni tareas."""

import math
from dataclasses import asdict, replace
from typing import TYPE_CHECKING, Any

from bot.alerts.manager import AlertRule
from bot.config import INTERVAL_MAP
from bot.notify.telegram import TelegramNotifier
from bot.strategy.realtime import StrategyRT

if TYPE_CHECKING:
    from bot.app import App

# Estos son los parámetros del ensayo, no los permisos ni las credenciales del proceso.
SETTINGS = (
    "market",
    "trade_direction",
    "futures_margin_mode",
    "futures_leverage",
    "order_pct",
    "order_qty",
    "order_usd",
    "fee_rate_spot",
    "fee_rate_linear",
    "tp1_pct",
    "tp2_pct",
    "tp1_frac",
    "tp2_frac",
    "trailing_type",
    "trail_pct",
    "chandelier_period",
    "chandelier_k",
    "ema55_trail_init_pct",
    "ema55_trail_pre_tp1_pct",
    "entry_clamp_pre_tp1_pct",
    "be_offset_pct",
    "dependency_profile",
    "use_trades_for_tpsl",
    "exit_mode",  # Las distancias en ATR siguen siempre al entorno.
)
FLAGS = (
    "prev_close",
    "last_closed_at",
    "_lb_prev",
    "_lb_greens_since_flip",
    "_lb_armed_by_darkred",
    "_lb_reds_since_flip",
    "_lb_armed_by_darkgreen",
    "close_long",
    "close_short",
    "last_cond_long",
    "last_cond_short",
    "last_condition",
    "regime",
    "strict_entry_lb",
    "weak_long_at",
    "weak_short_at",
)
HISTORY = ("adx_hist", "hist_close", "hist_high", "hist_low", "ema10_hist", "ema55_hist", "atr_hist", "adx_hist_long")
LB_HISTORY = ("h", "l", "c", "clong", "sqz")
INDICATORS = ("ema_fast", "ema_slow", "atr", "adx", "chandelier_atr")


def strategy_state(strategy: StrategyRT) -> dict:
    """Conserva las medias recursivas y las ventanas con toda su precisión."""
    return {
        "values": {k: getattr(strategy, k) for k in FLAGS},
        "indicators": {k: asdict(getattr(strategy, k)) for k in INDICATORS},
        "history": {k: list(getattr(strategy, k)) for k in HISTORY},
        **({"chart": [list(sample) for sample in strategy.chart_history]} if strategy.chart_history else {}),
        "lazybear": {k: list(getattr(strategy.lb, k)) for k in LB_HISTORY},
    }


def restore_strategy(symbol: str, tf: str, state: dict, *, collect_chart: bool = False) -> StrategyRT:
    strategy = StrategyRT(
        symbol, tf, chandelier_period=state["indicators"]["chandelier_atr"]["period"], collect_chart=collect_chart
    )
    for k in FLAGS:
        # Una sesión guardada por una versión anterior no conoce los campos nuevos.
        setattr(strategy, k, state["values"].get(k, getattr(strategy, k)))
    for k in INDICATORS:
        indicator = getattr(strategy, k)
        for field in vars(indicator):
            setattr(indicator, field, state["indicators"][k][field])
    for k in HISTORY:
        getattr(strategy, k).extend(state["history"][k])
    # Las copias anteriores al monitor todavía no incluían estos tres valores.
    if collect_chart:
        strategy.chart_history.extend((t, opening, lb) for t, opening, lb in state.get("chart", ()))
    for k in LB_HISTORY:
        getattr(strategy.lb, k).extend(state["lazybear"][k])
    return strategy


def snapshot(app: "App", tg: TelegramNotifier) -> dict[str, Any]:
    cid = tg.admin_chat_id
    pm = app._get_pm_for(cid)
    positions = pm.list_open()
    if any(p.meta.get("live") for p in positions) or app.cfg.execute_orders:
        raise ValueError("No se puede guardar una cuenta real como simulación")
    return {
        "version": 1,
        "owner": cid,
        "bot": tg.token.partition(":")[0],
        "testnet": app.cfg.bybit_testnet,
        "settings": {key: getattr(app.cfg, key) for key in SETTINGS},
        "balance": app._paper_get_balance(),
        "futures_through_ms": app.futures.through_ms if app.futures.active and positions else 0,
        "pending_marks": app.futures.pending_marks if app.futures.active and positions else {},
        "positions": [asdict(p) for p in positions],
        "stats": pm.stats,
        "guards": [[*key, value] for key, value in getattr(app, "_reentry_block", {}).items()],
        "profiles": app.profile_by_symbol,
        "roots": app.entry_root_by_symbol,
        "subscribed": cid in tg.chat_ids,
        "subscriptions": sorted(tg.subscriptions.get(cid, set())),
        "mode": tg.user_modes.get(cid),
        "updates": tg.user_market_updates_enabled.get(cid, False),
        "alerts": [asdict(rule) for rule in app.alerts.list_rules(cid)] if app.alerts else [],
        "liquidations": app.liquidations.list_for_chat(cid) if hasattr(app, "liquidations") else [],
        "threads": tg._last_msg_by_chat_thread.get(cid, {}),
    }


def check_owner(app: "App", tg: TelegramNotifier, state: dict) -> None:
    if state["version"] != 1 or state["owner"] != tg.admin_chat_id or state["bot"] != tg.token.partition(":")[0]:
        raise ValueError("La versión o el propietario de la simulación no coincide")
    if state["testnet"] != app.cfg.bybit_testnet:
        raise ValueError("La red de Bybit no coincide con la simulación guardada")


def restore(app: "App", tg: TelegramNotifier, state: dict) -> None:
    """Valida la identidad y la red antes de recuperar una cartera. Nunca concede permisos."""
    check_owner(app, tg, state)
    cid = tg.admin_chat_id
    # Un ajuste añadido después de guardar la sesión toma el valor del entorno.
    settings = {key: state["settings"].get(key, getattr(app.cfg, key)) for key in SETTINGS}
    checked = replace(app.cfg, **settings)
    for key in SETTINGS:
        setattr(app.cfg, key, getattr(checked, key))
    app.default_dep_profile_name = app.cfg.dependency_profile
    balance = float(state["balance"])
    shared = app.futures.active and app.futures.book.cross and state["positions"]
    if not math.isfinite(balance) or (balance < 0 and not shared):
        raise ValueError("Saldo de simulación inválido")
    app.futures.through_ms = int(state.get("futures_through_ms", 0))
    app.futures.pending_marks = state.get("pending_marks", {})
    pm = app._get_pm_for(cid)
    pm.stats = state["stats"]
    for row in state["positions"]:
        meta = row["meta"]
        if not row["open"] or meta.get("live") or meta["category"] != app.cfg.market:
            raise ValueError("Posición incompatible con el modo simulado")
        if pm.has_open(row["symbol"], meta["interval"]):
            raise ValueError("Posición duplicada en la simulación")
        pos = pm.add(row["symbol"], row["side"], row["tp"], row["sl"], meta)
        pos.reference = row["reference"]
    app._paper_set_balance(balance)
    app._reentry_block = {(s, tf, side): guard for s, tf, side, guard in state["guards"]}
    app.profile_by_symbol = state["profiles"]
    app.entry_root_by_symbol = state["roots"]
    if state["subscribed"]:
        tg.chat_ids.add(cid)
    if state["mode"]:
        tg.user_modes[cid] = state["mode"]
    tg.user_market_updates_enabled[cid] = state["updates"]
    tg.subscriptions[cid] = {(s, tf) for s, tf in state["subscriptions"]}
    tg._last_msg_by_chat_thread[cid] = state["threads"]


def seed_session(app: "App", tg: TelegramNotifier, seed: dict) -> dict:
    """Solo para una base vacía. Un plan eliminado nunca se reactiva desde el entorno."""
    cid = tg.admin_chat_id
    if seed.keys() - {"plans", "alerts", "updates"}:
        raise ValueError("PAPER_SEED contiene parámetros desconocidos")
    if seed:
        tg.chat_ids.add(cid)
        tg.user_market_updates_enabled[cid] = bool(seed.get("updates", False))
    for plan in seed.get("plans", []):
        sym, profile, root = plan["symbol"], plan["profile"], plan["root"]
        if not app.set_symbol_dependency_profile(sym, profile) or not app.set_entry_root(sym, root):
            raise ValueError("El plan inicial no está disponible")
        deps = app.get_dependencies_for_symbol(sym)[root]
        tg.subscriptions.setdefault(cid, set()).update((sym, tf) for tf in (root, *deps))
    state = snapshot(app, tg)
    for rule in seed.get("alerts", []):
        alert = AlertRule(chat_id=cid, **rule)
        if alert.symbol not in app.cfg.symbols_by_tf or alert.kind not in {"percent", "absolute"}:
            raise ValueError("Alerta inicial inválida")
        if not math.isfinite(alert.value) or alert.value <= 0 or (alert.kind == "percent" and alert.value > 100):
            raise ValueError("Valor de alerta inválido")
        state["alerts"].append(asdict(alert))
    return state


async def resume_streams(app: "App", tg: TelegramNotifier, state: dict) -> None:
    """Recrea los contadores de uso a partir de las suscripciones, nunca de los sockets antiguos."""
    cid = tg.admin_chat_id
    for sym, tf in sorted(tg.subscriptions.get(cid, set())):
        if tf not in INTERVAL_MAP or app.get_symbol_dependency_profile(sym) is None:
            raise ValueError("El entorno ya no permite uno de los planes guardados")
        await app.start_stream(sym, tf)
        if (sym, tf) not in app.stream_refs:
            raise ValueError("No se pudo reanudar el intervalo guardado")
    if app.alerts:
        for item in state["alerts"]:
            rule = AlertRule(**item)
            if rule.chat_id != cid:
                raise ValueError("Destinatario de alerta inválido")
            await app.alerts.restore_rule(rule)
    for symbol in state["liquidations"]:
        await app.liquidations.subscribe(cid, symbol)
