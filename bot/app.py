"""Aplicación principal del bot de trading.

Se encarga de:
- Configurar logging y leer la configuración.
- Inicializar el PositionManager y los notifiers (Telegram/Consola).
- Construir y ejecutar workers de WebSocket (kline, ticker, trade) por símbolo/intervalo.
- Consumir cierres de velas, actualizar indicadores y emitir señales/notificaciones.
"""

import asyncio
import os
import contextlib
import logging
from typing import Dict, Tuple, Any

from bot.config import Config, INTERVAL_MAP
from bot.notify.console import ConsoleNotifier
from bot.notify.telegram import TelegramNotifier
from bot.positions.manager import PositionManager
from bot.rest.bybit_rest import fetch_ohlcv
from bot.strategy.realtime import StrategyRT
from bot.utils.logging import setup_logging
from bot.ws.kline_worker import KlineWorker
from bot.ws.ticker_worker import TickerWorker
from bot.ws.trade_worker import TradeWorker

log = logging.getLogger("app")


class App:
    """Orquestador del bot: crea workers, estrategias y gestiona notificaciones.

    Attributes:
        cfg: Configuración del bot.
        pm: Gestor de posiciones para TP/SL.
        kline_queues: Colas por (símbolo, timeframe) que reciben cierres de vela.
        kline_workers: Lista de productores WS de klines.
        ticker_workers: Lista de productores WS de tickers (precio/bid/ask).
        trade_workers: Lista de productores WS de trades públicos (opcional para TP/SL).
        strategies: Estrategias por (símbolo, timeframe).

    Nota: Para verificar el estado de las conexiones WebSocket en tiempo real, use
    - los métodos de cada worker: is_connected(), get_status()
    - o App.get_ws_statuses() para obtener un resumen de todas las conexiones.
    """

    def __init__(self, cfg: Config):
        """Inicializa la aplicación y construye workers/estrategias por símbolo/TF.

        Args:
            cfg: Instancia de Config con parámetros y símbolos/intervalos.
        """
        setup_logging(os.getenv("LOG_LEVEL", "INFO"))
        self.cfg = cfg
        self.pm = PositionManager()
        self.kline_queues: Dict[Tuple[str, str], asyncio.Queue] = {}
        # Estructuras para workers y estrategias
        self.kline_workers: Dict[Tuple[str, str], KlineWorker] = {}
        self.kline_worker_tasks: Dict[Tuple[str, str], asyncio.Task] = {}
        self.kline_consumer_tasks: Dict[Tuple[str, str], asyncio.Task] = {}
        self.ticker_workers: Dict[str, TickerWorker] = {}
        self.ticker_tasks: Dict[str, asyncio.Task] = {}
        self.trade_workers: Dict[str, TradeWorker] = {}
        self.trade_tasks: Dict[str, asyncio.Task] = {}
        self.strategies: Dict[Tuple[str, str], StrategyRT] = {}
        self.stream_refs: Dict[Tuple[str, str], int] = {}
        self.symbol_refs: Dict[str, int] = {}
        # Últimos precios en vivo por símbolo (desde TickerWorker)
        self.last_prices: Dict[str, float] = {}

        # Notifier
        if self.cfg.telegram_token:
            self.notifier = TelegramNotifier(
                self.cfg.telegram_token,
                get_open_positions=self.pm.list_open,
                get_stats=self.pm.get_stats,
                get_indicators=self.get_indicators_snapshot,
            )
            self._use_on_demand = True
        else:
            self.notifier = ConsoleNotifier()  # fallback
            self._use_on_demand = False

        # Si no es bajo demanda (consola), preconstruir workers como antes
        if not self._use_on_demand:
            for sym, tfs in self.cfg.symbols_by_tf.items():
                for tf in tfs:
                    interval_code = INTERVAL_MAP[tf]
                    q = asyncio.Queue(maxsize=self.cfg.queue_maxsize)
                    self.kline_queues[(sym, tf)] = q
                    w = KlineWorker(
                        market=self.cfg.market,
                        symbol=sym,
                        bybit_interval=interval_code,
                        queue=q,
                        ping_every=self.cfg.ws_ping_interval,
                        ping_timeout=self.cfg.ws_ping_timeout,
                    )
                    self.kline_workers[(sym, tf)] = w
                    self.strategies[(sym, tf)] = StrategyRT(sym, tf, refractory_seconds=self.cfg.refractory_seconds)
                # ticker/trade per symbol
                tw = TickerWorker(
                    market=self.cfg.market,
                    symbol=sym,
                    position_callback=self._on_tick_price,
                    ping_every=self.cfg.ws_ping_interval,
                    ping_timeout=self.cfg.ws_ping_timeout,
                )
                self.ticker_workers[sym] = tw
                if self.cfg.use_trades_for_tpsl:
                    trw = TradeWorker(
                        market=self.cfg.market,
                        symbol=sym,
                        trade_callback=self._on_trade_price,
                        ping_every=self.cfg.ws_ping_interval,
                        ping_timeout=self.cfg.ws_ping_timeout,
                    )
                    self.trade_workers[sym] = trw

    async def _on_tick_price(self, symbol: str, last: float, bid: float, ask: float):
        """Callback desde TickerWorker para evaluar TP/SL con bid/ask.

        Args:
            symbol: Símbolo en mayúsculas.
            last: Último precio o precio medio.
            bid: Mejor precio de compra.
            ask: Mejor precio de venta.
        """
        # Guardar último precio en vivo para snapshots
        try:
            self.last_prices[str(symbol).upper()] = float(last)
        except Exception:
            pass
        events = self.pm.on_price(symbol, last, bid, ask)
        for ev in events:
            text = (self.notifier.fmt_tp_sl(ev) if hasattr(self.notifier, 'fmt_tp_sl') else str(ev))
            interval = None
            if isinstance(ev, dict):
                meta = ev.get('meta') or {}
                interval = meta.get('interval')
            if hasattr(self.notifier, 'send_for'):
                if interval:
                    await self.notifier.send_for(symbol, interval, text)
                # En modo Telegram, no enviar broadcast si no hay interval
            else:
                await self.notifier.send_text(text)

    async def _on_trade_price(self, symbol: str, last: float):
        """Callback desde TradeWorker para evaluar TP/SL usando trades públicos.

        Args:
            symbol: Símbolo en mayúsculas.
            last: Precio del último trade.
        """
        events = self.pm.on_price(symbol, last, bid=None, ask=None)
        for ev in events:
            text = (self.notifier.fmt_tp_sl(ev) if hasattr(self.notifier, 'fmt_tp_sl') else str(ev))
            interval = None
            if isinstance(ev, dict):
                meta = ev.get('meta') or {}
                interval = meta.get('interval')
            if hasattr(self.notifier, 'send_for'):
                if interval:
                    await self.notifier.send_for(symbol, interval, text)
                # En modo Telegram, no enviar broadcast si no hay interval
            else:
                await self.notifier.send_text(text)

    async def _consume_kline(self, sym: str, tf: str, q: asyncio.Queue):
        """Consume cierres de vela de la cola y alimenta la estrategia.

        Recibe OHLC real desde KlineWorker con formato ESTRICTO de 7 elementos:
        (symbol, interval_code, open, high, low, close, close_time). No se admite
        ningún otro formato.

        Args:
            sym: Símbolo.
            tf: Timeframe (por ejemplo, "1m").
            q: Cola asincrónica de donde leer las velas cerradas.
        """
        strat = self.strategies[(sym, tf)]
        while True:
            item = await q.get()
            # Formato soportado (estricto):
            # - (symbol, interval_code, open, high, low, close, close_time)
            if isinstance(item, (list, tuple)) and len(item) == 7:
                _, _, o, h, l, c, t = item
            else:
                log.warning("[KLINE] Item inválido (se requieren 7 elementos) en cola %s %s: %r", sym, tf, item)
                q.task_done()
                continue

            try:
                o = float(o)
                h = float(h)
                l = float(l)
                c = float(c)
                t = int(t)
            except Exception as e:
                log.warning("[KLINE] No se pudo castear OHLC para %s %s: %r (err=%s)", sym, tf, item, e)
                q.task_done()
                continue

            ohlc = {"open": o, "high": h, "low": l, "close": c, "closed_at": t}
            sig = strat.on_candle_close(ohlc)
            # Si hay posiciones abiertas en este símbolo/TF, no enviar nuevas señales ni abrir más posiciones
            if sig and not self.pm.has_open(sym, tf):
                # Enviar señal filtrada por suscripción (sym, tf)
                msg_sig = self.notifier.fmt_signal(sig) if hasattr(self.notifier, 'fmt_signal') else str(sig)
                subs = getattr(self.notifier, 'subscriptions', None)
                has_target = False
                if isinstance(subs, dict):
                    try:
                        for _cid, s in subs.items():
                            if (sym, tf) in s:
                                has_target = True
                                break
                    except Exception:
                        has_target = False
                if hasattr(self.notifier, 'send_for'):
                    if has_target:
                        await self.notifier.send_for(sym, tf, msg_sig)
                    # En modo Telegram, si no hay suscriptores para (sym, tf), no enviar broadcast
                else:
                    await self.notifier.send_text(msg_sig)
                # Auto-apertura de posición SIN TP/SL si está habilitado
                if self.cfg.auto_open_positions:
                    price = float(sig.get('price'))
                    side = 'long' if sig.get('type') == 'BUY' else 'short'
                    p = self.pm.add(symbol=sym, side=side, tp=None, sl=None,
                                    meta={"interval": tf, "entry": price, "entry_at": t})
                    # Notificar apertura simple
                    open_event = {
                        "symbol": sym,
                        "side": side,
                        "price": price,
                        "meta": p.meta or {},
                        "type": "OPEN",
                    }
                    msg_open = self.notifier.fmt_open(open_event) if hasattr(self.notifier, 'fmt_open') else str(
                        open_event)
                    subs = getattr(self.notifier, 'subscriptions', None)
                    has_target = False
                    if isinstance(subs, dict):
                        try:
                            for _cid, s in subs.items():
                                if (sym, tf) in s:
                                    has_target = True
                                    break
                        except Exception:
                            has_target = False
                    if hasattr(self.notifier, 'send_for'):
                        if has_target:
                            await self.notifier.send_for(sym, tf, msg_open)
                        # En modo Telegram, si no hay suscriptores para (sym, tf), no enviar broadcast
                    else:
                        await self.notifier.send_text(msg_open)

            # Si hay una posición abierta, evaluar cierre por condiciones de la estrategia
            if self.pm.has_open(sym, tf):
                p = self.pm.get_open(sym, tf)
                if p is not None:
                    should_close = (p.side == 'long' and strat.close_long) or (p.side == 'short' and strat.close_short)
                    if should_close:
                        close_ev = self.pm.close(sym, tf, exit_price=float(c), closed_at=int(t))
                        if close_ev:
                            msg_close = self.notifier.fmt_close(close_ev) if hasattr(self.notifier,
                                                                                     'fmt_close') else str(close_ev)
                            subs = getattr(self.notifier, 'subscriptions', None)
                            has_target = False
                            if isinstance(subs, dict):
                                try:
                                    for _cid, s in subs.items():
                                        if (sym, tf) in s:
                                            has_target = True
                                            break
                                except Exception:
                                    has_target = False
                            if hasattr(self.notifier, 'send_for'):
                                if has_target:
                                    await self.notifier.send_for(sym, tf, msg_close)
                                # En modo Telegram, si no hay suscriptores para (sym, tf), no enviar broadcast
                            else:
                                await self.notifier.send_text(msg_close)
            # Enviar condición de mercado por vela cerrada a suscriptores activos
            cond = getattr(strat, 'last_condition', None)
            if cond:
                msg_cond = self.notifier.fmt_market_condition(cond) if hasattr(self.notifier, 'fmt_market_condition') else str(cond)
                subs = getattr(self.notifier, 'subscriptions', None)
                has_target = False
                if hasattr(self.notifier, 'send_for'):
                    if isinstance(subs, dict):
                        try:
                            for _cid, s in subs.items():
                                if (sym, tf) in s:
                                    has_target = True
                                    break
                        except Exception:
                            has_target = False
                    if has_target:
                        await self.notifier.send_for(sym, tf, msg_cond)
                else:
                    await self.notifier.send_text(msg_cond)
            # Completar elemento de cola
            q.task_done()

    async def start_stream(self, sym: str, tf: str):
        """Arranca WS para (sym, tf) y asegura ticker/trade por símbolo bajo demanda."""
        sym = (sym or "").upper()
        key = (sym, tf)
        # Contador por símbolo para ticker/trade
        self.symbol_refs[sym] = self.symbol_refs.get(sym, 0) + 1
        if self.symbol_refs[sym] == 1:
            # Crear y lanzar ticker/trade
            tw = TickerWorker(
                market=self.cfg.market,
                symbol=sym,
                position_callback=self._on_tick_price,
                ping_every=self.cfg.ws_ping_interval,
                ping_timeout=self.cfg.ws_ping_timeout,
            )
            self.ticker_workers[sym] = tw
            self.ticker_tasks[sym] = asyncio.create_task(tw.run())
            if self.cfg.use_trades_for_tpsl:
                trw = TradeWorker(
                    market=self.cfg.market,
                    symbol=sym,
                    trade_callback=self._on_trade_price,
                    ping_every=self.cfg.ws_ping_interval,
                    ping_timeout=self.cfg.ws_ping_timeout,
                )
                self.trade_workers[sym] = trw
                self.trade_tasks[sym] = asyncio.create_task(trw.run())
        # Contador por stream (sym, tf)
        self.stream_refs[key] = self.stream_refs.get(key, 0) + 1
        if self.stream_refs[key] > 1:
            return
        # Crear estrategia y cola si no existen
        if key not in self.kline_queues:
            self.kline_queues[key] = asyncio.Queue(maxsize=self.cfg.queue_maxsize)
        if key not in self.strategies:
            self.strategies[key] = StrategyRT(sym, tf, refractory_seconds=self.cfg.refractory_seconds)
        # Warmup opcional antes de iniciar WS y lanzar consumidor
        interval_code = INTERVAL_MAP.get(tf)
        if not interval_code:
            raise ValueError(f"Timeframe no soportado: {tf}")
        if self.cfg.warmup_enabled:
            with contextlib.suppress(Exception):
                await self._warmup_one(self.cfg.market, sym, interval_code, tf)
        # Crear worker y lanzar tareas
        kw = KlineWorker(
            market=self.cfg.market,
            symbol=sym,
            bybit_interval=interval_code,
            queue=self.kline_queues[key],
            ping_every=self.cfg.ws_ping_interval,
            ping_timeout=self.cfg.ws_ping_timeout,
        )
        self.kline_workers[key] = kw
        self.kline_worker_tasks[key] = asyncio.create_task(kw.run())
        self.kline_consumer_tasks[key] = asyncio.create_task(self._consume_kline(sym, tf, self.kline_queues[key]))

    def get_indicators_snapshot(self) -> Dict[str, Dict[str, Any]]:
        """Devuelve snapshot de indicadores actuales por símbolo y TF.

        Estructura:
            {
              "BTCUSDT": {
                 "1m": {"price": ..., "ema_fast": ..., "ema_slow": ..., "atr": ..., "adx": ..., "lazybear": ...},
                 "15m": {...}
              },
              ...
            }
        """
        out: Dict[str, Dict[str, Any]] = {}
        try:
            for (sym, tf), strat in self.strategies.items():
                try:
                    live = None
                    try:
                        live = float(self.last_prices.get(sym)) if self.last_prices and sym in self.last_prices else None
                    except Exception:
                        live = None
                    price_val = live if live is not None else (float(strat.prev_close) if getattr(strat, "prev_close", None) is not None else None)
                    vals: Dict[str, Any] = {
                        "price": round(float(price_val), 2) if price_val is not None else None,
                        "ema_fast": round(float(strat.ema_fast.value), 2) if getattr(strat.ema_fast, "value",
                                                                                     None) is not None else None,
                        "ema_slow": round(float(strat.ema_slow.value), 2) if getattr(strat.ema_slow, "value",
                                                                                     None) is not None else None,
                        "atr": round(float(strat.atr.value), 2) if getattr(strat.atr, "value",
                                                                           None) is not None else None,
                        "adx": round(float(strat.adx.adx), 2) if getattr(strat.adx, "adx", None) is not None else None,
                        "lazybear": round(float(getattr(strat, "_lb_prev", None)), 4) if getattr(strat, "_lb_prev",
                                                                                                 None) is not None else None,
                    }
                except Exception:
                    # Si algo falla para este par/TF, continuar con otros
                    vals = {"price": None, "ema_fast": None, "ema_slow": None, "atr": None, "adx": None,
                            "lazybear": None}
                bucket = out.setdefault(sym, {})
                bucket[tf] = vals
        except Exception as e:
            try:
                log.exception("Error construyendo snapshot de indicadores: %s", e)
            except Exception:
                pass
        return out

    def get_ws_statuses(self) -> Dict[str, Any]:
        """Resumen del estado de los WebSockets (kline/ticker/trade)."""
        out: Dict[str, Any] = {"kline": {}, "ticker": {}, "trade": {}}
        try:
            for (sym, tf), w in self.kline_workers.items():
                try:
                    out["kline"].setdefault(sym, {})[tf] = w.get_status()
                except Exception:
                    out["kline"].setdefault(sym, {})[tf] = {"connected": False}
            for sym, w in self.ticker_workers.items():
                try:
                    out["ticker"][sym] = w.get_status()
                except Exception:
                    out["ticker"][sym] = {"connected": False}
            for sym, w in self.trade_workers.items():
                try:
                    out["trade"][sym] = w.get_status()
                except Exception:
                    out["trade"][sym] = {"connected": False}
        except Exception as e:
            try:
                log.exception("Error construyendo estado WS: %s", e)
            except Exception:
                pass
        return out

    async def stop_stream(self, sym: str, tf: str):
        """Detiene WS para (sym, tf) si no quedan suscriptores y gestiona ticker/trade por símbolo."""
        sym = (sym or "").upper()
        key = (sym, tf)
        # Decrementar contador de stream
        if key in self.stream_refs:
            self.stream_refs[key] -= 1
            if self.stream_refs[key] <= 0:
                self.stream_refs.pop(key, None)
                # Parar kline worker y consumidor
                w = self.kline_workers.pop(key, None)
                if w:
                    with contextlib.suppress(Exception):
                        await w.stop()
                t_w = self.kline_worker_tasks.pop(key, None)
                if t_w:
                    t_w.cancel()
                    with contextlib.suppress(Exception):
                        await t_w
                t_c = self.kline_consumer_tasks.pop(key, None)
                if t_c:
                    t_c.cancel()
                    with contextlib.suppress(Exception):
                        await t_c
                # Quitar cola y estrategia opcionalmente
                self.kline_queues.pop(key, None)
                # self.strategies.pop(key, None)  # mantener estado si re-suscriben
        # Decrementar contador por símbolo
        if sym in self.symbol_refs:
            self.symbol_refs[sym] -= 1
            if self.symbol_refs[sym] <= 0:
                self.symbol_refs.pop(sym, None)
                # Parar ticker/trade
                tw = self.ticker_workers.pop(sym, None)
                if tw:
                    with contextlib.suppress(Exception):
                        await tw.stop()
                tt = self.ticker_tasks.pop(sym, None)
                if tt:
                    tt.cancel()
                    with contextlib.suppress(Exception):
                        await tt
                trw = self.trade_workers.pop(sym, None)
                if trw:
                    with contextlib.suppress(Exception):
                        await trw.stop()
                trt = self.trade_tasks.pop(sym, None)
                if trt:
                    trt.cancel()
                    with contextlib.suppress(Exception):
                        await trt

    async def start(self):
        """Arranca notificaciones y, según modo, lanza workers bajo demanda o todos."""
        # Configurar Telegram para on-demand si aplica
        if getattr(self, "_use_on_demand", False) and isinstance(self.notifier, TelegramNotifier):
            # Configurar listas visibles en el bot
            self.notifier.allowed_symbols = list(self.cfg.symbols_by_tf.keys())
            # Unificar TFs disponibles en config
            tf_set = set()
            for tfs in self.cfg.symbols_by_tf.values():
                tf_set.update(tfs)
            # Mostrar pares (label, value) iguales
            self.notifier.tf_choices = [(tf, tf) for tf in sorted(tf_set, key=lambda x: (x.endswith('M'), x))]
            # Callbacks de demanda
            self.notifier.on_subscribe = self.start_stream
            self.notifier.on_unsubscribe = self.stop_stream
            await self.notifier.start()
            # Mantener vivo el proceso (polling corre en una tarea interna)
            self._forever = asyncio.Event()
            await self._forever.wait()
            return
        # Modo consola
        await self.notifier.start()
        tasks = []
        tasks += [asyncio.create_task(w.run()) for w in self.kline_workers.values()]
        tasks += [asyncio.create_task(w.run()) for w in self.ticker_workers.values()]
        tasks += [asyncio.create_task(w.run()) for w in self.trade_workers.values()]
        for (sym, tf), q in self.kline_queues.items():
            tasks.append(asyncio.create_task(self._consume_kline(sym, tf, q)))
        await asyncio.gather(*tasks)

    async def shutdown(self, broadcast_text: str | None = None):
        """Apaga ordenadamente la aplicación y notifica a los suscriptores.

        Args:
            broadcast_text: Mensaje a enviar por Telegram antes de detener el bot.
        """
        # Detener consumidores/klines
        for key, w in list(self.kline_workers.items()):
            with contextlib.suppress(Exception):
                await w.stop()
        for t in list(self.kline_worker_tasks.values()):
            t.cancel()
            with contextlib.suppress(Exception):
                await t
        for t in list(self.kline_consumer_tasks.values()):
            t.cancel()
            with contextlib.suppress(Exception):
                await t
        self.kline_workers.clear()
        self.kline_worker_tasks.clear()
        self.kline_consumer_tasks.clear()
        self.kline_queues.clear()
        # Detener ticker/trade
        for w in list(self.ticker_workers.values()):
            with contextlib.suppress(Exception):
                await w.stop()
        for t in list(self.ticker_tasks.values()):
            t.cancel()
            with contextlib.suppress(Exception):
                await t
        self.ticker_workers.clear()
        self.ticker_tasks.clear()
        for w in list(self.trade_workers.values()):
            with contextlib.suppress(Exception):
                await w.stop()
        for t in list(self.trade_tasks.values()):
            t.cancel()
            with contextlib.suppress(Exception):
                await t
        self.trade_workers.clear()
        self.trade_tasks.clear()
        # Avisar por Telegram (si existe)
        notifier = getattr(self, 'notifier', None)
        if notifier is not None:
            if hasattr(notifier, 'stop') and callable(getattr(notifier, 'stop')):
                with contextlib.suppress(Exception):
                    await notifier.stop(broadcast_text=broadcast_text)
            else:
                # Fallback: enviar texto si se puede
                if broadcast_text and hasattr(notifier, 'send_text'):
                    with contextlib.suppress(Exception):
                        await notifier.send_text(broadcast_text)
        # Desbloquear start() si estaba esperando
        ev = getattr(self, '_forever', None)
        if isinstance(ev, asyncio.Event):
            ev.set()

    async def _warmup_one(self, category: str, sym: str, interval_code: str, tf: str):
        strat = self.strategies[(sym, tf)]
        try:
            candles = await fetch_ohlcv(category, sym, interval_code, limit=self.cfg.warmup_limit)
            for ohlc in candles:
                strat.update_only(ohlc)
            try:
                log.info(f"Warmup completado: {sym} {tf} ({len(candles)} velas)")
            except Exception:
                pass
        except Exception as e:
            log.warning(f"Warmup falló para {sym} {tf}: {e}")

    async def _warmup_all(self):
        if not self.cfg.warmup_enabled:
            return
        category = self.cfg.market  # 'spot' | 'linear' | 'inverse'
        tasks = []
        for sym, tfs in self.cfg.symbols_by_tf.items():
            for tf in tfs:
                interval_code = INTERVAL_MAP[tf]
                tasks.append(self._warmup_one(category, sym, interval_code, tf))
        await asyncio.gather(*tasks, return_exceptions=True)
