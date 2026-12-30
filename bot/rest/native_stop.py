"""Stop de respaldo alojado en Bybit para posiciones reales de futuros.

Queda algo más lejos que el stop que vigila el bot. Solo debería ejecutarse si el bot se apaga o pierde la red.
"""

import asyncio
import logging
import time
from typing import TYPE_CHECKING

from pybit.exceptions import InvalidRequestError

if TYPE_CHECKING:
    from bot.app import App

log = logging.getLogger(__name__)
# Segundos mínimos entre dos avances del mismo símbolo.
EVERY = 10.0
# Esperas tras un fallo. El stop del bot sigue activo mientras tanto.
RETRIES = (15.0, 60.0, 300.0)
# Un corte de red se reintenta en silencio. Si dura, el usuario debe saber que falta la protección.
SILENT_FAILURES = 2


class NativeStop:
    """Sigue al stop del bot. Un fallo aquí nunca bloquea ni retrasa las salidas del bot."""

    def __init__(self, app: "App"):
        self.app = app

    async def run(self) -> None:
        app = self.app
        for sym, tracked in list(app._x_lock.items()):
            if app._closed or not app.trader or app.cfg.native_stop_blocker():
                return
            if not self._idle(tracked):
                continue
            wanted = self._bot_stop(sym, tracked)
            guard = tracked.setdefault("guard", {"stop": None, "price": None, "next": 0.0, "tries": 0, "warned": False})
            if wanted is None or time.monotonic() < guard["next"]:
                continue
            # La salida clásica puede alejar su stop una vez, antes de TP1. El de Bybit no debe quedar más cerca.
            if wanted != guard["stop"] and not await self._send(sym, tracked, guard, wanted):
                return

    @staticmethod
    def _idle(tracked: dict) -> bool:
        """Sin órdenes en curso ni reducciones por comprobar. En esos casos la posición podría no existir."""
        return tracked.get("state") == "open" and not {"unsure", "check"} & tracked.keys()

    def _bot_stop(self, sym: str, tracked: dict) -> float | None:
        """El stop más lejano de los que vigila el bot. La salida clásica puede tardar un precio en calcularlo."""
        stops = [
            float(position.meta["trail_stop"])
            for manager in self.app.pm_by_user.values()
            if (position := manager.get_open(sym, tracked["interval"]))
            and position.meta.get("live")
            and position.meta.get("trail_stop") is not None
        ]
        if not stops:
            return None
        return min(stops) if tracked["side"] == "BUY" else max(stops)

    async def _send(self, sym: str, tracked: dict, guard: dict, wanted: float) -> bool:
        """Devuelve falso si Bybit no responde, para no sumar la espera de los demás símbolos.

        No toma el turno de órdenes, porque una respuesta lenta retrasaría el cierre del bot.
        """
        app = self.app
        trader = app.trader
        assert trader is not None
        margin, side = app.cfg.native_stop_pct, tracked["side"]
        try:
            price = await asyncio.to_thread(trader.protect_position, sym, side, wanted, margin, guard["price"])
        except Exception as exc:
            refused = isinstance(exc, (InvalidRequestError, ValueError))
            if self._current(sym, tracked):
                await self._failed(sym, guard, exc, refused)
            return refused
        guard["next"] = time.monotonic() + EVERY
        if not self._current(sym, tracked):
            return True
        if price is None:
            app.recovery.check(tracked, always=True)
            return True
        log.info("Stop de protección de %s en Bybit: %s", sym, price)
        warned = guard["warned"]
        guard.update(stop=wanted, price=price, tries=0, warned=False)
        if warned:
            await self._say(sym, f"✅ El stop de protección de {sym} ya está en Bybit, en {price:.10g}.")
        return True

    def _current(self, sym: str, tracked: dict) -> bool:
        """La posición pudo cerrarse durante la consulta. Entonces el resultado ya no importa."""
        return self.app._x_lock.get(sym) is tracked and self._idle(tracked)

    async def _failed(self, sym: str, guard: dict, exc: Exception, refused: bool) -> None:
        guard["tries"] += 1
        guard["next"] = time.monotonic() + RETRIES[min(guard["tries"], len(RETRIES)) - 1]
        reason = self.app._refusal(exc)
        log.warning("Sin confirmación del stop de protección de %s (%s)", sym, reason)
        if guard["warned"] or (not refused and guard["tries"] <= SILENT_FAILURES):
            return
        guard["warned"] = True
        text = f"⚠️ Bybit no confirmó el stop de protección de {sym} ({reason}). El bot sigue vigilando su propio stop"
        if guard["price"] is None:
            text += ", pero si se apaga la posición queda sin protección."
        else:
            text += f" y en Bybit continúa el anterior, en {guard['price']:.10g}."
        await self._say(sym, text)

    async def _say(self, sym: str, text: str) -> None:
        notifier = self.app.notifier
        await self.app._tell(sym, lambda: notifier.send_text(text))
