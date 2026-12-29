"""Notificador por consola.

Provee una implementación sencilla de Notifier que imprime mensajes en stdout y
formatos básicos para señales y eventos TP/SL.
"""

import json


class ConsoleNotifier:
    """Implementación de notificador que escribe en la consola (stdout)."""

    async def start(self):
        """Inicializa el notificador (no requiere recursos adicionales)."""
        pass

    async def send_text(self, text: str):
        """Imprime un mensaje en la consola.

        Args:
            text: Texto a imprimir.
        """
        print(text)

    @staticmethod
    def fmt_signal(sig: dict) -> str:
        """Formatea un diccionario de señal a una cadena legible."""
        return "[SIGNAL] " + json.dumps(sig, ensure_ascii=False)

    @staticmethod
    def fmt_market_condition(cond: dict) -> str:
        """Formatea una condición de mercado a una cadena legible."""
        from bot.config import MARKET_CONDITION_DISCLAIMER_TEXT

        # No alterar estructura: adjuntar razones si existen para fácil lectura
        waiting = cond.get("waiting_reasons") or []
        if waiting:
            cond = dict(cond)
            cond["waiting_reasons"] = waiting
        return "[MARKET] " + json.dumps(cond, ensure_ascii=False) + " | " + MARKET_CONDITION_DISCLAIMER_TEXT

    @staticmethod
    def fmt_telemetry(snapshot: dict) -> str:
        """Formatea una telemetría de cierre de vela a una cadena legible."""
        return "[TELEMETRY] " + json.dumps(snapshot, ensure_ascii=False)

    @staticmethod
    def fmt_tp_sl(ev: dict) -> str:
        """Formatea un evento de TP/SL a una cadena legible."""
        return "[TP/SL] " + json.dumps(ev, ensure_ascii=False)

    @staticmethod
    def fmt_open(ev: dict) -> str:
        """Formatea la apertura de posición (sin TP/SL) a una cadena legible."""
        return "[OPEN] " + json.dumps(ev, ensure_ascii=False)

    @staticmethod
    def fmt_close(ev: dict) -> str:
        """Formatea el cierre de posición a una cadena legible."""
        return "[CLOSE] " + json.dumps(ev, ensure_ascii=False)
