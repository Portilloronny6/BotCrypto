"""Interfaces de notificación utilizadas por la aplicación.

Define el protocolo base que deben implementar los notifiers (consola, Telegram, etc.).
"""

from typing import Protocol


class Notifier(Protocol):
    """Protocolo para implementaciones de notificación.

    Cualquier implementación debe proveer métodos para iniciar recursos
    (conexiones, polling, etc.) y para enviar mensajes de texto.
    """

    async def start(self) -> None:
        """Inicializa recursos del notificador (conexiones, tareas de polling, etc.)."""
        ...

    async def send_text(self, text: str) -> None:
        """Envía un mensaje de texto a los destinatarios configurados.

        Args:
            text: Contenido del mensaje a enviar.
        """
        ...
