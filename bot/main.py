"""Punto de entrada del bot.

Ejecuta la aplicación principal en un bucle asyncio.
"""

import asyncio

from bot.app import App
from bot.config import Config


async def amain():
    """Crea e inicia la aplicación del bot."""
    app = App(Config())
    shutdown_msg = (
        "🚧 El bot se está deteniendo en breve.\n"
        "Cuando vuelva en línea, deberás enviar /start para suscribirte nuevamente.\n"
        "Gracias por usar a BotPortillo."
    )
    try:
        await app.start()
    finally:
        # Enviar aviso y apagar ordenadamente
        await app.shutdown(broadcast_text=shutdown_msg)


if __name__ == "__main__":
    asyncio.run(amain())
