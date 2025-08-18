"""Punto de entrada del bot.

Ejecuta la aplicación principal en un bucle asyncio.
"""

import asyncio

from bot.app import App
from bot.config import Config


async def amain():
    """Crea e inicia la aplicación del bot."""
    app = App(Config())
    await app.start()


if __name__ == "__main__":
    asyncio.run(amain())
