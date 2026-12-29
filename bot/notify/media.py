"""Renderiza fuera de asyncio y entrega a Telegram un PNG único en memoria."""

import asyncio
from collections.abc import Callable
from io import BytesIO
from threading import Lock

from aiogram.types import BufferedInputFile

# Matplotlib comparte cachés de tipografías y no permite renderizados simultáneos.
_render_lock = Lock()


def _render(renderer: Callable, filename: str, kwargs: dict) -> BufferedInputFile:
    with _render_lock, BytesIO() as output:
        renderer(outfile=output, **kwargs)
        return BufferedInputFile(output.getvalue(), filename=filename)


async def render_png(renderer: Callable, filename: str, **kwargs) -> BufferedInputFile:
    return await asyncio.to_thread(_render, renderer, filename, kwargs)
