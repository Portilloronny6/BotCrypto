"""Renderiza fuera de asyncio y entrega a Telegram un PNG único en memoria."""

import asyncio
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from io import BytesIO
from threading import Lock

from aiogram.types import BufferedInputFile

# Matplotlib comparte cachés de tipografías y no permite renderizados simultáneos.
_render_lock = Lock()
# Con un hilo propio, varios gráficos en espera no ocupan los que necesitan las órdenes y consultas.
_renderer = ThreadPoolExecutor(max_workers=1, thread_name_prefix="grafico")


def _render(renderer: Callable, filename: str, kwargs: dict) -> BufferedInputFile:
    with _render_lock, BytesIO() as output:
        renderer(outfile=output, **kwargs)
        return BufferedInputFile(output.getvalue(), filename=filename)


async def render_png(renderer: Callable, filename: str, **kwargs) -> BufferedInputFile:
    job = partial(_render, renderer, filename, kwargs)
    return await asyncio.get_running_loop().run_in_executor(_renderer, job)
