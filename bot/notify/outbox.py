"""Avisos en segundo plano. Decidir una salida nunca espera a Telegram ni a una imagen."""

import asyncio
import logging
from collections import deque
from collections.abc import Awaitable, Callable

log = logging.getLogger(__name__)
Send = Callable[[], Awaitable[object]]


class Outbox:
    """Una sola tarea envía en orden, para que cada respuesta siga a su mensaje de apertura."""

    def __init__(self) -> None:
        self._jobs: deque[tuple[str, Send]] = deque()
        self._task: asyncio.Task | None = None

    def post(self, label: str, send: Send) -> None:
        self._jobs.append((label, send))
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run(), name="telegram:avisos")

    async def _run(self) -> None:
        while self._jobs:
            label, send = self._jobs.popleft()
            try:
                await send()
            except Exception as exc:
                log.warning("No se pudo enviar el aviso de %s (%s)", label, type(exc).__name__)

    async def drain(self, timeout: float | None = None) -> bool:
        """Espera los avisos pendientes. Con un límite, abandona los que no lleguen a tiempo."""
        task = self._task
        if task is None or task.done():
            return True
        done, _ = await asyncio.wait({task}, timeout=timeout)
        if done:
            return True
        log.warning("Se cierra con %d avisos de Telegram sin enviar", len(self._jobs) + 1)
        self._jobs.clear()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return False
