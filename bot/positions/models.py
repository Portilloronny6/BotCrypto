from dataclasses import dataclass, field
from uuid import uuid4


@dataclass
class Position:
    """Entidad simple que representa una posición abierta o cerrada."""

    symbol: str
    side: str  # 'long' | 'short'
    tp: float | None = None
    sl: float | None = None
    meta: dict = field(default_factory=dict)
    open: bool = True
    # Un botón antiguo no puede apuntar a otra posición del mismo símbolo e intervalo.
    reference: str = field(default_factory=lambda: uuid4().hex, init=False, compare=False)
