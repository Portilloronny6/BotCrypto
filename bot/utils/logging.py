import logging


def setup_logging(level: str = "INFO"):
    """Configure el logger raíz con un formato consistente.

    Args:
        level: Nombre del nivel mínimo de logging que se debe aplicar.
    """
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s — %(message)s",
    )
