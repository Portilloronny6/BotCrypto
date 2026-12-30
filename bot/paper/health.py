"""Sonda local de Railway. No se expone ningún puerto ni dato del administrador."""

import os
import time
from pathlib import Path

PROBE = Path("/tmp/botcrypto-heartbeat")


def beat() -> None:
    if os.getenv("RAILWAY_SERVICE_ID"):
        PROBE.touch()


def healthy() -> bool:
    try:
        return 0 <= time.time() - PROBE.stat().st_mtime < 150
    except OSError:
        return False


if __name__ == "__main__":
    raise SystemExit(0 if healthy() else 1)
