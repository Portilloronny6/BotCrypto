"""Ninguna prueba lee las claves locales ni puede abrir conexiones externas."""

import os
import socket
from pathlib import Path

import pytest
from dotenv import dotenv_values

os.environ["PYTHON_DOTENV_DISABLED"] = "1"

EXAMPLE = Path(__file__).resolve().parents[1] / ".env.example"


@pytest.fixture(autouse=True)
def isolated_environment(monkeypatch):
    for name in set(dotenv_values(EXAMPLE)) | {
        "APP_ENV",
        "ENV",
        "RAILWAY_SERVICE_ID",
        "RAILWAY_PROJECT_ID",
        "REFRACTORY_SECONDS",
        "ATR_TP_MULT",
        "ATR_SL_MULT",
        "TRAILING_TYPE",
        "CHAND_K",
        "CHAND_PERIOD",
        "EMA55_TRAIL_INIT_PCT",
        "EMA55_TRAIL_PRE_TP1_PCT",
        "ENTRY_CLAMP_PRE_TP1_PCT",
        "BE_OFFSET_PCT",
    }:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost,::1")
    connect = socket.socket.connect

    def local_only(sock, address):
        if isinstance(address, tuple) and address[0] not in {"127.0.0.1", "::1"}:
            pytest.fail(f"Se intentó conectar a un servicio externo en {address[0]}")
        return connect(sock, address)

    monkeypatch.setattr(socket.socket, "connect", local_only)
