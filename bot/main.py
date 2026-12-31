"""Entrada de consola y diagnóstico local de BotCrypto."""

import argparse
import asyncio
import contextlib
import logging
import os
import signal
import sys
from dataclasses import replace
from importlib.metadata import version
from importlib.util import find_spec
from pathlib import Path

from aiogram.utils.token import TokenValidationError, validate_token
from dotenv import load_dotenv

from bot.app import App
from bot.config import Config, is_production_env, is_tf_ge_1h
from bot.strategy.realtime import StrategyRT
from bot.utils.helpers import DEPENDENCY_PROFILES


def check(cfg: Config) -> None:
    """Comprueba dependencias, configuración y estrategia sin iniciar ningún cliente."""
    print(f"Python {sys.version.split()[0]}")
    for package in ("aiogram", "aiohttp", "pybit", "websockets", "numpy", "matplotlib", "pillow", "python-dotenv"):
        print(f"  {package} {version(package)}")
    if cfg.telegram_token:
        try:
            validate_token(cfg.telegram_token)
        except TokenValidationError:
            raise ValueError("Formato de TELEGRAM_BOT_TOKEN incorrecto") from None
    enabled = [
        {tf for tf in tfs if not is_production_env(cfg.app_env) or is_tf_ge_1h(tf)}
        for tfs in cfg.symbols_by_tf.values()
    ]
    streams = sum(map(len, enabled))
    if not streams:
        raise ValueError("Ninguna temporalidad habilitada. En producción usa 1h o más")
    print(
        f"{cfg.market} | {'testnet' if cfg.bybit_testnet else 'red principal'} | "
        f"{len(cfg.symbols_by_tf)} símbolos | {streams} combinaciones | perfil {cfg.dependency_profile}"
    )
    legacy = [key for key in ("ATR_TP_MULT", "ATR_SL_MULT", "REFRACTORY_SECONDS") if key in os.environ]
    if legacy:
        print(f"AVISO: opciones antiguas sin efecto en esta estrategia: {', '.join(legacy)}.")
    profile = DEPENDENCY_PROFILES[cfg.dependency_profile]
    if not any({root, *deps} <= tfs for root, deps in profile.items() for tfs in enabled):
        print(f"AVISO: las temporalidades iniciales no permiten entradas con el perfil {cfg.dependency_profile}.")
    print("Telegram configurado" if cfg.telegram_token else "Modo consola")
    if cfg.web_enabled:
        print(f"Monitor web de solo lectura en {cfg.web_host}:{cfg.web_port}")
    if cfg.telegram_token and not cfg.tg_admin_chat_id:
        print("AVISO: Telegram sin restricción de usuario. Configura TG_ADMIN_CHAT_ID para limitarlo.")
    print("Extra de IA instalado" if find_spec("openai") else "Extra de IA opcional sin instalar")
    if cfg.execute_orders:
        problem = cfg.execution_blocker()
        if problem:
            print(f"AVISO: EXECUTE_ORDERS=1, ejecución bloqueada porque {problem}")
        else:
            print("AVISO: el arranque normal habilitará órdenes. Usa --paper para simular.")
    else:
        print("Órdenes desactivadas")
    if cfg.native_stop_pct:
        blocker = cfg.native_stop_blocker()
        print(f"Stop en Bybit sin efecto, {blocker}" if blocker else "Stop de protección en Bybit activado")
    strategy = StrategyRT("BTCUSDT", "1m", chandelier_period=cfg.chandelier_period)
    for n in range(200):
        price = 100 + (n % 20)
        strategy.on_candle_close(
            {
                "open": price,
                "high": price + 1,
                "low": price - 1,
                "close": price,
                "closed_at": (n + 1) * 60_000 - 1,
            }
        )
    if not strategy.last_condition:
        raise RuntimeError("La estrategia no generó un estado de mercado")
    print("Diagnóstico local correcto. 200 velas simuladas, sin conexiones externas.")


async def amain(cfg: Config | None = None) -> None:
    app = App(cfg or Config())
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()
    if task:
        with contextlib.suppress(NotImplementedError, RuntimeError):
            loop.add_signal_handler(signal.SIGTERM, task.cancel)
    try:
        await app.start()
    finally:
        await app.shutdown(
            broadcast_text="🚧 El bot se está deteniendo. Cuando vuelva a estar en línea, envía /start para suscribirte."
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="BotCrypto para Bybit")
    parser.add_argument("--check", action="store_true", help="Valida en local sin conectar a servicios externos")
    parser.add_argument("--web", action="store_true", help="Activa el monitor web de solo lectura en este proceso")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--paper", action="store_true", help="Solo consola y datos públicos, sin órdenes ni Telegram")
    mode.add_argument("--paper-service", action="store_true", help="Simulación privada con Telegram y PostgreSQL")
    args = parser.parse_args()
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    try:
        if args.paper:
            cfg = Config(paper_only=True, paper_database_url="", telegram_token="", telegram_webapp_url="")
        elif args.paper_service:
            cfg = Config(paper_only=True)
        else:
            cfg = Config()
        if args.web:
            cfg = replace(cfg, web_enabled=True)
        if (args.paper_service or os.getenv("RAILWAY_PROJECT_ID") or os.getenv("RAILWAY_SERVICE_ID")) and not (
            args.check or cfg.paper_database_url
        ):
            raise ValueError("La simulación de Railway requiere PAPER_DATABASE_URL")
        if args.check:
            check(cfg)
        else:
            asyncio.run(amain(cfg))
    except (KeyboardInterrupt, asyncio.CancelledError):
        logging.info("Bot detenido")
    except (ValueError, TokenValidationError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
