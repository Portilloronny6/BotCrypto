# Bot Criptomonedas

Bot de trading con streaming en tiempo real para Bybit (spot y futuros), notificaciones por Telegram y visualización de
señales/condiciones de mercado.

Este commit realiza una pasada de documentación y pequeñas mejoras internas de estructura SIN cambiar el comportamiento
actual. Se agregaron docstrings, comentarios y este README para facilitar el mantenimiento.

## Características

- Estrategia en tiempo real basada en EMA(10/55) + ADX(14) + LazyBear.
- Conexiones WebSocket para velas (kline), ticker y trades.
- Notificador por Telegram (aiogram) con menú interactivo y publicación de señales.
- Gráficos: tarjetas de trades e imágenes de velas con indicadores.
- Integración REST para traer velas e información de instrumentos (Bybit v5 API pública).

## Requisitos

- Python 3.10 o superior.
- Dependencias listadas en `requirements.txt`.

Instalación de dependencias:

```
pip install -r requirements.txt
```

## Configuración

La configuración principal vive en `bot/config.py` y variables de entorno `.env`.

Variables típicas:

- `BYBIT_API_KEY` y `BYBIT_API_SECRET`: credenciales si desea ejecutar órdenes.
- `TELEGRAM_BOT_TOKEN`: token del bot (BotFather).
- `LOG_LEVEL`: nivel de logging (INFO, DEBUG, etc.).

Puede copiar `.env` de ejemplo y ajustarlo a sus valores locales.

## Estructura principal

- `bot/app.py`: Orquestador. Crea workers de WS, estrategias, maneja notificaciones y ejecución (opcional) de órdenes.
  Expone muchos métodos auxiliares usados por Telegram.
- `bot/strategy/realtime.py`: Implementación de la estrategia RT (EMA(10/55)+ADX+LazyBear). Mantiene estado incremental
  y expone `on_candle_close()`.
- `bot/strategy/base.py`: Protocolo/contrato para estrategias.
- `bot/notify/telegram.py`: Notificador basado en aiogram con comandos, menús y render de recursos.
- `bot/utils/`: Utilidades de gráficos y helpers.
- `bot/rest/`: Integraciones REST con Bybit (público v5).
- `bot/ws/`: Workers WebSocket (kline/ticker/trade y privados de fills).
- `bot/positions/`: Gestión de posiciones, TP/SL y modelos.
- `bot/alerts/`: Alertas por precio y liquidaciones.

## Cómo ejecutar

Hay dos puntos de entrada posibles según su flujo:

1) Iniciar el orquestador (recomendado si usará Telegram y streaming):

```
python -m bot.main
```

2) Iniciar solo la app con su propio ciclo de eventos:

```
python -m bot.app
```

Asegúrese de haber configurado previamente `.env` y `bot/config.py`.

## Estrategia (resumen)

La clase `StrategyRT` actualiza, en cada cierre de vela, los indicadores:

- EMA(10) y EMA(55) sobre el cierre.
- ATR(14), ADX(14) y oscilador LazyBear (positivo/negativo y pendiente).

Construye una “condición de mercado” informativa (matriz precio vs EMAs, color LazyBear y pendiente ADX) y evalúa
condiciones de entrada para BUY/SELL. También publica flags de cierre para posiciones abiertas. Se añade un análisis de
“régimen” (UP/DOWN/RANGE/TRANSITION) con confianza para filtrar señales contra tendencia dominante. La lógica original
no fue modificada.

## Documentación agregada

- Docstrings de módulo y funciones en:
    - `bot/strategy/realtime.py`
    - `bot/strategy/base.py`
    - `bot/utils/generate_candle_chart.py`
    - `bot/utils/generate_trade_cards.py`
    - `bot/notify/telegram.py` (docstring de módulo)
    - `bot/rest/bybit_rest.py` ya contaba con docstrings de funciones.
- Comentarios adicionales aclarando decisiones y formatos.

## Buenas prácticas y próximos pasos sugeridos

- Mantener el contrato de la estrategia (`Strategy.on_candle_close`) para favorecer el intercambio de implementaciones.
- Añadir tests unitarios para la estrategia y utilidades (por ejemplo, pruebas con series conocidas de
  EMA/ADX/LazyBear).
- Extraer patrones repetidos a pequeñas funciones puras (ya se añadieron algunos helpers en comentarios) cuando se
  cuente con tests para resguardar el comportamiento.
- Documentar de forma progresiva métodos específicos de `App` y `TelegramNotifier` (los más usados ya tienen docstrings
  a nivel de módulo/clase; el archivo es grande y conviene documentar por secciones conforme se agreguen tests).

## Licencia

Uso interno/privado. Ajuste esta sección según corresponda.
