# BotCrypto

Bot en Python para seguir mercados de Bybit V5, evaluar señales al cierre de cada vela y llevar posiciones simuladas. Funciona en consola o con un bot de Telegram. La ejecución de órdenes es opcional.

## Volver a arrancar

Usa Python 3.12 a 3.15. El proyecto incluye `uv.lock` y una exportación para pip. Ejecuta los comandos desde la carpeta que contiene este archivo.

Si ya tienes un `.env`, **consérvalo**. Revisa especialmente `EXECUTE_ORDERS`, `BYBIT_TESTNET`, `AUTO_OPEN_POSITIONS`, `TG_ADMIN_CHAT_ID` y las credenciales antes del arranque normal. Para empezar con un archivo nuevo puedes usar `cp -n .env.example .env` en macOS o Linux.

### Con uv

Instala [uv](https://docs.astral.sh/uv/getting-started/installation/) si aún no lo tienes.

```bash
uv sync --locked --python 3.14
uv run --locked python -m bot --check
uv run --locked python -m bot --paper
```

En PyCharm selecciona el intérprete `.venv/bin/python` o `.venv\Scripts\python.exe` en Windows. Configura la ejecución por **nombre de módulo** con `bot`, el directorio raíz del proyecto y el parámetro `--paper`.

### Con pip

```bash
python3.14 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip check
python -m bot --check
python -m bot --paper
```

En PowerShell puedes crear el entorno con `py -3.14 -m venv .venv` y activarlo con `.venv\Scripts\Activate.ps1`.

### Qué hace cada arranque

| Comando | Comportamiento |
| --- | --- |
| `python -m bot --check` | Valida configuración y versiones, y procesa 200 velas sintéticas. No abre conexiones ni comprueba si las claves son válidas. |
| `python -m bot --paper` | Usa datos públicos. Fuerza consola, deshabilita órdenes, claves privadas y Telegram para ese proceso. Respeta la red indicada por `BYBIT_TESTNET`. |
| `python -m bot` | Utiliza la configuración completa. Con token inicia Telegram bajo demanda. Sin token sigue los símbolos configurados en consola. Puede enviar órdenes si las habilitaste. |

Los puntos de entrada anteriores `python -m bot.main` y `python -m bot.app` conservan las mismas opciones. Usa `Ctrl+C` para detener el proceso. Las variables del proceso tienen prioridad sobre el archivo `.env` de la raíz.

Para observar un cierre rápido en testnet y también cargar los intervalos del perfil Light, usa este ejemplo en macOS o Linux.

```bash
BYBIT_TESTNET=1 BOT_ENV=dev MARKET=spot SYMBOLS=BTCUSDT TIMEFRAMES=1m,15m,1h \
  DEPENDENCY_PROFILE=Light AUTO_OPEN_POSITIONS=1 uv run --locked python -m bot --paper
```

Verás mensajes de carga del histórico y precios. Los mensajes `[MARKET]` aparecen al cierre de una vela. Una entrada depende de las condiciones de la estrategia y puede tardar. El intervalo de 1 minuto de este ejemplo sirve para comprobar la recepción de datos.

## Configuración

Consulta [el ejemplo de entorno](.env.example) y [la configuración](bot/config.py). El ejemplo usa dos símbolos, testnet y ejecución desactivada. Sin archivo de configuración, la aplicación utiliza datos públicos de la red principal y mantiene las órdenes apagadas.

| Variable | Uso |
| --- | --- |
| `MARKET` | `spot`, `linear` o `inverse`. En inversos solo se reciben datos y se simulan señales. Usa símbolos como `BTCUSD` para inversos. |
| `SYMBOLS`, `TIMEFRAMES` | Listas separadas por comas. Distingue `1m` de `1M`. En consola determinan las suscripciones iniciales. |
| `BYBIT_TESTNET` | `1` selecciona testnet para REST y WebSocket. `0` selecciona la red principal. Es independiente del permiso de operar. |
| `WARMUP_ENABLED`, `WARMUP_LIMIT` | Carga de velas cerradas y recuperación de huecos por REST. El límite admite de 1 a 1000. El ejemplo usa 200. |
| `TRADE_DIRECTION` | `BUY`, `SELL` o `BOTH`. Las entradas automáticas en spot requieren `BUY`. |
| `AUTO_OPEN_POSITIONS` | Registra las posiciones en el gestor local para parciales y seguimiento. El permiso de enviar órdenes lo controla `EXECUTE_ORDERS`. |
| `USE_TRADES_FOR_TPSL` | Con `1` evalúa también precios de operaciones individuales, además del ticker. |
| `USE_FAKE_CAPITAL_WHEN_DRY`, `FAKE_CAPITAL_USDT` | Activa el saldo ficticio y define su valor inicial. Los resultados de la simulación se guardan en memoria. |
| `ORDER_QTY`, `ORDER_USD`, `ORDER_PCT` | El primer valor positivo en ese orden define la cantidad base de referencia, el importe fijo o la fracción del capital. `0.01` equivale al 1 %. Cada entrada spot en pares USDT tiene un mínimo de **10 USDT**. En lineales solo el cálculo porcentual se multiplica por `FUTURES_LEVERAGE`. |
| `FUTURES_LEVERAGE`, `FUTURES_MARGIN_MODE` | Preferencias para futuros. El apalancamiento admite enteros de 1 a 125 y el margen acepta `isolated` o `cross`. El arranque no modifica esos valores en Bybit. |
| `TP1_PCT`, `TP2_PCT` | Distancias al precio de entrada como fracciones. `0.003` equivale al 0,3 %. |
| `TP1_FRAC`, `TP2_FRAC` | Fracciones de la cantidad inicial. Su suma no debe superar 1. |
| `TRAILING_TYPE`, `TRAIL_PCT`, `CHAND_K`, `CHAND_PERIOD` | Seguimiento porcentual o con `chandelier` basado en el ATR de entrada. El período predeterminado es 14. Los cambios se aplican a posiciones nuevas. En spot la estrategia espera a TP1 antes de activar la salida por seguimiento. |
| `FEE_RATE_SPOT`, `FEE_RATE_LINEAR` | Comisiones estimadas para la simulación o cuando faltan datos de la ejecución. |

Si retomas un `.env` antiguo, `ATR_TP_MULT`, `ATR_SL_MULT` y `REFRACTORY_SECONDS` se siguen leyendo por compatibilidad. La estrategia de este proyecto ya no los usaba. El diagnóstico los identifica para que puedas revisar tus ajustes de TP, seguimiento y reentrada.

El arranque consulta el catálogo del mercado para omitir símbolos que ya no están disponibles en esa red. Si el catálogo no responde, intenta las suscripciones configuradas y registra una advertencia. La lista predeterminada ya no incluye `TONUSDT`.

El histórico se carga progresivamente. Con todos los pares puede tardar varios segundos. Si Bybit limita las consultas, el bot espacia y reintenta las lecturas públicas. Si la carga inicial falla, intenta recuperar los datos al siguiente cierre de vela antes de evaluar una entrada. Consulta los [límites de Bybit V5](https://bybit-exchange.github.io/docs/v5/rate-limit).

### Perfiles de entrada

La estrategia calcula EMA de 10 y 55 períodos, ADX, ATR y el oscilador LazyBear. Con al menos 100 velas cerradas, NumPy calcula las métricas de régimen sobre las últimas 200 disponibles. Para cada entrada se exige que sus intervalos de confirmación estén activos y respalden la misma dirección. La carga inicial y la recuperación de velas perdidas actualizan los indicadores sin reproducir órdenes antiguas.

| `DEPENDENCY_PROFILE` | Entrada | Confirmación |
| --- | --- | --- |
| `Light` | 15m | 1h |
| `Intraday` | 15m | 1h y 4h |
| `Intraday` | 1h | 4h y 12h |
| `Swing` | 4h | 12h |
| `Swing` | 1d | 1w |
| `Pruebas (no usar)` | 1m | Ninguna. Reservado para ensayos. |

Con `BOT_ENV=prod` se excluyen los intervalos inferiores a una hora. En ese entorno Light queda sin entrada. Para Intraday en consola puedes configurar `TIMEFRAMES=1h,4h,12h`. El diagnóstico avisa si los intervalos iniciales no completan ningún plan del perfil.

### Cómo leer una señal en Telegram

**🎛 Modo** elige la dirección y el mercado. **🎯 Operar** elige el perfil de cada símbolo. Al cerrar la vela de entrada, el bot exige que la última vela cerrada procesada de **cada** intervalo superior del plan cumpla las condiciones en la misma dirección. Por ejemplo, con Light a las 10:15 se contrasta el cierre de 15 minutos con el cierre horario de las 10:00. El precio que se mueve entre cierres sirve para vigilar posiciones y alertas.

| Dirección de entrada | Orden del precio y las medias | LazyBear y ADX, una de las dos combinaciones |
| --- | --- | --- |
| `BUY` (alcista) | Cierre > EMA10 > EMA55 | Verde claro con ADX ascendente o rojo oscuro con ADX descendente |
| `SELL` (bajista) | Cierre < EMA10 < EMA55 | Rojo claro con ADX ascendente o verde oscuro con ADX descendente |

- En ambas direcciones el ADX de 14 períodos debe ser **mayor que 23 y como máximo 34**. Se comparan sus tres últimas lecturas sin redondear. Por ejemplo, 24 → 25 → 26 es ascendente y 24 → 26 → 25 no cumple ninguna pendiente.
- En la vela de entrada hay un filtro adicional. Tras rojo oscuro, desde el sexto verde claro consecutivo se bloquea esa vía de compra. Tras verde oscuro se aplica lo mismo al sexto rojo claro para venta. Este contador no se exige para confirmar en los intervalos superiores.
- `BOTH` acepta cualquiera de las dos direcciones y en el menú solo está disponible con futuros lineales. En spot, `SELL` permite simular la dirección bajista. Las entradas reales de spot solo admiten `BUY`.
- En `/cond_all`, el texto de mercado describe los indicadores. Una clasificación de tendencia por sí sola no abre ni bloquea una posición. El bot comprueba también el perfil, las posiciones existentes y, si está activa la protección de reentrada, un toque a la EMA55 y una nueva señal del mismo lado.
- En spot, el cierre automático por cambio de tendencia y el stop de seguimiento esperan a que el precio alcance TP1. Antes de TP1 una caída puede dejar la posición abierta. Los objetivos predeterminados son el 0,3 % para vender el 60 % y el 0,5 % para vender otro 20 % del tamaño inicial. Cada parcial depende de los límites del instrumento.

### Mínimo de compra y salidas spot

En pares spot cotizados en USDT, cada tamaño positivo se ajusta a un **mínimo de 10 USDT** en todos los perfiles, intervalos y modos. Con el 1 % de 400 USDT, el importe solicitado será 10 USDT (2,5 % efectivo). Con el 1 % de 2.000 USDT será 20 USDT. Si los tres tamaños están en cero, el bot conserva el tamaño desactivado. Si el capital simulado no alcanza, omite la apertura. La regla no modifica los contratos de futuros ni convierte la divisa de otros pares.

Las compras reales se piden por importe con [`marketUnit=quoteCoin`](https://bybit-exchange.github.io/docs/v5/order/create-order) sin préstamo. Si fijas una cantidad base, el precio de la señal determina el presupuesto en USDT. El inventario se toma de la ejecución confirmada y descuenta las comisiones cobradas en moneda base. Un llenado incompleto puede quedar por debajo de lo solicitado. El bot no envía otra compra para compensarlo.

Las ventas usan las unidades disponibles y los [filtros del instrumento](https://bybit-exchange.github.io/docs/v5/market/instrument). Si el parcial o el resto redondeado quedan por debajo del mínimo, se conserva esa cantidad para la salida posterior. El seguimiento se activa al alcanzar TP1 aunque se omita la venta. Con un mínimo de venta de 5 USDT y una entrada de 10 USDT, vender el 60 % dejaría unos 4 USDT. El segundo parcial sería de unos 2 USDT. Con los precios objetivo predeterminados se conserva el 100 % hasta el cierre. La simulación usa 5 USDT como referencia si falla la consulta pública. Los saltos de precio y los cambios de filtros pueden impedir una venta real.

## Backtest histórico

La [guía de reproducción](backtest/README.md) explica cómo comparar los seis planes, los filtros ADX, los costes y el valor de las posiciones abiertas con datos públicos de Bybit. El estudio mantiene separadas la versión fraccionaria original y la versión con mínimo de 10 USDT. Sus dependencias, históricos y resultados se quedan fuera del contenedor del bot.

## Railway con precios reales y Telegram privado

El [Dockerfile](Dockerfile) instala con `uv.lock` las dependencias de ejecución de Python 3.14, omite el extra de IA y ejecuta el diagnóstico durante la construcción. El contenedor inicia `python -m bot` y solo lee las variables del servicio. Mantén una única réplica activa sin suspensión. El bot consulta Telegram por *polling* y abre conexiones salientes a Bybit. No requiere dominio, puerto público ni comprobación HTTP. El archivo [railway.json](railway.json) documenta la configuración heredada. Para servicios nuevos revisa los ajustes del servicio o la [configuración actual de Railway](https://docs.railway.com/config-as-code).

En **Variables** del servicio añade `TELEGRAM_BOT_TOKEN` de BotFather y `TG_ADMIN_CHAT_ID` con el ID positivo de tu chat privado. Guarda el token únicamente como secreto. El resto de la configuración para este modo se puede pegar en el [editor de variables de Railway](https://docs.railway.com/variables).

```dotenv
BYBIT_TESTNET=0
EXECUTE_ORDERS=0
MARKET=spot
TRADE_DIRECTION=BUY
BOT_ENV=dev
DEPENDENCY_PROFILE=Light
TIMEFRAMES=1m,15m,1h
AUTO_OPEN_POSITIONS=1
USE_FAKE_CAPITAL_WHEN_DRY=1
TG_MIRROR_ENABLED=0
```

- `BYBIT_TESTNET=0` selecciona los precios de la red principal. `EXECUTE_ORDERS=0` mantiene las operaciones en el saldo ficticio. Deja sin configurar las claves privadas de Bybit y OpenAI.
- `BOT_ENV=dev` habilita los 15 minutos de Light incluso en el entorno de Railway llamado `production`. El intervalo de 1 minuto sirve para observar el mercado. Si omites `SYMBOLS`, se usa la lista de pares del proyecto.
- Aplica los cambios de variables y comprueba en los registros que aparecen `órdenes desactivadas` y `Run polling for bot`. Usa un único proceso por token. Para probar en local mientras Railway sigue activo usa `python -m bot --paper`, que deja Telegram en manos de Railway.
- Abre el chat privado y envía `/start`. Si el menú no aparece, comprueba que `TG_ADMIN_CHAT_ID` corresponde a tu cuenta personal y que no hay otro proceso usando el mismo token.
- Elige **🎯 Operar → BTCUSDT → Light** para seguir ese par. El bot cargará las velas cerradas de 15 minutos y 1 hora y abrirá los canales de precios y velas. Comprueba los canales con `/ws` y los indicadores con `/cond_all`. Las suscripciones y el saldo simulado se guardan en memoria. Tras un reinicio hay que volver a elegir el plan.
- Para actualizar el código mediante la [CLI de Railway](https://docs.railway.com/cli), comprueba el destino con `npx @railway/cli status` y ejecuta `npx @railway/cli up --service botcrypto` desde la raíz del proyecto vinculado. Si ya tienes la CLI instalada, puedes usar `railway` en lugar de `npx @railway/cli`. El despliegue por CLI incluye los archivos locales al volver a ejecutar `up`.

## Telegram

Para probar Telegram con operaciones simuladas, configura `TELEGRAM_BOT_TOKEN`, `TG_ADMIN_CHAT_ID` y `EXECUTE_ORDERS=0`. Ejecuta `python -m bot` y escribe `/start`. Desde **Operar** elige el símbolo, el perfil y, cuando corresponda, el intervalo de entrada. Se activarán las confirmaciones necesarias.

- Con un ID de administrador positivo solo se aceptan mensajes y botones de ese usuario en su chat privado. Con `0`, la simulación queda abierta a otros usuarios del bot. Los ajustes de mercado y estrategia son compartidos.
- `/ws` y `/ws_status` muestran las conexiones. `/cond` y `/cond_all` consultan indicadores. `/get_profile BTCUSDT` y `/set_profile BTCUSDT Light` consultan o cambian el perfil.
- `/alerts` permite crear alertas de precios y suscribirse a liquidaciones. `/alerts_list`, `/stats`, `/wallet` y `/trades` muestran los datos disponibles según el modo.
- **Trades** permite cerrar una simulación o la posición de un plan. Cada botón está vinculado a esa posición. En futuros, los botones de cierre por símbolo en Bybit pueden afectar también a posiciones manuales.
- **Planes** permite cancelar suscripciones. Si hay una posición real asociada, la interfaz pide confirmar su cierre a mercado. **Trades** y `/closeall` incluyen operaciones de cierre sobre la cuenta. El cierre global abarca también posiciones lineales que se hayan abierto fuera del bot.
- En futuros, **Ajustes** distingue el apalancamiento usado para calcular la cantidad y el modo de margen consultado en Bybit. Si hay ejecución activa, elegir el apalancamiento desde **Modo** intenta aplicarlo a todos los pares configurados. El cambio de margen en cuentas unificadas afecta a toda la cuenta y pide confirmación. Consulta los [tipos de cuenta](https://bybit-exchange.github.io/docs/v5/acct-mode) y el [cambio de margen](https://bybit-exchange.github.io/docs/v5/account/set-margin-mode).
- `/stop` cancela el seguimiento, las alertas y las liquidaciones del chat. **Las posiciones en Bybit siguen abiertas.** Al detener el proceso también cesa la gestión de parciales y stops locales.
- Para reflejar mensajes en un canal configura `TG_CHANNEL_ID` y activa `TG_MIRROR_ENABLED=1`. Revisa quién tiene acceso al canal. El espejo está desactivado por defecto.

### Sentimiento e IA opcional

`/fng_now` consulta los índices de CNN y Alternative.me. El envío diario se programa a las 05:00 UTC para los chats suscritos. Si falta un proveedor, se identifica como no disponible. El análisis opcional usa ambos índices y puede generar consumo facturable en la cuenta de OpenAI.

Con uv usa `uv sync --locked --extra ai` y `uv run --locked --extra ai python -m bot`. Con pip puedes instalar el cliente mediante `python -m pip install "openai>=3.76.1,<4"`. Configura `OPENAI_API_KEY` y un modelo disponible en tu cuenta mediante `OPENAI_MODEL`. Sin el extra o sin la clave se omite la interpretación de IA.

## Antes de habilitar una cuenta de Bybit

1. Revisa la red, el mercado, el tamaño, el modo de margen y el apalancamiento. Para pruebas privadas usa credenciales de testnet y `BYBIT_TESTNET=1`. Testnet acepta órdenes de prueba. El modo `--paper` deshabilita cualquier orden.
2. El proceso solo puede activar la ejecución si arrancó con `EXECUTE_ORDERS=1`, `BYBIT_API_KEY`, `BYBIT_API_SECRET` y un mercado compatible. Si hay Telegram también requiere el administrador privado. También comprueba la cartera y espera la confirmación del canal privado de ejecuciones. Si falta algún requisito, el arranque desactiva la ejecución. El interruptor de Telegram no puede conceder ese permiso inicial.
3. Si pausas las órdenes, quedan en pausa las salidas automáticas de las posiciones reales. Para reanudar, cierra las simulaciones que sigan abiertas desde **Trades**. Los cierres automáticos se limitan a la cantidad registrada por el proceso. Un acuse de recepción no prueba que una orden se haya ejecutado. Si la ejecución queda sin confirmar, revisa directamente la posición y el historial antes de reintentar o reiniciar. [Órdenes V5](https://bybit-exchange.github.io/docs/v5/order/create-order) y [ejecuciones privadas](https://bybit-exchange.github.io/docs/v5/websocket/private/execution).
4. **El estado no persiste entre reinicios.** Comprueba las posiciones abiertas en Bybit antes de retomar el bot. El gestor local no reconstruye automáticamente las posiciones previas, sus stops, las suscripciones, el saldo ficticio ni el historial de Telegram. Los resultados locales pueden incluir comisiones estimadas. Las pruebas de software no miden la rentabilidad.

Mantén el archivo `.env` fuera del repositorio. Usa credenciales con los permisos mínimos necesarios y sin retiros. No compartas los registros sin revisar su contenido.

## Desarrollo y comprobaciones

```bash
uv sync --locked
uv pip check
uv run --locked ruff check bot tests
uv run --locked ruff format --check bot tests
uv run --locked python -m pytest -q
```

Las pruebas usan mensajes sintéticos, un servidor WebSocket local y clientes simulados. Cubren la estrategia de referencia, el cierre y recuperación de velas, órdenes y parciales, permisos de Telegram y generación de PNG. La integración continua repite el diagnóstico y las pruebas en Python 3.12, 3.13, 3.14 y 3.15.

Para verificar también los tipos de la integración opcional, instala el extra y usa Pyright. El siguiente ejemplo usa el intérprete de macOS o Linux.

```bash
uv sync --locked --extra ai
uv tool run --from pyright==1.1.414 pyright --pythonpath .venv/bin/python --pythonversion 3.12 bot
```

Edita las dependencias en `pyproject.toml`. Al actualizar, revisa el cambio en `uv.lock`, regenera `requirements.txt` y vuelve a ejecutar las comprobaciones.

```bash
uv lock --upgrade
uv export --no-dev --no-emit-project --no-hashes -o requirements.txt
uv tool run pip-audit --disable-pip --no-deps -r requirements.txt
```

La auditoría del 29 de diciembre de 2026 detectó CVE-2026-137940 en Pillow 13.0.0. El aviso afecta a operaciones de división y módulo de `ImageMath`. El bot no usa esas operaciones y limita los iconos a PNG. Revisa la disponibilidad de una versión corregida al actualizar. [Aviso de Pillow](https://github.com/advisories/GHSA-rr9w-vmjp-9cg9).

### Dónde está cada parte

- [Entrada y diagnóstico](bot/main.py), [configuración](bot/config.py) y [orquestador](bot/app.py).
- [Datos públicos REST](bot/rest/bybit_rest.py), [órdenes](bot/rest/bybit_trader.py), [ejecuciones](bot/rest/executions.py) y [WebSocket](bot/ws/).
- [Estrategia](bot/strategy/realtime.py), [indicadores](bot/indicators/), [gestión de posiciones](bot/positions/manager.py) y [alertas](bot/alerts/).
- [Telegram](bot/notify/telegram.py), [consola](bot/notify/console.py) y [gráficos en memoria](bot/notify/media.py).
