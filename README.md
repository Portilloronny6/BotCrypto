# BotCrypto

Bot en Python para seguir mercados de Bybit V5, evaluar señales al cierre de cada vela y llevar posiciones simuladas. Funciona en consola o con un bot de Telegram. En Railway funciona exclusivamente en simulación con PostgreSQL. La ejecución de órdenes solo está disponible fuera de ese servicio, sin persistencia.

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
| `python -m bot --paper --web` | Inicia una simulación local con [monitor de solo lectura](http://127.0.0.1:8765). Tiene su propia cartera en memoria. |
| `python -m bot --paper-service` | Simulación persistente con Telegram privado y PostgreSQL. Bloquea órdenes reales. |
| `python -m bot` | Utiliza la configuración completa. Con token inicia Telegram bajo demanda. Sin token sigue los símbolos configurados en consola. Puede enviar órdenes si las habilitaste. |

Los puntos de entrada anteriores `python -m bot.main` y `python -m bot.app` conservan las mismas opciones. Usa `Ctrl+C` para detener el proceso. Las variables del proceso tienen prioridad sobre el archivo `.env` de la raíz.

Para observar un cierre rápido en testnet y también cargar los intervalos del perfil Light, usa este ejemplo en macOS o Linux.

```bash
BYBIT_TESTNET=1 BOT_ENV=dev MARKET=spot SYMBOLS=BTCUSDT TIMEFRAMES=1m,15m,1h \
  DEPENDENCY_PROFILE=Light AUTO_OPEN_POSITIONS=1 uv run --locked python -m bot --paper
```

Verás mensajes de carga del histórico y precios. Los mensajes `[MARKET]` aparecen al cierre de una vela. Una entrada depende de las condiciones de la estrategia y puede tardar. El intervalo de 1 minuto de este ejemplo sirve para comprobar la recepción de datos.

## Monitor web y Mini App de Telegram

En el chat privado del administrador pulsa **Monitor** o envía `/monitor` para abrir **CryptoPortillo**. En la simulación persistente solo la cuenta configurada en `TG_ADMIN_CHAT_ID` puede usar los comandos del bot y entrar desde Telegram.

Para ver el panel en una pantalla grande, abre el engranaje de la Mini App y pulsa **Vincular navegador**. Abre la dirección que aparece e introduce el código en ese equipo. El código caduca en 90 segundos y se puede usar una sola vez. Mantén el código en privado. Cada navegador puede explorar su propio gráfico, pero todos los dispositivos vinculados tienen acceso de lectura a los mismos planes, operaciones y mensajes de la simulación.

| Vista | Qué puedes consultar |
| --- | --- |
| Gráfico | Velas y volumen de Bybit, escala lineal o logarítmica, EMA 10 y 55, LazyBear, ADX 14 y ATR 14. Toca el icono de indicadores para configurar las series y las marcas de entrada, salida, TP y stop. |
| Mercados | Pares disponibles en la red del bot, precio y cambio de 24 h. La minigráfica usa los últimos cierres del plan. El filtro muestra los pares en seguimiento. |
| Bot y planes | Perfil, intervalo de entrada, confirmaciones, régimen, fuerza de tendencia y condiciones pendientes de la última vela cerrada. |
| Operaciones | Posiciones abiertas y sus detalles, saldo simulado si corresponde y hasta 100 cierres. El PnL abierto es bruto sobre la cantidad restante. El resultado del cierre es neto. La simulación de futuros usa el precio de marca. |
| Telegram | Hasta 200 envíos y ediciones confirmados desde la activación del monitor, con búsqueda por texto o símbolo. Incluye texto, pies de foto y tipo de adjunto. Los mensajes anteriores a la captura y los archivos adjuntos quedan fuera del registro. |

Para estirar las velas, arrastra los números del eje derecho hacia arriba. Arrástralos hacia abajo para comprimirlas. Un doble toque o doble clic en ese eje recupera la escala automática sin cambiar el intervalo de tiempo visible. Funciona en escala lineal y logarítmica.

En **Estrategia** o **Planes**, pulsa **En espera** para ver qué falta en la entrada y en cada confirmación. El detalle compara el cierre con las EMA, muestra las tres últimas lecturas del ADX y explica la combinación pendiente con LazyBear. Con ambas direcciones habilitadas, verás los dos lados hasta que la entrada marque largo o corto. Una señal en un intervalo no garantiza una operación. Los demás intervalos deben coincidir y los bloqueos de entrada se muestran por separado.

El monitor se abre en una posición o en un plan activo si lo hay. **Solo consulta** indica que el bot no sigue esa combinación de par e intervalo. Puedes explorar otros intervalos sin cambiar la estrategia. Las horas están en UTC. La vela en formación cambia en directo y los indicadores avanzan al cierre. El panel usa una ventana de hasta 500 cierres y da prioridad a las últimas 200 muestras del motor cuando están disponibles. El resto se calcula con los mismos indicadores. Si faltan velas, se indica el retraso y se vuelve a consultar Bybit.

Las pantallas que muestran el mismo par e intervalo comparten la suscripción. Tras la primera carga se envían solo los precios y las velas que cambian. Al cambiar de intervalo o recuperar la conexión se vuelve a enviar la serie completa. Cuando se cierra la última pantalla se liberan las suscripciones adicionales del monitor.

La página envía una señal mínima cada 2 segundos porque algunas VPN dejan mudas las conexiones que solo escuchan. Si aun así pasan unos 6 segundos sin datos, abre otra conexión y muestra **Reconectando**.

### Activación

En local ejecuta `uv run --locked python -m bot --paper --web` y abre [127.0.0.1:8765](http://127.0.0.1:8765). Para observar un proceso existente, habilita `WEB_ENABLED=1` al arrancar **ese mismo proceso**. La opción `--web` también lo habilita para un solo arranque y conserva los permisos de ejecución del modo elegido. Evita arrancar otra instancia con el mismo token de Telegram.

En el servicio privado de [Railway](#railway-con-precios-reales-y-simulación-privada), configura un [dominio HTTPS del bot](https://docs.railway.com/cli/domain) apuntando al puerto 8765. Conserva la configuración de simulación, la base privada y la comprobación de salud por comando. Añade estas variables al servicio del bot y sustituye el dominio de ejemplo por el tuyo.

```dotenv
WEB_ENABLED=1
WEB_HOST=0.0.0.0
WEB_PORT=8765
TELEGRAM_WEBAPP_URL=https://tu-servicio.up.railway.app
WEB_PASSWORD=
```

La aplicación instala el [botón de menú de Telegram](https://core.telegram.org/bots/webapps#launching-mini-apps-from-the-menu-button) solo para `TG_ADMIN_CHAT_ID`. Si falla la configuración del menú, el comando `/monitor` ofrece un botón alternativo. Telegram conserva el menú al apagar el servicio. Si retiras la Mini App, restablece el botón del chat antes de liberar el dominio.

- Usa el origen HTTPS sin rutas ni parámetros. Si usas otro proxy, debe admitir WebSocket en `/api/live`. Mantén PostgreSQL fuera del acceso público.
- La Mini App comprueba en el servidor los [datos firmados por Telegram](https://core.telegram.org/bots/webapps#validating-data-received-via-the-mini-app), su antigüedad y la identidad del administrador. Las sesiones viven en memoria hasta 12 horas. Al recargar el navegador o reiniciar el servicio puede hacer falta vincularlo de nuevo.
- Con `WEB_PASSWORD` vacía, el navegador remoto necesita un código de la Mini App. Si habilitas una contraseña adicional, usa una clave exclusiva de al menos 24 caracteres. En modo local, la dirección de bucle local permite consultar sin contraseña desde el equipo.
- En el servicio persistente, el registro de mensajes se conserva en la tabla auxiliar `web_telegram`, separada del historial de operaciones. Las copias de la simulación no incluyen esta tabla. Si falla la escritura, el panel conserva una ventana en memoria. En un bot compartido sin administrador, las carteras y los mensajes privados se ocultan.

Los gráficos usan [TradingView Lightweight Charts™](https://www.tradingview.com/lightweight-charts/). La biblioteca, las fuentes y los iconos se sirven desde el propio proyecto. Consulta los [avisos de licencia](bot/web/static/vendor/NOTICE.txt).

### Si la pantalla se queda cargando

1. Abre el dominio HTTPS en el navegador. Debe mostrar el formulario de acceso, sin los datos de la cuenta. Si ni siquiera aparece y Railway no registra una petición a `/`, prueba la misma dirección desde otra red. Comprueba el dominio, el puerto y si el problema se limita a una conexión o VPN.
2. Si Telegram muestra un aviso de sesión caducada, cierra la Mini App y vuelve a entrar desde **Monitor** en el chat privado del administrador. El navegador externo necesita su propio código. No compartas el código ni la dirección completa de una sesión de Telegram.
3. Si la sesión abre pero no llegan precios, revisa que el proxy permita la conexión WebSocket a `/api/live`. La conexión puede quedar registrada al cerrarse. Si aparece **Datos atrasados**, revisa en `/ws` qué canales de Bybit sigue recibiendo el bot.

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
| `USE_FAKE_CAPITAL_WHEN_DRY`, `FAKE_CAPITAL_USDT` | Activa el saldo ficticio y define su valor inicial. El servicio persistente recupera el saldo guardado en PostgreSQL. Sin base de datos, el saldo es temporal. |
| `ORDER_QTY`, `ORDER_USD`, `ORDER_PCT` | El primer valor positivo en ese orden define la cantidad base de referencia, el importe fijo o la fracción del capital. `0.01` equivale al 1 %. Cada entrada spot en pares USDT tiene un mínimo de **10 USDT**. En lineales solo el cálculo porcentual se multiplica por `FUTURES_LEVERAGE`. |
| `FUTURES_LEVERAGE`, `FUTURES_MARGIN_MODE` | Preferencias para futuros. El apalancamiento admite enteros de 1 a 125 y el margen acepta `isolated` o `cross`. El arranque no modifica esos valores en Bybit. |
| `EXIT_MODE`, `EXIT_STOP_ATR`, `EXIT_TIGHT_ATR` | Salida de las posiciones nuevas. `auto` usa LazyBear + ATR en entradas de 1h o más y la clásica en minutos. `lazybear` y `classic` fijan una para todo. Las distancias son múltiplos del ATR, 3 y 1. Consulta [cómo se cierra una posición](#cómo-se-cierra-una-posición). |
| `NATIVE_STOP_PCT` | Stop de respaldo en Bybit para posiciones reales de futuros. `0`, el valor predeterminado, lo desactiva. `0.005` lo sitúa un 0,5 % más lejos que el stop del bot. Admite hasta `0.2`. Consulta [el stop de respaldo](#stop-de-respaldo-en-bybit). |
| `TP1_PCT`, `TP2_PCT` | Distancias al precio de entrada como fracciones. `0.003` equivale al 0,3 %. |
| `TP1_FRAC`, `TP2_FRAC` | Fracciones de la cantidad inicial. Su suma no debe superar 1. |
| `TRAILING_TYPE`, `TRAIL_PCT`, `CHAND_K`, `CHAND_PERIOD` | Seguimiento porcentual o con `chandelier` basado en el ATR de entrada. El período predeterminado es 14. Los cambios se aplican a posiciones nuevas. Solo afecta a la salida clásica. En spot la estrategia espera a TP1 antes de activar la salida por seguimiento. |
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

- Para largos y cortos, el ADX de 14 períodos debe ser **mayor que 23, sin límite superior**, tanto en la entrada como en cada confirmación. La pendiente se calcula con las tres últimas lecturas sin redondear. Por ejemplo, 33 → 34 → 35 es ascendente y 24 → 26 → 25 no cumple ninguna pendiente.
- En la vela de entrada hay un filtro adicional. Tras rojo oscuro, desde el sexto verde claro consecutivo se bloquea esa vía de compra. Tras verde oscuro se aplica lo mismo al sexto rojo claro para venta. Este contador no se exige para confirmar en los intervalos superiores.
- `BOTH` acepta cualquiera de las dos direcciones y en el menú solo está disponible con futuros lineales. En spot, `SELL` permite simular la dirección bajista. Las entradas reales de spot solo admiten `BUY`.
- En `/cond_all`, el texto de mercado describe los indicadores. Una clasificación de tendencia por sí sola no abre ni bloquea una posición. El bot comprueba también el perfil, las posiciones existentes y, si está activa la protección de reentrada, un toque a la EMA55 y una nueva señal del mismo lado.

### Cómo se cierra una posición

La posición guarda la salida con la que se abrió. Cambiar el ajuste en **Ajustes → Salidas y TPs** o con `EXIT_MODE` solo afecta a las siguientes. En el servicio persistente manda la sesión guardada, así que tras el primer arranque el modo se cambia desde Telegram. `EXIT_STOP_ATR` y `EXIT_TIGHT_ATR` siempre se leen del entorno.

| | LazyBear + ATR | Clásica |
| --- | --- | --- |
| Uso en `auto` | Entradas de 1h, 4h, 1d | Entradas de 1m a 30m |
| Stop inicial | 3 ATR desde la entrada, en spot y futuros | Futuros, EMA55 ± 1 %. En spot no hay hasta TP1 |
| Mientras gana | El stop sigue al mejor precio a 3 ATR | TP1 (0,3 %) vende el 60 %, TP2 (0,5 %) el 20 %, el resto con seguimiento de 0,3 % |
| LazyBear pierde fuerza | El stop se acerca a 1 ATR del mejor precio | No influye |
| Giro de la tendencia | Cierra siempre | Cierra en futuros. En spot, solo después de TP1 |

- En un **largo**, perder fuerza es pasar de verde claro a verde oscuro o a rojo claro. En un **corto**, de rojo claro a rojo oscuro o a verde claro. `BOTH` aplica la regla que corresponde a cada posición. La vela de la señal no cuenta.
- Perder fuerza **no cierra** por sí solo, porque muchas veces es una falsa alarma. Si el precio sigue a favor, la operación continúa con el stop más cerca. El stop nunca retrocede.
- Con margen aislado, el stop inicial no supera el 80 % de la distancia teórica de liquidación. Con 10x queda como máximo cerca del 7,6 % en BTC, y algo más cerca en los pares que exigen más margen de mantenimiento.
- En la salida clásica de spot, una caída antes de TP1 puede dejar la posición abierta. Cada parcial depende de los límites del instrumento.

El [estudio de salidas](backtest/SALIDAS.md) comparó 41 reglas. Con entradas de 1h o más, la nueva mejora a la clásica en 2022-2024, 2025 y 2026, pero la diferencia **no es estadísticamente concluyente**. Acierta menos veces, cerca del 40 %, y gana más en cada acierto. En 15 minutos ninguna salida probada compensa los costes.

#### Cierres hechos fuera del bot

Con órdenes reales, el bot detecta en unos segundos si una posición suya se cierra o se reduce sin que él lo pida, por ejemplo desde la app de Bybit, por una liquidación o por un stop colocado en Bybit. Anota el precio y la comisión de esas ejecuciones, deja libre el símbolo y avisa una vez con el motivo. Si solo se redujo una parte, sigue gestionando el resto. Lo que hayas añadido a mano al mismo símbolo no cuenta como parte del bot.

Tras un corte del canal privado, el bot compara sus posiciones con Bybit y busca las ejecuciones que no recibió. Si Bybit no las publica en 30 segundos, registra el cierre con el último precio y lo marca como **estimado**. También puede ser estimado cuando el bot intenta cerrar y encuentra la posición ya vacía.

#### Stop de respaldo en Bybit

Los stops de la tabla los vigila el bot. Si el proceso se apaga o pierde la red, nadie los ejecuta. `NATIVE_STOP_PCT` añade un segundo stop que vive en Bybit. Está **desactivado por defecto** y requiere `MARKET=linear`, `EXECUTE_ORDERS=1` y `AUTO_OPEN_POSITIONS=1`.

- Se coloca unos segundos después de confirmar la entrada, más lejos que el stop del bot, para que solo actúe si el bot no responde. Con el stop de un largo en 97 y `NATIVE_STOP_PCT=0.005`, el de Bybit queda cerca de 96,5. Si la liquidación está cerca, se queda a mitad de camino entre ambos.
- Avanza con el stop del bot, como máximo una vez cada 10 segundos por símbolo. Tras un apagón se queda en el último nivel enviado.
- Se activa con el **precio de marca** y cierra a mercado. El stop del bot usa el último precio negociado, así que los dos pueden saltar en momentos distintos. Si coinciden, solo se ejecuta uno y se registra una vez.
- Cubre **toda la posición del símbolo**, también lo que añadas a mano. Si pones en Bybit un stop más ajustado, el bot lo respeta hasta que el suyo lo supere.
- Si Bybit lo rechaza, recibirás un aviso. El bot conserva su propio stop y vuelve a intentarlo.
- Al pausar las órdenes o detener el bot, el stop sigue en Bybit pero deja de avanzar. Tras un reinicio, el bot **no recupera** esa posición. Revísala en Bybit.

Un valor muy pequeño puede hacer que Bybit cierre antes que el bot en un movimiento brusco. Uno muy grande aumenta la pérdida posible durante un corte. Un stop a mercado no garantiza el precio de salida. Pruébalo primero en testnet. Se usa el [stop de posición de Bybit V5](https://bybit-exchange.github.io/docs/v5/position/trading-stop).

### Mínimo de compra y salidas spot

En pares spot cotizados en USDT, cada tamaño positivo se ajusta a un **mínimo de 10 USDT** en todos los perfiles, intervalos y modos. Con el 1 % de 400 USDT, el importe solicitado será 10 USDT (2,5 % efectivo). Con el 1 % de 2.000 USDT será 20 USDT. Si los tres tamaños están en cero, el bot conserva el tamaño desactivado. Si el capital simulado no alcanza, omite la apertura. La regla no modifica los contratos de futuros ni convierte la divisa de otros pares.

Las compras reales se piden por importe con [`marketUnit=quoteCoin`](https://bybit-exchange.github.io/docs/v5/order/create-order) sin préstamo. Si fijas una cantidad base, el precio de la señal determina el presupuesto en USDT. El inventario se toma de la ejecución confirmada y descuenta las comisiones cobradas en moneda base. Un llenado incompleto puede quedar por debajo de lo solicitado. El bot no envía otra compra para compensarlo.

Las ventas usan las unidades disponibles y los [filtros del instrumento](https://bybit-exchange.github.io/docs/v5/market/instrument). Si el parcial o el resto redondeado quedan por debajo del mínimo, se conserva esa cantidad para la salida posterior. El seguimiento se activa al alcanzar TP1 aunque se omita la venta. Con un mínimo de venta de 5 USDT y una entrada de 10 USDT, vender el 60 % dejaría unos 4 USDT. El segundo parcial sería de unos 2 USDT. Con los precios objetivo predeterminados se conserva el 100 % hasta el cierre. La simulación usa 5 USDT como referencia si falla la consulta pública. Los saltos de precio y los cambios de filtros pueden impedir una venta real.

## Backtest histórico

La [prueba de BTCUSDT en spot](backtest/README.md#btc-intraday-en-cinco-años) compara cinco años con una o dos confirmaciones. Con una confirmación analiza 1h con 4h, 4h con 1d, 6h con 1d y 1d con 1w. Incluye las salidas del perfil y una simulación independiente con cierre diario UTC. El ensayo conserva los perfiles del servicio.

La [guía de reproducción](backtest/README.md) explica cómo comparar los seis planes, los filtros ADX, los costes y el valor de las posiciones abiertas con datos públicos de Bybit. El estudio mantiene separadas la versión fraccionaria original y la versión con mínimo de 10 USDT. Sus dependencias, históricos y resultados se quedan fuera del contenedor del bot.

## Railway con precios reales y simulación privada

El [contenedor](Dockerfile) usa Python 3.14 y arranca con `python -m bot --paper-service`. El servicio exige Telegram privado y PostgreSQL. Ignora claves de Bybit, bloquea las órdenes y desactiva el envío a canales. Estas restricciones se aplican también si el proceso detecta Railway o una conexión `PAPER_DATABASE_URL`. Para probar en local en paralelo, `python -m bot --paper` deja la base y Telegram en manos de Railway.

### Primera instalación

1. Crea un servicio PostgreSQL con volumen persistente y un [bucket privado](https://docs.railway.com/storage-buckets) para las copias en el mismo proyecto. Usa la dirección interna de PostgreSQL. Solo el [monitor opcional](#monitor-web-y-mini-app-de-telegram) necesita un dominio del servicio del bot.
2. Guarda `TELEGRAM_BOT_TOKEN` y `TG_ADMIN_CHAT_ID` en las variables del servicio. El administrador debe tener un ID positivo y usar su chat privado. Deja vacías las claves de Bybit. Configura [referencias de Railway](https://docs.railway.com/variables) con los nombres de tus recursos. En este ejemplo se llaman `Postgres` y `paper-backups`.

```dotenv
PAPER_ONLY=1
PAPER_DATABASE_URL=${{Postgres.DATABASE_URL}}
PAPER_BACKUP_BUCKET=${{paper-backups.BUCKET}}
PAPER_BACKUP_ENDPOINT=${{paper-backups.ENDPOINT}}
PAPER_BACKUP_REGION=${{paper-backups.REGION}}
PAPER_BACKUP_ACCESS_KEY_ID=${{paper-backups.ACCESS_KEY_ID}}
PAPER_BACKUP_SECRET_ACCESS_KEY=${{paper-backups.SECRET_ACCESS_KEY}}
PAPER_STALE_SECONDS=120
PAPER_BOOTSTRAP=0
BYBIT_TESTNET=0
EXECUTE_ORDERS=0
MARKET=spot
TRADE_DIRECTION=BUY
AUTO_OPEN_POSITIONS=1
USE_FAKE_CAPITAL_WHEN_DRY=1
FAKE_CAPITAL_USDT=10000
ORDER_PCT=0.1
WARMUP_ENABLED=1
TG_MIRROR_ENABLED=0
```

3. **Solo para crear una simulación nueva en una base vacía**, cambia `PAPER_BOOTSTRAP` a `1`. Al ver en los registros que la sesión se creó, vuelve a `0` y despliega otra vez. Con `0`, si desaparece la cartera, el bot detiene el arranque en lugar de comenzar de cero. Para una migración inicial se puede usar `PAPER_SEED` con `{"plans":[{"symbol":"BTCUSDT","profile":"Intraday","root":"1h"}],"updates":false}`. Elimínala después del primer inicio. Las credenciales y los permisos nunca se restauran desde la copia.
4. Si el chat es nuevo, usa `/start` y elige **Operar**. El perfil Intraday con entrada en 1h sigue también 4h y 12h. Tras cada reinicio comprueba `/estado`, `/ws`, **Planes** y `/alerts_list`. La sesión guardada tiene prioridad sobre los valores iniciales de capital, estrategia y tamaño. Cambiar de red, de administrador o de bot impide reutilizar por error la cartera.
5. Configura en Railway una réplica del bot, suspensión desactivada, [reinicio Always](https://docs.railway.com/deployments/restart-policy), solapamiento de 0 s, 35 s para finalizar y [comprobación por comando](https://docs.railway.com/deployments/healthchecks) con `python -m bot.paper.health` y 240 s de plazo de arranque. Mantén PostgreSQL sin suspensión y con reinicio automático. El proyecto gestiona estos ajustes en el servicio de Railway. Para actualizar desde la raíz vinculada usa `railway status` y `railway up --service botcrypto --environment production`. Durante el relevo una sola instancia controla la simulación mediante un bloqueo de PostgreSQL.

### Capital y dirección de la simulación

El ejemplo usa 10.000 USDT ficticios y el 10 % por entrada. En spot la primera compra sería de 1.000 USDT. Se reservan los importes de las compras abiertas y, en futuros lineales, el margen de las cantidades pendientes. El tamaño de las entradas porcentuales vuelve a calcularse con el saldo realizado. En futuros el apalancamiento multiplica la exposición. Las comisiones se estiman con las tarifas configuradas.

| Mercado | Modo | Entradas permitidas |
| --- | --- | --- |
| Spot | `BUY` | Compra con saldo ficticio. Una venta se usa para salir de la posición. |
| Futuros lineales | `BUY` | Solo largos. |
| Futuros lineales | `SELL` | Solo cortos. |
| Futuros lineales | `BOTH` | Largos y cortos sucesivos. Una señal opuesta válida puede cerrar la posición y abrir la contraria en una transacción. |

Cada plan admite una posición a la vez. `BOTH` no mantiene dos posiciones simultáneas en el mismo plan. Al cambiar de mercado en Telegram se pide confirmación si se van a quitar planes o cerrar posiciones simuladas. El cambio de modo por sí solo no abre operaciones.

**Corrección del capital antes de la primera operación**. Cambiar solo `FAKE_CAPITAL_USDT` nunca debe reiniciar el saldo de una sesión existente. Para corregir una sola vez el importe inicial, configura `PAPER_INITIAL_CAPITAL_FROM` con el saldo original y `FAKE_CAPITAL_USDT` con el nuevo. Tras verificar `/estado`, vuelve a poner `PAPER_INITIAL_CAPITAL_FROM=0`. Esta acción solo se aplica al saldo exacto sin posiciones, operaciones, resultados ni informes emitidos. Se conservan las muestras anteriores y la fecha del ajuste. La rentabilidad se mide desde la nueva base. Si ya existe una copia del día, se añade otra con sufijo de revisión y la restauración selecciona la última.

### Financiación y liquidación de perpetuos USDT

En Railway y en la consola con `--paper`, el mercado `linear` usa datos públicos de Bybit. Elige el mercado y el margen en Ajustes. Se conservan el modo de margen y el apalancamiento de cada entrada. Para cambiar entre aislado y cruzado primero hay que cerrar los futuros simulados abiertos. El simulador comprueba [los filtros del contrato](https://bybit-exchange.github.io/docs/v5/market/instrument), ajusta las cantidades al lote permitido y reserva el margen y las comisiones de los tramos pendientes. Si la entrada rebasa el límite de una orden de mercado o del apalancamiento permitido, se omite y se indica el motivo.

- **Financiación.** En cada vencimiento del [ticker](https://bybit-exchange.github.io/docs/v5/websocket/public/ticker) se consulta el [historial de tasas liquidadas](https://bybit-exchange.github.io/docs/v5/market/history-fund-rate). El importe se calcula con la cantidad que sigue abierta, la marca y la tasa del vencimiento. Con [tasa positiva](https://www.bybit.com/en/help-center/article/Funding-fee-calculation) paga el largo y cobra el corto. Con tasa negativa se invierten los signos. Una apertura en el instante del corte queda excluida. El pago precede a cualquier reducción o cierre posterior y se descuenta una sola vez del saldo. El resultado total del cierre incluye toda la financiación acumulada.
- **Margen aislado.** Se usa el [precio de liquidación de Bybit](https://www.bybit.com/en/help-center/article/UTA-Trading-Rules-Liquidation-Process), incluido el tipo de mantenimiento y la deducción del [tramo de riesgo](https://bybit-exchange.github.io/docs/v5/market/risk-limit). Si el saldo libre no cubre la financiación, el resto reduce la garantía de esa posición. En tramos superiores se intenta primero reducir la cantidad hasta el tramo anterior. El cierre forzoso usa el [precio de quiebra estimado](https://www.bybit.com/en/help-center/article/Bankruptcy-Price-Perpetual-and-Expiry-Contracts), redondeado al incremento negociable.
- **Margen cruzado.** El patrimonio compartido incorpora las ganancias y pérdidas abiertas y la comisión de apertura pendiente. Se contrasta con el mantenimiento de todas las posiciones a precio de marca. El modelo inicia reducciones al llegar al [100 % de mantenimiento de la cuenta](https://www.bybit.com/en/help-center/article/UTA-Trading-Rules-Liquidation-Process?tabIndex=2) y liquida la cartera al llegar al 160 %. El orden de reducción y la distribución de la garantía son aproximados.
- **Seguimiento.** El precio de marca activa el control de liquidación y el último precio negociado activa los objetivos y stops de la estrategia. `/estado` y **Trades** muestran la marca, el riesgo y la financiación acumulada. `/informe` incluye cobros, pagos y liquidaciones. En `/exportar` suma `resultado_tramo` para conciliar el saldo. `financiacion_tramo` y `resultado_total_al_cierre` son columnas de detalle que ya están incluidas en ese cálculo.

**Precisión y cortes.** Se aproxima la marca del vencimiento con la apertura de la [vela de marca de un minuto](https://bybit-exchange.github.io/docs/v5/market/mark-kline) que empieza en el corte. El instante exacto de inclusión de Bybit puede variar unos segundos. Si falta una tasa esperada, se pausan los cambios de cantidad y se reintenta. Al reiniciar con PostgreSQL, se recuperan los vencimientos y se revisan los minutos completos perdidos. Para una sola exposición se comprueba el extremo adverso. En cruzado con varios símbolos se usan aperturas y cierres sincronizados. Pueden perderse movimientos dentro de un minuto. Se aplican los tramos disponibles al recuperar la sesión. Las posiciones de versiones anteriores empiezan a contabilizar financiación en la primera lectura válida tras la migración. Bybit tarda varios segundos en publicar el siguiente vencimiento. Una entrada que coincide con el corte espera hasta 15 segundos y, si siguen faltando datos, se descarta con un aviso. Una salida queda pendiente hasta que se pueda valorar.

La simulación usa la tarifa configurada en `FEE_RATE_LINEAR`, estima las reducciones forzosas a la marca y omite la profundidad del libro, el deslizamiento, el desapalancamiento automático (ADL) y la compensación de otros activos de una cuenta real. Las alertas públicas de liquidación de terceros son independientes de esta cartera.

### Seguimiento y recuperación

- `/estado` muestra el saldo ficticio realizado, la revisión de PostgreSQL, los precios y la última copia verificada. `/informe` admite un mes opcional como `/informe 2027-01`. El informe incluye capital inicial y final, rentabilidad, caída máxima observada, aciertos, comisiones e incidencias. Se envía al administrador al terminar cada mes UTC. Los informes pendientes se reintentan.
- `/exportar` descarga las entradas, ventas parciales y cierres en CSV. `/exportar 2027-01` filtra un mes. Para sumar resultados usa la columna `resultado_tramo`. La última columna incluye los parciales del cierre y volver a sumarla duplicaría beneficios o pérdidas. **Hist** pagina los cierres desde PostgreSQL.
- La cartera, las referencias de posición, los parciales, los stops, los indicadores, las estadísticas, los planes y las alertas sobreviven al reinicio. Cada movimiento y el nuevo saldo se confirman juntos. El patrimonio incluye el valor estimado de las posiciones abiertas, con muestras aproximadamente cada cinco minutos y al operar. El registro no tiene un límite de 200 operaciones.
- Si PostgreSQL falla, el bot pausa la simulación y reintenta la conexión. Si faltan precios o velas durante dos minutos, avisa por Telegram e intenta recuperar los canales. Un corte de servicio puede dejar huecos. El histórico reconstruye indicadores sin inventar operaciones ni el orden de precios que se perdieron durante el corte. Si la última vela exige cerrar una posición abierta, el cierre se hace con el primer precio disponible. Si el bot está totalmente caído, solo puede avisar al recuperarse.
- Hay una copia lógica diaria en el bucket, en `botcrypto/v1/AAAA-MM-DD.zip`. Se descarga y comprueba su integridad al crearla y en cada arranque. Se conservan las copias de fechas anteriores. El bucket es independiente del volumen, dentro del mismo proyecto de Railway. Protege ambos recursos y vigila el espacio, el consumo y los límites de gasto del proyecto.

### Restaurar una copia si se pierde la base

Un reinicio ordinario usa directamente PostgreSQL. Para recuperar un volumen perdido, elige una fecha UTC disponible. La restauración solo recupera los datos confirmados hasta la hora de esa copia.

1. Detén el bot y conserva la base original. Crea otra base vacía con acceso privado.
2. Desde un proceso que tenga las variables `PAPER_BACKUP_*` del servicio y acceso a la red privada, comprueba el archivo con `python -m bot.paper.backup verify 2026-12-30`, sustituyendo la fecha por la elegida.
3. En ese proceso define `PAPER_RESTORE_DATABASE_URL` con la conexión a la **base nueva**. Ejecuta `python -m bot.paper.backup restore 2026-12-30`. La herramienta rechaza un destino con tablas y comprueba la revisión dentro de la transacción.
4. Tras verificar el resultado, apunta `PAPER_DATABASE_URL` a la base recuperada y comprueba que `PAPER_BOOTSTRAP=0`. Quita la variable temporal de restauración. Inicia una sola réplica y contrasta el saldo, las posiciones, los planes y el histórico con la copia.

## Telegram

Para probar Telegram con operaciones simuladas, configura `TELEGRAM_BOT_TOKEN`, `TG_ADMIN_CHAT_ID` y `EXECUTE_ORDERS=0`. Ejecuta `python -m bot` y escribe `/start`. Desde **Operar** elige el símbolo, el perfil y, cuando corresponda, el intervalo de entrada. Se activarán las confirmaciones necesarias.

- Con un ID de administrador positivo solo se aceptan mensajes y botones de ese usuario en su chat privado. Solo el modo sin persistencia admite `0`, que deja la simulación abierta a otros usuarios del bot. Los ajustes de mercado y estrategia son compartidos.
- `/ws` y `/ws_status` muestran las conexiones. Una conexión muda se sustituye en unos 15 segundos. Si una vela no llega a su hora, se pide por REST. Los mensajes y gráficos se envían aparte, así que un Telegram lento no retrasa los precios ni las salidas. `/cond` y `/cond_all` consultan indicadores. `/get_profile BTCUSDT` y `/set_profile BTCUSDT Light` consultan o cambian el perfil.
- `/alerts` permite crear alertas de precios y suscribirse a liquidaciones. `/alerts_list`, `/stats`, `/wallet` y `/trades` muestran los datos disponibles según el modo.
- **Trades** permite cerrar una simulación o la posición de un plan. Cada botón está vinculado a esa posición. En futuros, los botones de cierre por símbolo en Bybit pueden afectar también a posiciones manuales.
- **Planes** permite cancelar suscripciones. Si hay una posición real asociada, la interfaz pide confirmar su cierre a mercado. **Trades** y `/closeall` incluyen operaciones de cierre sobre la cuenta. El cierre global abarca también posiciones lineales que se hayan abierto fuera del bot.
- En futuros, **Ajustes** distingue el apalancamiento usado para calcular la cantidad y el modo de margen consultado en Bybit. Si hay ejecución activa, elegir el apalancamiento desde **Modo** intenta aplicarlo a todos los pares configurados. El cambio de margen en cuentas unificadas afecta a toda la cuenta y pide confirmación. Consulta los [tipos de cuenta](https://bybit-exchange.github.io/docs/v5/acct-mode) y el [cambio de margen](https://bybit-exchange.github.io/docs/v5/account/set-margin-mode).
- `/stop` cancela el seguimiento, las alertas y las liquidaciones del chat. **Las posiciones en Bybit siguen abiertas.** Al detener el proceso también cesa la gestión de parciales y stops locales.
- Para reflejar mensajes en un canal configura `TG_CHANNEL_ID` y activa `TG_MIRROR_ENABLED=1`. Revisa quién tiene acceso al canal. El espejo está desactivado por defecto y bloqueado en la simulación privada.

### Sentimiento e IA opcional

`/fng_now` consulta los índices de CNN y Alternative.me. El envío diario se programa a las 05:00 UTC para los chats suscritos. Si falta un proveedor, se identifica como no disponible. El análisis opcional usa ambos índices y puede generar consumo facturable en la cuenta de OpenAI.

Con uv usa `uv sync --locked --extra ai` y `uv run --locked --extra ai python -m bot`. Con pip puedes instalar el cliente mediante `python -m pip install "openai>=3.76.1,<4"`. Configura `OPENAI_API_KEY` y un modelo disponible en tu cuenta mediante `OPENAI_MODEL`. Sin el extra o sin la clave se omite la interpretación de IA.

## Ejecución opcional fuera de Railway y sin PostgreSQL

1. Revisa la red, el mercado, el tamaño, el modo de margen y el apalancamiento. Para pruebas privadas usa credenciales de testnet y `BYBIT_TESTNET=1`. Testnet acepta órdenes de prueba. El modo `--paper` deshabilita cualquier orden.
2. El proceso solo puede activar la ejecución si arrancó con `EXECUTE_ORDERS=1`, `BYBIT_API_KEY`, `BYBIT_API_SECRET` y un mercado compatible. Si hay Telegram también requiere el administrador privado. También comprueba la cartera y espera la confirmación del canal privado de ejecuciones. Si falta algún requisito, el arranque desactiva la ejecución. El interruptor de Telegram no puede conceder ese permiso inicial.
3. Si pausas las órdenes, quedan en pausa las salidas automáticas de las posiciones reales. Para reanudar, cierra las simulaciones que sigan abiertas desde **Trades**. Los cierres automáticos se limitan a la cantidad registrada por el proceso. Un acuse de recepción no prueba que una orden se haya ejecutado. Un cierre rechazado se reintenta. Si la ejecución queda sin confirmar, el bot consulta la orden y la posición hasta aclararlo y no envía otra mientras tanto. Si avisa de que no lo consigue, revisa Bybit antes de reiniciar. **Los stops viven en el bot y no en Bybit.** Con el proceso detenido, una posición real queda sin protección, salvo que actives el [stop de respaldo](#stop-de-respaldo-en-bybit) en futuros. [Órdenes V5](https://bybit-exchange.github.io/docs/v5/order/create-order) y [ejecuciones privadas](https://bybit-exchange.github.io/docs/v5/websocket/private/execution).
4. **Las cuentas reales no tienen restauración automática.** Comprueba las posiciones abiertas en Bybit antes de retomar el bot. El gestor local no reconstruye automáticamente las posiciones previas, sus stops, las suscripciones, el saldo ficticio ni el historial de Telegram. Los resultados locales pueden incluir comisiones estimadas. Las pruebas de software no miden la rentabilidad.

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

Las pruebas de integración de [PostgreSQL](tests/test_paper_postgres.py) necesitan una base local llamada `botcrypto_test` y un rol con permiso de crear bases temporales. Define `PAPER_TEST_DSN` (por ejemplo `postgresql://localhost/botcrypto_test`) al ejecutar pytest. Cada prueba crea y elimina únicamente su propia base efímera. Sin esta variable se omiten las pruebas con PostgreSQL.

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
- [Monitor y acceso privado](bot/web/), [interfaz de la Mini App](bot/web/static/) y [pruebas del monitor](tests/test_web.py).
- [Simulación persistente](bot/paper/), [informes](bot/paper/reports.py) y [recuperación de copias](bot/paper/backup.py).
- [Datos públicos REST](bot/rest/bybit_rest.py), [órdenes](bot/rest/bybit_trader.py), [ejecuciones](bot/rest/executions.py), [órdenes sin confirmar](bot/rest/recovery.py) y [WebSocket](bot/ws/).
- [Estrategia](bot/strategy/realtime.py), [indicadores](bot/indicators/), [gestión de posiciones](bot/positions/manager.py), [reglas de salida](bot/positions/exits.py) y [alertas](bot/alerts/).
- [Telegram](bot/notify/telegram.py), [cola de avisos](bot/notify/outbox.py), [consola](bot/notify/console.py) y [gráficos en memoria](bot/notify/media.py).
