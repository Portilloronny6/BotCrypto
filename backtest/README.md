# Cómo reproducir el estudio de Bybit

Este directorio permite comprobar qué señales genera el proyecto, cuáles pueden convertirse en posiciones y qué resultado dejan tras los costes. El [protocolo](PROTOCOLO.md) fija las preguntas, los períodos, los controles y las ampliaciones realizadas durante el estudio. Las herramientas de análisis se ejecutan localmente con datos públicos. No envían órdenes, mensajes ni configuraciones a Railway.

El bot y las nuevas ejecuciones de BTC Intraday usan **ADX(14) > 23** en la entrada y en cada confirmación. En el estudio general, esta variante se llama **Sin máximo** (`sin_techo`). La etiqueta **Actual** (`actual`) identifica la regla original de diciembre de 2026, con máximo de 34. El estudio de salidas también conserva esa regla para reproducir sus resultados.

## BTC Intraday en cinco años

Este ensayo usa únicamente compras spot de BTCUSDT. Ejecuta los pasos de [preparación](#preparación) y luego elige el número de confirmaciones desde la raíz. Cada ejecución guarda sus propias tablas.

```bash
data/venv-estudio/bin/python -W error -m backtest.btc_intraday --corte 2026-12-30 --confirmaciones 1
data/venv-estudio/bin/python -W error -m backtest.btc_intraday --corte 2026-12-30 --confirmaciones 2
```

El corte queda excluido. El ejemplo cubre del 30 de diciembre de 2021 al 29 de diciembre de 2026, ambos incluidos. Sin `--corte` se usan los cinco años anteriores a las 00:00 UTC de hoy. Para guardar otra ejecución por separado, indica `--out output/backtest/otra-corrida`.

| Entrada | Una confirmación | Dos confirmaciones (predeterminado) |
|---|---|---|
| 1h | 4h | 4h y 12h |
| 4h | 1d | 12h y 1d |
| 6h | 1d | 12h y 1d |
| 1d | 1w | Sin plan de referencia |

Cada plan arranca con 1.000 USDT sin posiciones y compra el 1 % del saldo realizado, con un mínimo de 10 USDT. Tanto la entrada como cada confirmación deben cumplir la condición BUY completa. Se exige cierre > EMA10 > EMA55, `ADX(14) > 23` y LazyBear verde claro con ADX ascendente o rojo oscuro con ADX descendente. Solo la entrada exige el límite de racha de LazyBear. Se permite una posición a la vez. Tras salir, una compra nueva requiere un toque a la EMA55 y otra señal de continuación. La comparación conserva los perfiles del servicio.

Se usan [velas cerradas de Bybit](https://bybit-exchange.github.io/docs/v5/market/kline) y hasta 200 velas anteriores por intervalo. Se cotejan los precios con los minutos y los indicadores con `StrategyRT`. El cálculo considera la última confirmación disponible, incluido un cierre simultáneo. La entrada toma el primer precio negociado a partir del cierre. Se recorren las [transacciones públicas de BTCUSDT](https://public.bybit.com/spot/BTCUSDT/) en el orden del archivo para cada posición. El gestor del bot activa el seguimiento al alcanzar TP1 aunque los [mínimos de venta](https://bybit-exchange.github.io/docs/v5/market/instrument) impidan el parcial. Se simulan un 0,10 % de comisión y un 0,02 % de deslizamiento por lado. Las transacciones no reproducen las cotizaciones de compra y venta, la profundidad ni la latencia real.

El programa reutiliza las velas de `data/bybit/` sin sobrescribirlas. Guarda los tramos adicionales en `data/btc-intraday/` y las operaciones públicas en `data/bybit/trades/spot/BTCUSDT/`. La primera ejecución puede tardar varios minutos. Los ZIP de `output/backtest/BTC-Una-confirmacion/` y `output/backtest/BTC-Intraday/` incluyen las siguientes salidas.

- `resumen.csv` compara la salida habitual del perfil con el cierre del remanente en la última transacción de cada día UTC. Las carteras son independientes. Los importes están en USDT, los retornos y las caídas se expresan como fracciones. `dd_ticks` mide la caída máxima durante las posiciones y `dd` usa cierres diarios.
- `operaciones.csv` recoge las operaciones del perfil. `operaciones_diarias.csv` recoge las del escenario sin posiciones nocturnas. Los precios incorporan deslizamiento. El neto ya descuenta ambos costes. Una operación abierta se valora al corte.
- `filtros.csv` cuenta las compras candidatas y las que coinciden con la confirmación. Con una confirmación, los recuentos de medias, color y pendiente se aplican de forma acumulativa. `adx_bajo` cuenta los descartes por ADX ≤ 23. `adx_alto` queda en cero por compatibilidad con los archivos anteriores. `senales.csv` identifica cada entrada, posición ocupada o bloqueo de reentrada.
- `capital.csv` y `calendario.csv` muestran saldos diarios y resultados por mes y año, sin reiniciar la cartera. `auditoria.json` incluye parámetros, cobertura, fuentes y huellas de los datos.
- `sensibilidad.csv` repite las entradas con confirmaciones estrictamente anteriores, un minuto de retraso, deslizamientos de 0, 5 y 10 puntos básicos, el último precio de cada bloque activo de 50 ms o el modelo histórico con velas de un minuto. Cada prueba cambia un solo supuesto.

### Cómo interpretar una confirmación

En `comparacion.csv` se emparejan las compras por hora de señal para cada entrada y tipo de salida. Los resultados incluyen las variaciones del importe invertido al cambiar el saldo. La entrada de 1d carece de referencia con dos filtros. Para 1d con 1w se usa la última semana cerrada el lunes a las 00:00 UTC. El primer cierre con 55 semanas disponibles fue el 25 de julio de 2022. El calendario de las demás entradas se mantiene completo.

Los archivos diarios de transacciones spot de BTCUSDT empiezan el 10 de noviembre de 2022. Las compras anteriores a esa fecha usan el modelo de velas de un minuto del estudio general hasta su salida, incluso si siguen abiertas el 10 de noviembre. Las compras posteriores usan transacciones. El campo `modelo` distingue la resolución de cada operación. El cambio de fuente conserva el saldo y los bloqueos anteriores. Las variantes `adverso_primero` y `favorable_primero` cambian el orden de los extremos del minuto inicial y de los minutos siguientes del tramo estimado. `desde_archivo.csv` repite ambas configuraciones desde el inicio de los archivos con saldo y bloqueos reiniciados.

En spot, el seguimiento y el cierre por cambio de tendencia se habilitan al alcanzar el primer objetivo. Un día entero previo al objetivo cuyo máximo sea inferior al precio negociado de apertura de la posición no puede activar una salida ni marcar un máximo nuevo. En esos días se conserva el mínimo para medir la caída y el cierre para valorar el saldo. `dias_sin_cruce` cuenta esos días y `transacciones` cuenta los precios recorridos en los demás. Cuando el libro contiene operaciones estimadas por minuto se omite `dd_ticks`.

Si hay una posición abierta al corte, `precio_salida` y el neto de esa fila son estimaciones a mercado con los costes de una venta hipotética. `abierta_bajo_minimo` advierte que la venta podría no realizarse por el tamaño del remanente. No se registra una venta en el saldo realizado. La política diaria liquida al final del día UTC y vuelve a comprobar la regla de reentrada.

## Reglas de salida

El [estudio de salidas](SALIDAS.md) mantiene las entradas originales y compara 41 formas de cerrar en largos, cortos y `BOTH`. Incluye el protocolo, los intentos descartados, los resultados de 2026 y sus límites.

## Cómo leer el estudio general de Bybit

1. Abre `output/pdf/BotCrypto-Bybit.pdf` para la interpretación y las principales limitaciones.
2. Abre `output/backtest/Comparador-Bybit.html` en el navegador. Funciona sin conexión. Puedes cambiar mercado, dirección, perfil y período, inspeccionar los 42 rangos del ADX y ver el efecto de los lotes.
3. Usa `output/backtest/Datos-Bybit.zip` para consultar las operaciones, los saldos diarios y las pruebas. Incluye tablas Parquet, matrices de NumPy, comprobantes y sumas SHA-256. Los históricos crudos permanecen en la caché local.

Los importes netos están en USDT sobre **1.000 USDT iniciales por cartera**. Las probabilidades, retornos y caídas de los ficheros numéricos son fracciones. Un valor de `0.01` representa un 1 %. Las caídas máximas se guardan como magnitudes positivas. Los campos con sufijo `_pb` son puntos básicos. Las horas y fechas son UTC. Cada plan y cada dirección se simulan por separado. Sus saldos no se suman.

## Preparación

Desde la raíz del proyecto, en macOS o Linux, utiliza dos entornos. El de producción sirve de referencia independiente. El segundo contiene las dependencias numéricas y de generación de informes. Numba requiere una versión compatible de NumPy. Esta separación permite probar que ambos entornos producen las mismas señales sin sustituir el NumPy del bot.

```bash
uv sync --locked --python 3.14
uv venv --python 3.14 data/venv-estudio
BT=data/venv-estudio/bin/python
uv pip install --python "$BT" -r backtest/requirements.txt
export PYTHON_DOTENV_DISABLED=1 EXECUTE_ORDERS=0
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1
.venv/bin/python -m pytest -q
"$BT" -W error -m pytest -q backtest/tests
```

La corrida completa puede tardar horas y necesita varios GB para velas, muestras de referencia, operaciones e informes. Los directorios `data/`, `output/` y `backtest/` están fuera de la imagen del servicio. No hacen falta claves de Bybit, Telegram ni IA.

## Datos públicos y cálculo

```bash
"$BT" -m backtest.download
"$BT" -m backtest.marks
"$BT" -m backtest.ticks
"$BT" -m backtest.build
```

- `download` empieza por los intervalos mayores, las tasas de financiación y las marcas horarias. Recupera los minutos en bloques reanudables, con pausas ante límites de la API. Repetir el comando conserva los bloques completos. La descarga termina antes del 29 de diciembre de 2026 a las 00:00 UTC. Se necesitan hasta 200 velas anteriores al inicio para los indicadores.
- Cuando hay un bloque `.revisar`, la descarga lo separa y continúa con el resto. Si al final informa de bloques apartados, ejecuta `"$BT" -m backtest.marks` y repite `"$BT" -m backtest.download`. La revisión automática de marca solo amplía el rango hasta una apertura **ya observada** que coincide con el cierre anterior y está contenida en la hora. Contrasta también 3 y 5 minutos. Si esos intervalos publican la misma apertura fuera de su propio rango, exige confirmarla en los rangos de 15 y 30 minutos. Conserva el bloque original y un registro de la revisión. Otros defectos se detienen para análisis. La auditoría compara ambas versiones con los umbrales de liquidación.
- `ticks` guarda una muestra fija de 42 archivos diarios de operaciones de BTC, ETH y SOL, en ambos mercados y siete fechas. Se usa para contrastar la secuencia intraminuto y la gestión de posiciones.
- `build` contrasta las velas nativas con sus minutos. Solo reconstruye una vela superior ausente si todos sus minutos son contiguos. Cada par guarda sus oportunidades, salidas y precios de valoración en `data/motor/`. Se puede adelantar el trabajo de pares descargados con `--ready`. Si se renuevan los archivos de origen, usa una caché de referencia nueva y reconstruye con `--force`.

### Comprobación contra el código de producción

```bash
PROOF=data/referencia-bybit
.venv/bin/python -m backtest.reference "$PROOF" --limit 3000000
.venv/bin/python -m backtest.livecheck "$PROOF"
mkdir -p data/informe
"$BT" -m backtest.reference "$PROOF" --compare data/informe/validacion_indicadores.json
"$BT" -m backtest.microstructure
"$BT" -m backtest.verify_positions
```

La referencia completa utiliza dos instancias de `StrategyRT` por serie, con y sin el contador estricto de la entrada, y reconoce los cortes del historial. Se comparan las señales, el giro, la EMA lenta, el ADX, los colores y el contador. Una referencia abreviada sirve para depurar. La auditoría completa exige todos los cierres de las 238 series y la misma huella de los datos. Tras modificar la estrategia usa otro directorio de prueba para no reutilizar las respuestas antiguas.

`livecheck` aplica el selector de perfil, las confirmaciones y la protección de reentrada de `App` a los estados de referencia. Para cotejar las carteras históricas de `actual`, vuelve a aplicar el máximo de 34 en memoria. Comprueba hora y lado de cada posición del período continuo, incluidos los escenarios de confirmación estrictamente anterior. Utiliza los cierres de posición del motor para comprobar qué señales quedaron bloqueadas. La verificación de precios y salidas se hace aparte.

Las ventanas de una hora de `microstructure` y `verify_positions` pueden solaparse. Las entradas de control son mecánicas y no cuentan como operaciones de ningún perfil. El gestor usa 100 USDT nominales en esta comprobación para aislar la secuencia de objetivos y stops de la restricción de tamaño.

### Carteras, validación e informes

```bash
"$BT" -m backtest.evaluate --minimo-spot
"$BT" -m backtest.inference --out data/informe/spot10
"$BT" -m backtest.attribution --out data/informe/spot10
"$BT" -m backtest.evaluate
"$BT" -m backtest.inference
"$BT" -m backtest.attribution
"$BT" -m backtest.rolling
"$BT" -m backtest.contracts
"$BT" -m backtest.audit
"$BT" -m backtest.explorer
"$BT" -m backtest.report
"$BT" -m backtest.exports
```

Los seis planes se calculan para compras en spot y tres direcciones de perpetuos. Cada ejecución elige sus parámetros con desarrollo de 2022 a 2024 y validación de 2025 antes de evaluar 2026. La selección solo considera 42 pares de límites. En el control progresivo hay libros anuales independientes. La cartera continua conserva sus posiciones al cambiar de año. `prueba` empieza 2026 desde cero posiciones. `comun` con `universo=cuatro` permite comparar BTC, ETH, XRP y SOL desde 2023 con histórico semanal suficiente.

Para una comprobación acotada usa `--symbols BTCUSDT` en ambas invocaciones de `evaluate` y apunta todos los comandos a otra carpeta con `--out`. Conserva `spot10` como subdirectorio en los pasos que lo usan. La auditoría de esa muestra se ejecuta con `--preliminar`. Los criterios mínimos de selección excluyen a cualquier muestra de un solo par. Los informes finales corresponden al universo completo.

## Qué representan los archivos

Los archivos de la raíz de `data/informe/` describen spot fraccionario original y perpetuos comparables a 1x, además de los escenarios de 10x. En `spot10/` están las **compras spot actuales**. Cada operación toma el máximo entre 10 USDT y el 1 % del saldo realizado. Si hay competencia por el mismo efectivo, se vuelve a reproducir la sucesión de señales bloqueando únicamente compras financiadas. Las series `sin_capital` cuentan candidatas rechazadas por esta limitación.

| Archivo | Qué consultar |
|---|---|
| `resumen.parquet` | Cartera, período, perfil, escenario, regla y universo. Resultados, operaciones, rotación, caídas, duraciones y exposición. |
| `operaciones/*.parquet` | Libros principales con apertura, motivo de salida, precios, tamaño, objetivos, fracciones, ADX por intervalo, excursiones y resultado desglosado. |
| `detalle/*/pares.parquet`, `detalle/*/curvas.npz` | Contribución por par y capital diario. Una clave típica es `completo|BUY|actual|base`. Los sufijos `saldo` y `exposicion` distinguen saldo realizado y nominal abierto al cierre. |
| `datos.parquet`, `validacion_*`, `control_marcas.json`, `auditoria.json` | Continuidad, cobertura, huellas por serie y contrastes contra el bot y las transacciones públicas. |
| `control_huecos.json` | Minutos de ejecución sin cotización y variantes que omitieron señales por ese motivo. |
| `embudo.parquet`, `filtros.parquet`, `tramos.parquet` | Dónde se descartan cierres y qué aportaron los grupos que rompieron el rango. Los recuentos de señales incluyen velas consecutivas. |
| `atribucion.parquet`, `exclusiones.parquet` | Entradas coincidentes, desplazadas y nuevas, y repeticiones quitando cada par de la cartera. |
| `rangos.parquet`, `seleccion.json`, `progresivo.parquet` | Matriz de 42 bandas, selección congelada y selección progresiva anual. |
| `incertidumbre_conjunta.parquet` | Contrastes emparejados de las 24 combinaciones vigentes. Ajuste de Holm por período, contraste y bloque. `incertidumbre.parquet` conserva la familia de cada ejecución por separado. |
| `minimos.parquet`, `contratos.parquet`, `operaciones_lotes/` | Viabilidad estática por escala y repetición dinámica de perpetuos en pasos enteros. Los libros corresponden al criterio de tres tramos. |
| `calendario.parquet`, `regimen.parquet`, `referencias.parquet` | Meses y años de la cartera continua y la prueba separada de 2026, movimiento y volatilidad previos de BTC, y referencias de efectivo y tenencia pasiva. |
| `inicios.parquet` | Simulaciones de 12 meses iniciadas cada mes, sin posiciones previas. En `spot10` se incluye spot actual y en la raíz los tres sentidos de perpetuos. Los períodos se solapan y se contrastan con los libros de enero. |
| `duraciones.parquet`, `extremos.parquet`, `retorno_posterior.parquet` | Concentración del tiempo invertido, operaciones pendientes, extremos y retornos de señales a 1, 4 y 12 velas. |

Ejemplo para ver los seis planes spot con mínimo y las alternativas a la banda actual.

```python
from backtest.study import Study

with Study() as study:
    for plan in study.plans:
        original = study.result("spot", plan)
        libre = study.result("spot", plan, rule="sin_rango")
        filtros = study.one("embudo", "spot", plan, "completo")
        print(plan, original["neto"], libre["neto"], filtros["rechazo_rango"])
```

## Supuestos que afectan a la interpretación

- La referencia histórica `actual` exige `23 < ADX <= 34` en todos los intervalos además de su pendiente. `sin_techo` exige `ADX > 23` y conserva la pendiente. `sin_rango` conserva solo la pendiente. `sin_adx` retira ambos requisitos manteniendo las EMA y las reglas de color de LazyBear. `solo_entrada` y `solo_confirmacion` indican **dónde sigue activo** el rango.
- Las señales se forman con velas cerradas. La siguiente apertura de minuto es una aproximación al precio disponible cuando llega el WebSocket. La confirmación previa y el retraso de un minuto miden dos sensibilidades. En velas alcistas o planas se visita primero el mínimo, en bajistas el máximo. Se simulan ambos órdenes alternativos y un control sin extremos.
- En `esperar_volumen`, una entrada pendiente espera hasta el primer minuto con volumen positivo. Los campos `entradas_demoradas`, `demora_total_min` y `demora_max_min` cuantifican la espera en cada cartera. Se validan contra las velas originales de cada instrumento.
- El neto incorpora los costes de entrada y salida, un deslizamiento base de 2 puntos básicos por ejecución y la financiación con signo. Las comisiones base de la aplicación son 0,10 % en spot y 0,06 % en contratos por lado. Las tasas de cuenta y el coste real de ejecución pueden diferir. El coste teórico de cerrar una posición abierta se incluye al valorarla, aunque no se contabiliza como operación cerrada.
- Los extremos intraminuto no indican el orden exacto de los precios ni la profundidad negociable. Las compras spot modelan las fracciones del gestor local. La precisión de los llenados, las comisiones en activo base y el inventario residual real pueden variar. El estudio de contratos redondea hacia abajo, comprueba los mínimos actuales y conserva el cálculo fraccionario para aislar costes y señal. No presupone que una venta corta sea ejecutable en spot.
- La estimación de liquidación usa la marca, el primer nivel de mantenimiento y margen aislado. No replica la cuenta unificada, sus colaterales, cambios de escalón o liquidaciones parciales. Los filtros y componentes del universo son actuales. Hay sesgo de supervivencia y antigüedad distinta por par.
- El año reservado permite evaluar la selección predefinida. Elegir otra celda después de explorar 2026 vuelve descriptivo ese resultado. Los intervalos de remuestreo no representan una garantía de rentabilidad. Los riesgos de una posición abierta durante meses pueden quedar concentrados en pocos episodios.

## Fuentes de Bybit

Precios y actividad proceden de [velas V5](https://bybit-exchange.github.io/docs/v5/market/kline), [velas de marca](https://bybit-exchange.github.io/docs/v5/market/mark-kline), [tasas de financiación](https://bybit-exchange.github.io/docs/v5/market/history-fund-rate) y el [archivo de operaciones](https://public.bybit.com/). La comparación de tamaños y costes utiliza [instrumentos](https://bybit-exchange.github.io/docs/v5/market/instrument), [reglas de futuros](https://www.bybit.com/en/help-center/article/Futures-Trading-Rules), [comisiones](https://www.bybit.com/en/help-center/article/Trading-Fee-Structure) y [cálculo de financiación](https://www.bybit.com/en/help-center/article/Funding-fee-calculation). Para el escenario de liquidación se consultaron los [límites de riesgo](https://bybit-exchange.github.io/docs/v5/market/risk-limit) y el [procedimiento de liquidación](https://www.bybit.com/en/help-center/article/UTA-Trading-Rules-Liquidation-Process).
