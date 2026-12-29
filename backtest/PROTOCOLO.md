# Protocolo del estudio de BotCrypto

Fijado el 29 de diciembre de 2026 antes del cálculo de rendimientos. Los resultados son históricos y expresan las hipótesis de ejecución indicadas. El bot de Railway permanece sin cambios.

## Preguntas y períodos

1. ¿Cuánto gana o pierde cada perfil con las reglas vigentes, después de costes y valorando las posiciones abiertas?
2. ¿Cuántas oportunidades descarta el rango del ADX en la entrada y en las confirmaciones? ¿Es favorable aceptarlas?
3. ¿Cambian las conclusiones al mover el umbral, al quitar la pendiente, al cambiar la ejecución o al reservar un período posterior?

- Universo fijo de 17 pares USDT de `bot.constants.DEFAULT_SYMBOLS`. Spot BUY y perpetuos lineales BUY, SELL y BOTH. El bot activo usa spot BUY. No se supone que una venta corta sea ejecutable con spot sin préstamo. El universo actual introduce sesgo de supervivencia.
- UTC. Desde el 1 de enero de 2022 o la disponibilidad del par. Último día completo incluido, 28 de diciembre de 2026. Hasta 200 velas previas por intervalo para inicializar. Exigir al menos 55 cierres por serie. El criterio de 55 es una precaución del estudio, pues el bot en vivo puede operar con menos. Cuantificar qué cobertura queda para semanal.
- Cada variante se inicia sin posiciones en desarrollo (2022 a 2024), validación (2025) y prueba reservada (2026). Cartera continua por separado para mostrar el efecto de los arrastres. Un filtro entrenado nunca usa datos posteriores al tramo de selección. La prueba reservada mide una elección congelada. El resto de comparaciones sobre ese año son descriptivas.
- Evaluar las seis entradas de forma independiente, incluida la de 1 minuto como control. En las comparaciones de planes se utiliza el universo común disponible y también el desglose por par. Priorizar el plan de BTCUSDT que está activo. No sumar los resultados de perfiles alternativos como si fuesen una cartera.

## Definición de las comparaciones

Se mantienen las EMA, el color y el contador estricto de LazyBear. La versión actual exige `23 < ADX(14) <= 34` y la pendiente de las tres últimas lecturas en todos los intervalos.

- Contraste principal predefinido contra quitar **solo el rango** en todos los intervalos, conservando la pendiente. Comparar además quitar el mínimo, quitar el máximo, quitar el rango solo en la entrada o solo en las confirmaciones, quitar solo la pendiente y retirar ambas exigencias del ADX.
- Rejilla exploratoria de mínimos estrictos sin mínimo, 15, 18, 20, 23, 25 y 28. Máximos inclusivos 30, 34, 40, 45, 50 y sin techo. Mantener la pendiente. Medir señales y operaciones por separado. Detectar cambios de racha y entradas bloqueadas por posiciones o por reentrada.
- Selección por perfil y dirección entre los 42 rangos. Requerir al menos 100 entradas y 5 pares durante el desarrollo. Ordenar por rentabilidad neta menos la magnitud de la caída máxima diaria. En empates priorizar el rango original y luego el más cercano. Validar solo al primero en 2025, con al menos 30 entradas, 3 pares y retorno superior tanto a cero como al original. Si falla, conservar el original como referencia, sin proclamarlo rentable. No sustituir por el siguiente. Separar siempre el contraste descriptivo de la selección.
- Medir la estabilidad por año, por par y en la prueba reservada. Cuantificar la incertidumbre de la diferencia diaria emparejada con remuestreo circular en bloques de 14 y 60 días, semilla reproducible. Controlar las comparaciones entre perfiles y direcciones. Cautela con pocas observaciones, exposiciones concentradas y posiciones largas sin cerrar.

## Ejecución y riesgo

- Velas cerradas de Bybit V5. En una coincidencia de cierres la serie superior está disponible al tomar la decisión. Repetir con la confirmación estrictamente anterior para medir el efecto del orden de llegada. Entrar al primer precio de apertura del siguiente minuto. Ningún extremo del minuto de entrada se utiliza para generar la señal. Simular retraso adicional como estrés.
- Modelar el recorrido intraminuto desde la apertura hacia el mínimo y luego el máximo cuando el cierre es mayor o igual que la apertura, y en orden inverso en los demás casos. Terminar en el cierre. Comparar ambos órdenes extremos. Las barreras se llenan al cruce o a la apertura si hay salto. Las velas no identifican la secuencia real de ticks ni el diferencial entre bid y ask.
- Aplicar TP1, TP2, stop de seguimiento, salida por vela, una posición por par y protección de reentrada del proyecto. En spot se espera al primer parcial antes del stop y del cierre por tendencia. Probar también el efecto de habilitar protección previa al primer parcial como contrafactual, sin cambiar el bot.
- Capital inicial de 1.000 USDT, tamaño de cada operación igual al 1 % del saldo realizado. Comparación principal con exposición nominal homogénea 1x. Medir por separado la configuración de futuros 10x. Comisiones de la aplicación por lado del 0,10 % en spot y 0,06 % en lineal. Deslizamiento adverso de 2 puntos básicos por ejecución como hipótesis central, más escenarios sin deslizamiento y con costes mayores. Incluir la financiación histórica de los perpetuos sobre la cantidad restante. La simulación admite fracciones y el diagnóstico de mínimos se hace por separado.
- Mostrar capital a mercado, resultado de operaciones cerradas, abiertas y parciales, costes, caída diaria de capital, exposición, factor de beneficio, distribución por operación y duración. Valorar el saldo residual al último cierre con costes de salida sin contarlo como operación cerrada de la estrategia. Comparación con efectivo y con tenencia pasiva. Las conclusiones financieras requieren más que un porcentaje alto de aciertos.

## Diagnósticos adicionales

Se añaden antes de evaluar los retornos completos. No modifican la selección de los 42 rangos.

- Contrastar 10.000 muestras por bloques para la diferencia de rentabilidad acumulada. Intervalos percentiles del 95 %. Valor p bilateral aproximado sobre la diferencia de rendimientos logarítmicos, centrada bajo igualdad. Ajuste de Holm entre las 24 combinaciones de plan y dirección por período, contraste y longitud de bloque. La prioridad es quitar el rango, con bloques de 14 días, en la prueba de 2026. Sesenta días comprueba la sensibilidad a dependencia más larga. Son aproximaciones, especialmente frágiles con años poco activos, episodios muy largos o pocos bloques.
- Separar la protección spot anterior al TP1 en stop, giro de EMA y ambos. Comparar una sola venta por el total cuando se cerraría el remanente. Se conserva la activación del seguimiento. Este diagnóstico cambia la política de parciales para valorar la fricción de los mínimos. Ningún cambio se aplica al bot.
- Comparar resultados diarios según el cambio de BTC spot en los 90 días previos (±10 %) y la volatilidad de 30 días anualizada con 365 días (corte del 60 %). Ambas variables llegan hasta el cierre anterior. Contrastar la selección progresiva encadenando libros reiniciados al inicio de cada año, con un año de validación y el siguiente de prueba. En el análisis principal el desarrollo 2022-2024 sigue siendo continuo.
- Atribuir la diferencia al retirar el rango a entradas coincidentes, desplazadas, nuevas y reordenadas. Repetir excluyendo de uno en uno los símbolos y examinar las contribuciones de las posiciones pendientes. Las estadísticas posteriores a una señal sin gestión de salida son diagnósticas, con horizontes de 1, 4 y 12 velas y posibles solapamientos.

## Cambio de tamaño solicitado durante el estudio

A las 18:37 UTC del 29 de diciembre, el usuario pidió que cada entrada spot fuese de al menos 10 USDT para cualquier perfil y modo. Hasta entonces se habían calculado recuentos de señales de 2025 y comprobaciones de ejecución. La prueba financiera de los 17 pares seguía pendiente. Se preserva la definición original y se añade una segunda ejecución completa e independiente de spot con el código de tamaño de la aplicación.

- Referencia histórica en `data/informe`. Tamaño fraccionario del 1 % y parciales ideales. Es útil para aislar el efecto de los tamaños y detectar ventas que incumplirían los mínimos actuales.
- Versión actual en `data/informe/spot10`. Cada entrada toma el máximo entre el 1 % del saldo realizado y 10 USDT, con precisión en USDT. Si el tramo o el remanente no cumplen los filtros del par, se conservan las unidades. Alcanzar el TP1 activa el seguimiento aun sin venta. Se mantiene la misma serie de señales y las mismas marcas de salida. Se vuelve a seleccionar y validar en libros de esta versión sin reutilizar el ganador anterior.
- En ambas ejecuciones se muestra, además, una comparación desde el 1 de enero de 2023 con BTC, ETH, XRP y SOL. Desde esa fecha las cuatro monedas ya cumplen el calentamiento de 55 velas semanales en ambos mercados. Esta muestra no interviene en la selección.
- El análisis central de futuros mantiene el tamaño nominal 1x y el estrés a 10x. No se aplica el mínimo interno de 10 USDT a los contratos.

## Controles adicionales posteriores a la muestra de BTC

En BTC perpetuo, el tamaño nominal de referencia no alcanzó un lote con los filtros de la consulta. Este hallazgo motivó análisis exploratorios independientes del proceso de selección. Ni estos controles ni el resultado de BTC modifican las reglas de selección y validación definidas arriba.

- Volver a recorrer las señales de futuros por orden de tiempo con filtros estáticos de cantidad, paso e importe de Bybit. Comparar el rango actual y su eliminación, con 1x y 10x, para los tres sentidos. Dimensionar al cierre que da la señal y comprobar el importe al abrir. Una entrada descartada deja libre el par. Solo una posición abierta puede generar un bloqueo posterior.
- Comparar dos supuestos. El primero exige desde la apertura que quepan ambos parciales y el remanente en lotes enteros. El segundo permite retener hasta la salida lo que no se pueda vender por tamaño. Ambas políticas redondean hacia abajo y exigen mínimo de cantidad en cada reducción. Son simulaciones de viabilidad. El bot real de futuros puede quedar a la espera de revisión si falla una reducción. Las reglas históricas pudieron ser distintas.
- Construir la familia actual de 24 contrastes de Holm con las seis carteras spot de mínimo 10 y las 18 lineales. Conservar los cálculos de cada ejecución por separado. Estimar también la incertidumbre de la estrategia vigente frente a mantener efectivo sin intereses, aparte del efecto del ADX.
- Al combinar BTC y ETH, el estrés de 1 minuto con salidas previas a TP1 puede agotar el efectivo. En spot con mínimo, descontar del saldo realizado el coste de las unidades ya comprometidas antes de aceptar otra entrada. Si falta efectivo, repetir cronológicamente las señales sin bloquear el par por una compra rechazada. Una venta posterior puede liberar capital. Los rechazos se cuentan en `sin_capital`. La prueba central exige que no se alcance este límite. Se trata de un control de viabilidad del estudio, sin modificar la cuenta simulada de Railway.

## Incidencias en el histórico de ejecución

En spot BNBUSDT faltan los minutos de las 17:15, 17:16 y 17:17 UTC del 24 de marzo de 2022. La segunda consulta de 1 y 3 minutos confirma la ausencia. Los precios y volúmenes de los minutos disponibles reproducen tanto la vela de 5 minutos (0,069 BNB) como la de 15 minutos (2,688 BNB). El [archivo de operaciones de BNB](https://public.bybit.com/spot/BNBUSDT/) empieza en noviembre de 2022. Se conservaron los tiempos reales sin inventar precios ni registros con volumen cero. La serie de 1 minuto vuelve a requerir 55 cierres consecutivos. La auditoría comprueba que ninguna posición salga por falta de datos. Una compra sin precio en Pruebas se omite para los seis rangos exploratorios de mínimo 28. Se registra cada libro que la repite, incluidos desarrollo y el año 2022 aislado.

Al revisar BTC, ETH, XRP y BNB se detectaron también velas publicadas con volumen cero. En Light de BNB afectaban a nueve de 128 entradas. Se añadió el escenario exploratorio `esperar_volumen` para los seis planes y las cuatro direcciones, con y sin rango. Mantiene intactas las decisiones, bloquea el par mientras aguarda la ejecución y toma la apertura del primer minuto con actividad para valorar la entrada. El volumen posterior solo determina la espera de ejecución. No interviene al escoger la señal. Se mantienen los supuestos de salida. La apertura publicada puede diferir del precio al que habría ejecutado una orden real. Este diagnóstico no interviene en la selección de los umbrales.

## Sensibilidad a la fecha de inicio

Las primeras simulaciones muestran que una posición pendiente durante meses puede dominar el balance de un par. Se agrega un diagnóstico con fechas de inicio mensuales para cuantificar ese efecto antes de ver los 17 pares completos. Se vuelve a ejecutar cada estrategia desde cero posiciones durante doce meses de calendario a partir de cada primer día de mes entre enero de 2022 y diciembre de 2025, inclusive. La entrada de enero de 2026 no tiene doce meses completos y se estudia en la prueba reservada. En cada ventana se inicializa el saldo en 1.000 USDT, se usan solo los indicadores disponibles en cada cierre y se descuentan los costes de valorar las posiciones abiertas al final.

Se comparan el rango original y su retirada, tanto en el universo completo como en BTC solo. Se emplean spot con el mínimo vigente y perpetuos fraccionarios a 1x. Las ventanas comparten hasta once meses. Sirven para describir la sensibilidad de cada perfil al inicio, sin añadir pruebas de significación ni influir en la selección. Los cuatro inicios de enero deben reproducir 2022, 2023, 2024 y la validación de 2025 por separado.
