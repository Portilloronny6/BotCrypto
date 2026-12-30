# Estudio de reglas de salida

Protocolo fijado el 31 de diciembre de 2026, **antes** de calcular ningún resultado de las reglas nuevas. Los resultados se añaden al final sin modificar lo que sigue.

## Pregunta

Las entradas del bot se mantienen intactas. ¿Qué regla de salida conserva mejor la ganancia en largos, cortos y `BOTH`? En particular, ¿sirve salir cuando LazyBear pierde fuerza (verde claro → verde oscuro en largos, rojo claro → rojo oscuro en cortos), o los falsos positivos cuestan más de lo que protegen?

## Datos

- Señales con velas cerradas de Bybit y la regla vigente (`23 < ADX <= 34` en todos los intervalos). Planes Light 15m, Intraday 15m, Intraday 1h, Swing 4h y Swing 1d. Se excluye el perfil de pruebas de 1m.
- Spot en compra con los 9 pares que tienen minutos completos. Perpetuos en compra, venta y ambos con BTC y ETH a último precio, y otros 8 pares con la **marca** de un minuto como aproximación. La aproximación se valida en BTC y ETH comparando ambas fuentes.
- Comisión de 0,10 % (spot) o 0,06 % (perpetuos) por lado, 2 puntos básicos de deslizamiento por ejecución y financiación histórica en perpetuos.
- Una posición por par y plan. Se conserva la protección de reentrada (toque a la EMA55). En `BOTH` una señal opuesta puede invertir en el mismo cierre, igual que el simulador.

## Reglas comparadas

La unidad de riesgo es el ATR(14) de la vela de entrada. "Pérdida de fuerza" significa que el oscilador se mueve contra la posición respecto a la vela anterior.

| Familia | Qué hace |
| --- | --- |
| `actual` | Lo que hace el bot hoy. TP1 0,3 % (60 %), TP2 0,5 % (20 %), seguimiento de 0,3 % tras TP1. En spot no hay ninguna protección antes de TP1. En perpetuos hay stop en EMA55 ± 1 % y salida por giro de medias. |
| `solo_giro` | Sin objetivos ni stop. Sale únicamente cuando precio y medias giran al lado contrario. |
| `actual_sl*` | Lo actual más un stop inicial de 1,5, 2 o 3 ATR. |
| `lb1`, `lb2` | Salir a la primera, o a la segunda vela seguida, con pérdida de fuerza. |
| `lb1_ema10`, `lb1_adx`, `lb1_gan` | Pérdida de fuerza confirmada por cierre al otro lado de la EMA10, por ADX descendente, o solo si la operación ya cubre costes. |
| `lb_cero`, `ema10`, `ema55` | Cruce de cero del oscilador, o cierre al otro lado de una media. |
| `chand*` | Stop de seguimiento a k ATR del mejor precio. |
| `be`, `cede*` | Pasar a precio de entrada tras 1 ATR a favor, o asegurar la mitad del máximo alcanzado. |
| `lb_ajusta*`, `lb_vela*` | La pérdida de fuerza **no cierra**. Acerca el stop a 1 o 1,5 ATR del mejor precio, o al extremo de la vela débil. |
| `lb_mitad*` | Vende la mitad a la primera pérdida de fuerza y sigue el resto con stop de ATR. |
| `tpatr*` | Objetivo de 1 ATR para la mitad y seguimiento del resto. |

Todas las reglas nuevas conservan la salida por giro de medias y llevan un stop inicial.

## Elección

1. Períodos disjuntos, sin posiciones heredadas. Desarrollo 2022 a 2024, validación 2025, prueba 2026.
2. Importe constante por operación. Para cada celda (mercado, dirección, plan) se calcula `neto − caída máxima diaria a mercado`. Las posiciones abiertas se valoran cada día, de modo que una pérdida sin cerrar cuenta.
3. Se ordenan las reglas en cada celda de compra y de venta con al menos 30 operaciones en desarrollo y se promedia el puesto. Se elige **una** sola regla para todo, la de mejor puesto medio en desarrollo. `BOTH` se informa y no interviene.
4. La elegida debe mejorar a `actual` en 2025 en puesto medio y en resultado neto agregado. Si falla, no se sustituye por la siguiente.
5. 2026 se consulta una vez con la regla congelada. La diferencia diaria se contrasta con remuestreo por bloques de 14 y 60 días.
6. Que una regla pierda menos que la actual **no** significa que la estrategia gane dinero. Se informa de ambas cosas por separado.

## Enmienda, tras ver desarrollo y antes de calcular 2025 y 2026

Con el criterio original la elegida en 2022-2024 es `lb2_sl2` (dos velas seguidas con pérdida de fuerza y stop de 2 ATR). Se mantiene su validación tal como estaba prevista. El desarrollo mostró además que mezclar horizontes oculta el efecto. En 15 minutos todas las reglas pierden una cantidad parecida a los costes. En 4 horas las reglas sí se separan, pero hay pocas operaciones. Se añade una segunda elección con sus propias condiciones.

1. Grupo **1h o más** (Intraday 1h, Swing 4h y Swing 1d). Se amplía a los 17 pares. Donde no hay minutos se recorre la vela de 15 minutos (apertura, extremos según su color, cierre). Antes se comprueba en los pares con minutos que ambas resoluciones dan resultados parecidos.
2. Mismo criterio de puesto medio en celdas de compra y de venta con al menos 30 operaciones en desarrollo. Se congela una única regla para el grupo.
3. Debe mejorar a `actual` en 2025 en puesto medio y neto agregado. Después se consulta 2026 una vez.
4. En 15 minutos no se elige una segunda regla. Se informa del resultado.

**Reglas congeladas con desarrollo.** General `lb2_sl2` (puesto medio 12,7 de 41, `actual` 14,1). Grupo de 1h o más `lb1_sl3` (puesto medio 13,7). Las diferencias de puesto entre las primeras son pequeñas.

**Validación de 2025. Ninguna supera el criterio completo.** `lb2_sl2` empeora a `actual` en puesto (17,2 frente a 16,6) y en neto (-1,72 frente a -1,44). `lb1_sl3` mejora el neto del grupo lento (+0,26 frente a -0,08) y pierde en puesto (18,3 frente a 15,5). No se sustituyen.

## Segundo intento, registrado antes de calcular 2026

Es una nueva elección que usa 2022-2025 completos. Se declara como segundo intento y solo afecta al grupo de 1h o más.

1. Candidatas que mejoran el neto agregado de `actual` tanto en desarrollo como en 2025.
2. Entre ellas, la de menor promedio de los dos puestos medios. Sin otras preferencias.
3. 2026 se calcula una vez. Contraste principal, diferencia diaria frente a `actual` sumando las seis celdas de compra y venta, con bloques de 14 y 60 días. Se repite solo con perpetuos porque spot y perpetuo de compra comparten casi todas las señales.
4. Para 15 minutos no hay candidata si ninguna regla mejora a `actual` en ambos períodos en puesto y neto.

**Regla congelada para 2026.** Grupo lento `lb_ajusta1_chand3`, promedio de puestos 13,1 frente a 18,3 de `actual`. En 15 minutos ninguna de las 40 alternativas mejora el neto de `actual` en ambos períodos. No hay candidata.

## Resultados con entradas de 1h o más

Suma de las seis celdas de compra y venta con muestra suficiente (Intraday 1h y Swing 4h, en spot y perpetuos). Un valor de 1,0 equivale al 100 % del importe de **una** operación, ya descontados costes y financiación.

| Período | Neto `actual` | Neto regla nueva | Diferencia | Intervalo del 95 %, bloques de 60 días | p |
| --- | --- | --- | --- | --- | --- |
| Desarrollo 2022-2024 | +0,151 | +1,693 | +1,542 | -1,176 a +4,269 | 0,27 |
| Validación 2025 | -0,080 | +0,711 | +0,792 | -0,160 a +1,820 | 0,12 |
| **Prueba 2026** | **-0,581** | **+0,420** | **+1,001** | **-2,032 a +3,723** | **0,51** |

- Solo con perpetuos, 2026 pasa de -0,105 a +0,679 (p = 0,34). La caída máxima sube de 0,188 a 0,497. Al sumar spot baja de 1,032 a 0,753.
- En `BOTH` de 4h la regla da +1,314, +0,421 y +0,370 en los tres períodos. La salida actual da -0,136, +0,001 y -0,202.
- En 2026 mejora en 5 de las 6 celdas. En perpetuos de compra a 4h empeora (-0,302 frente a -0,161).
- El perfil cambia por completo. En perpetuos el acierto baja de cerca del 95 % a cerca del 39 %. La ganancia media sube de 0,2 % a 4,7 % y la pérdida media baja de entre 4 % y 8 % a entre 2 % y 3 %.
- La idea de cerrar directamente con la primera pérdida de fuerza (`lb1_sl3`) también mejora el neto de los tres períodos, pero su puesto medio fue peor en 2025. Ajustar el stop deja seguir la operación si la señal era falsa.
- Esperar solo al giro (`solo_giro`), en `BOTH` de 4h, convierte en pérdida entre el 61 % y el 63 % de las operaciones que habían ganado más del 1 %.

**Lectura.** La dirección es la misma en los tres períodos, pero todos los intervalos incluyen el cero. Es una mejora razonable y **no está demostrada**. Además es el segundo intento de elección, lo que resta fuerza a la evidencia.

### Solo Intraday 1h

Suma de 2022 a 2026 en 17 pares. Los intervalos usan bloques de 60 días. Es un corte posterior a la elección de la regla y sirve para describir, no para confirmar.

| Mercado y dirección | Operaciones | Neto `actual` | Neto regla nueva | Intervalo del 95 % de la diferencia | Caída `actual` | Caída nueva |
| --- | --- | --- | --- | --- | --- | --- |
| Spot, compra | 68 | +0,107 | +0,180 | -0,362 a +0,561 | 0,311 | 0,147 |
| Perpetuos, compra | 72 | +0,123 | -0,042 | -0,523 a +0,232 | 0,023 | 0,176 |
| Perpetuos, venta | 78 | -0,075 | +0,316 | -0,208 a +1,169 | 0,201 | 0,210 |
| Perpetuos, `BOTH` | 150 | +0,047 | +0,274 | -0,465 a +1,046 | 0,197 | 0,292 |

La muestra es pequeña y ninguna diferencia es concluyente. Sin sus tres mejores operaciones, la regla nueva queda en negativo en las cuatro filas. Todas las operaciones terminaron en el stop, con rachas de hasta 11 pérdidas seguidas.

## Resultados con entradas de 15 minutos

Ninguna de las 40 alternativas mejora a la actual en desarrollo y en 2025 a la vez. El problema está en la entrada, porque el recorrido medio no cubre los costes. Con cualquier salida, Light 15m pierde en perpetuos en los tres períodos. En spot la salida actual muestra un acierto cercano al 99 % porque las perdedoras no se cierran. Cuatro compras seguían abiertas al final de 2026, con una pérdida media del 53 %.

Por eso `EXIT_MODE=auto` usa la regla nueva desde 1h y conserva la clásica en minutos.

## Límites

- El stop se ejecuta en su nivel más 2 puntos básicos. Un salto brusco puede dar un precio peor.
- En 8 perpetuos se usa la marca de un minuto. En los pares sin minutos, el recorrido de la vela de 15 minutos.
- No se simulan liquidaciones. Con margen aislado el bot limita el stop inicial al 80 % de la distancia teórica de liquidación (menos del 8 % con 10x). El estudio no incluye ese límite. Alrededor del 30 % de las entradas de 4h tienen 3 ATR por encima del 9 %.
- Las operaciones usan un importe constante. El resultado no es la rentabilidad de una cartera.
- Un resultado pasado no garantiza el siguiente.

## Reproducir

Con los históricos descargados según la [guía](README.md), cada fase calcula solo los períodos que le corresponden.

```bash
data/venv-estudio/bin/python -m backtest.exits --grupo lentos --fase prueba --contraste lb_ajusta1_chand3 lb1_sl3
data/venv-estudio/bin/python -m backtest.exits --grupo todos --fase prueba --contraste lb2_sl2
```

Las tablas quedan en `output/backtest/Salidas/`. Una [prueba](tests/test_exits.py) comprueba que el gestor de posiciones del bot y este simulador cierran en el mismo minuto y al mismo precio.
