"""Genera el informe de resultados a partir de las carteras verificadas."""

import argparse
from pathlib import Path

import numpy as np

from .inference import read
from .layout import AMBER, BLUE, RED, TEAL, Document, count, duration, money, number, pct, rate
from .spec import INITIAL, MAIN, REPORT, SYMBOLS
from .study import BENCH_LABEL, PDF, PROFILES, Study, label

LIGHT = "Light-15m"
CONTROL = "Pruebas-1m"
DAY = "Swing-1d"
FUTURES = ("largos", "cortos", "ambos")
HEAD = ["Light", "Intra 15m", "Intra 1h", "Swing 4h", "Swing 1d", "Prueba 1m"]


def spot(st, plan, rule="actual", period="completo", case="base", scope="cartera"):
    return st.result("spot", plan, period, rule, case, scope)


def band(st, plan, period="completo", mode="spot", contrast="rango", block=14):
    return st.one("incertidumbre", mode, plan, period, contraste=contrast, bloque=block)


def signal(st, plan, period="completo"):
    return st.one("embudo", "spot", plan, period)


def full_series(st, plan=LIGHT, mode="spot"):
    return [
        ("Actual a mercado", st.curve(mode, plan) - INITIAL, TEAL),
        ("Sin rango a mercado", st.curve(mode, plan, rule="sin_rango") - INITIAL, RED),
        ("Saldo realizado actual", st.curve(mode, plan, suffix="saldo") - INITIAL, BLUE),
    ]


def signed_net(st, plan, **kwargs):
    return money(spot(st, plan, **kwargs)["neto"])


def cover(d, st):
    primary = [spot(st, p) for p in st.plans]
    positive = sum(r["neto"] > 0 for r in primary)
    test = sum(spot(st, p, period="prueba")["neto"] > 0 for p in st.plans)
    improve = sum(signal(st, p)["delta_neto"] > 0 for p in st.plans)
    light = primary[0]
    f = signal(st, LIGHT)
    d.start(
        "Estudio de estrategia",
        "Rentabilidad de BotCrypto y efecto del filtro ADX",
        f"Seis planes en {len(st.symbols)} pares de Bybit. Cada cartera parte de 1.000 USDT. "
        "La comparación incluye comisiones, deslizamiento, posiciones pendientes y financiación en perpetuos.",
        cover=True,
    )
    d.metrics(
        [
            ("Planes spot en positivo", f"{positive} de 6", "Cartera continua"),
            ("Positivos en 2026", f"{test} de 6", "Empezando sin posiciones"),
            ("Mejoran sin rango", f"{improve} de 6", "Neto de todo el período"),
        ]
    )
    d.title("Light de 15 minutos en spot  /  Beneficio acumulado en USDT")
    d.trajectory(full_series(st), height=181)
    d.note(
        "Lo que cambia al contar las posiciones abiertas",
        f"Los cierres sumaron {money(light['neto_cerradas'])} USDT. Las {light['abiertas']} operaciones pendientes "
        f"aportaban {money(light['neto_abiertas'])} USDT a precios de corte. El balance conjunto fue "
        f"{money(light['neto'])} USDT frente a {signed_net(st, LIGHT, scope='BTC')} USDT operando solo BTC.",
    )
    d.title("Cuánto limita el ADX")
    d.paragraph(
        f"En Light, la banda de 23 a 34 excluyó el {pct(f['rechazo_rango'])} de las señales que ya cumplían la "
        f"pendiente. Sin esa banda, las entradas pasaron de {count(f['entradas_actual'])} a "
        f"{count(f['entradas_sin_rango'])}. El neto cambió en {money(f['delta_neto'])} USDT. El perfil "
        "también limita las entradas por posiciones abiertas y por la exigencia de volver a tocar la EMA55."
    )
    d.note(
        "Cómo tomar una decisión con este informe",
        "Compara primero el neto a mercado y el tamaño de la muestra. Revisa después el año reservado, la "
        "dependencia de unos pocos pares y los lotes. La simulación no acredita una ventaja futura ni autoriza "
        "a activar el envío de órdenes.",
        accent=AMBER,
    )


def profile_results(d, st):
    d.start(
        "Spot  /  Perfiles",
        "Qué dejó cada perfil en spot",
        "Cada fila representa una alternativa independiente con entradas de al menos 10 USDT. "
        "El neto refleja el valor final de la cartera, incluidos los costes de una salida hipotética.",
    )
    rows = []
    for p in st.plans:
        r = spot(st, p)
        rows.append(
            [
                PROFILES[p],
                count(r["entradas"]),
                count(r["abiertas"]),
                money(r["neto"]),
                rate(r["retorno"], 3),
                pct(r["dd"], 2),
                pct(r["exposicion_media"], 2),
                f"{r['pares_positivos']}/{r['pares']}",
            ]
        )
    d.title("Cartera continua  /  2022-2026")
    d.table(
        ["Entrada", "Órdenes¹", "Abiertas", "Neto", "Retorno", "Caída", "Expos.", "Pares +"],
        rows,
        [99, 56, 54, 60, 67, 57, 58, 50],
        height=21,
    )
    d.paragraph(
        "¹ Una entrada inicia una posición. Las ventas parciales cuentan dentro de esa posición. "
        "Exposición es el importe nominal medio en relación con el capital inicial. La última columna indica "
        "pares con contribución positiva sobre pares que tuvieron actividad.",
        size=8.7,
    )
    rows = []
    for p in st.plans:
        r = spot(st, p, period="prueba")
        prev = spot(st, p, period="validacion")
        annual = st.one("calendario", "spot", p, "completo", frecuencia="Y", fecha="2026", regla="actual")
        rows.append(
            [
                PROFILES[p],
                money(prev["neto"]),
                count(r["entradas"]),
                money(r["neto"]),
                money(r["neto_abiertas"]),
                pct(r["dd"], 3),
                money(annual["neto"]),
            ]
        )
    d.title("Períodos independientes  /  Resultados en USDT")
    d.table(
        ["Entrada", "2025", "N.º 2026", "2026", "Abiertas²", "Caída 26", "Con arrastre"],
        rows,
        [100, 61, 65, 57, 65, 64, 78],
        height=21,
    )
    d.paragraph(
        "² Contribución de las operaciones que siguen abiertas al cierre de la prueba de 2026. "
        "El año reservado se inicia sin inventario. La última columna conserva el saldo y las posiciones "
        "de la cartera que comenzó en 2022. Los dos cálculos responden a preguntas distintas.",
        size=8.7,
    )
    d.title("La señal de cada plan")
    d.paragraph(
        "Light confirma 15 min con 1 h. Intraday confirma 15 min con 1 h y 4 h, o 1 h con 4 h y 12 h. "
        "Swing confirma 4 h con 12 h, o el día con la semana. Pruebas trabaja a 1 minuto sin confirmaciones "
        "y sirve como control de alta frecuencia."
    )
    d.note(
        "Tamaño de muestra",
        f"Swing diario abrió {count(spot(st, DAY)['entradas'])} posiciones en toda la serie y "
        f"{count(spot(st, DAY, period='prueba')['entradas'])} en la prueba de 2026. Una cifra pequeña limita "
        "la capacidad de distinguir una buena señal de unos pocos resultados favorables.",
    )


def btc(d, st):
    d.start(
        "Caso de uso  /  BTCUSDT",
        "Qué habría pasado operando solo BTC",
        "Esta cuenta simula por separado la selección de BTC en Telegram. Cada tamaño depende del saldo "
        "de ese único par. La contribución de BTC dentro de la cesta puede ser distinta.",
    )
    d.title("BTC spot  /  Desde 2022, con filtro actual")
    rows = []
    for plan in st.plans:
        x = spot(st, plan, scope="BTC")
        y = spot(st, plan, rule="sin_rango", scope="BTC")
        rows.append(
            [
                PROFILES[plan],
                count(x["entradas"]),
                money(x["neto_cerradas"]),
                money(x["neto_abiertas"]),
                money(x["neto"]),
                pct(x["dd"], 3),
                money(y["neto"]),
                signed_net(st, plan, period="prueba", scope="BTC"),
            ]
        )
    d.table(
        ["Perfil", "Entr.", "Cierres", "Abiertas", "Neto", "Caída", "Sin rango", "2026¹"],
        rows,
        [96, 46, 57, 57, 49, 60, 62, 54],
        height=21,
    )
    d.paragraph(
        "¹ El resultado de 2026 usa la banda original, con la cuenta reiniciada. Todos los importes están en USDT.",
        size=8.6,
    )
    d.title("BTC con Light  /  Neto a mercado en USDT")
    d.trajectory(
        [
            ("Actual", st.curve("spot", LIGHT, suffix="BTC") - INITIAL, TEAL),
            ("Sin rango", st.curve("spot", LIGHT, rule="sin_rango", suffix="BTC") - INITIAL, RED),
        ],
        height=158,
    )
    x = spot(st, LIGHT, scope="BTC")
    y = spot(st, LIGHT, scope="BTC", case="proteccion_previa")
    d.metrics(
        [
            ("Operaciones cerradas", count(x["cerradas"]), money(x["neto_cerradas"]) + " USDT"),
            ("Capital a mercado", number(x["capital_final"]), rate(x["retorno"], 3) + " en toda la serie"),
            ("Abiertas", count(x["abiertas"]), money(x["neto_abiertas"]) + " USDT al corte"),
        ]
    )
    d.note(
        "Por qué el saldo realizado puede engañar",
        f"El cierre de las operaciones terminadas deja {money(x['neto_cerradas'])} USDT. Al incluir la posición "
        f"pendiente, el resultado pasa a {money(x['neto'])} USDT. El stop de seguimiento y la salida por giro "
        "de EMA se activan en spot después de tocar el primer objetivo.",
    )
    d.paragraph(
        f"Si se habilitaran ambas salidas antes del primer objetivo, Light en BTC habría registrado "
        f"{count(y['entradas'])} entradas y {money(y['neto'])} USDT netos. Se repitió la secuencia completa "
        "para medir también el coste de todas las entradas adicionales.",
        space=5,
    )


def waiting(d, st):
    d.start(
        "Spot  /  Riesgo de espera",
        "Qué se queda abierto y durante cuánto tiempo",
        "Un objetivo de beneficio pequeño puede tardar meses en alcanzarse después de una caída. "
        "El bot mantiene ocupados el capital y el par mientras espera.",
    )
    d.title("Realización y duración de cada operación")
    rows = []
    for p in st.plans:
        x = spot(st, p)
        rows.append(
            [
                PROFILES[p],
                money(x["neto_cerradas"]),
                money(x["neto_abiertas"]),
                pct(x["acierto"]),
                duration(x["horas_mediana"]),
                duration(x["horas_p95"]),
                duration(x["horas_max"]),
                rate(x["peor_op"], 1),
            ]
        )
    d.table(
        ["Perfil", "Cierres", "Abiertas", "Acierto", "Mediana", "P95", "Máxima", "Peor¹"],
        rows,
        [97, 54, 60, 55, 59, 61, 64, 55],
        height=19.5,
    )
    d.paragraph(
        "Acierto solo sobre cierres. El 95 % de las duraciones queda en o por debajo de P95. "
        "¹ Peor retorno individual sobre el nominal invertido, incluyendo operaciones pendientes.",
        size=8.6,
    )
    d.title("Posiciones de al menos 30 días")
    rows = []
    for p in st.plans:
        z = st.one("duraciones", "spot", p, "completo", regla="actual", horas=720)
        rows.append(
            [
                PROFILES[p],
                count(z["duracion_al_menos"]),
                count(z["abiertas_largas"]),
                pct(z["fraccion_tiempo"]),
                pct(z["capital_tiempo"]),
                money(z["neto_duracion_larga"]),
                count(spot(st, p)["ocupada"]),
            ]
        )
    d.table(
        ["Perfil", "N.º", "Abiertas", "Tiempo", "Capital-tiempo", "Neto", "Ocupada²"],
        rows,
        [96, 47, 63, 59, 84, 59, 68],
        height=19.5,
    )
    d.paragraph(
        "Capital-tiempo pondera la duración de cada episodio por su importe de entrada. "
        "² Todas las señales válidas bloqueadas por una posición abierta, de cualquier duración.",
        size=8.6,
    )
    pending = sorted(
        st.rows("extremos", "spot", LIGHT, "completo", regla="actual", motivo="abierta"), key=lambda x: x["neto"]
    )
    d.title("Light  /  Hasta cinco posiciones pendientes con peor resultado")
    if pending:
        d.table(
            ["Par", "Apertura UTC", "Duración", "ADX", "Adversa", "Retorno", "USDT"],
            [
                [
                    r["par"],
                    r["apertura"],
                    duration(r["horas"]),
                    number(r["adx"], 1),
                    rate(r["mae"], 1),
                    rate(r["retorno_nominal"], 1),
                    money(r["neto"]),
                ]
                for r in pending[:5]
            ],
            [75, 103, 67, 44, 59, 60, 59],
            height=18.5,
            left=(0, 1),
        )
    else:
        d.paragraph("Light no conservó operaciones al corte.")
    d.paragraph(
        "La excursión adversa representa el peor movimiento observado desde la entrada. La rentabilidad "
        "incluye los costes del cierre estimado. Una posición aún abierta puede seguir perdiendo o recuperarse.",
        size=8.8,
    )


def costs(d, st):
    d.start(
        "Spot  /  Tamaño y costes",
        "Qué cambia con el mínimo de 10 USDT",
        "El tamaño se fija al abrir. Se redondea la solicitud en USDT y se conservan las unidades cuando "
        "una venta parcial o su remanente quedarían por debajo de los límites del instrumento.",
    )
    d.title("Fracciones ideales frente a la lógica actual")
    rows = []
    for p in st.plans:
        orig = st.result("anterior", p)
        v = spot(st, p)
        rows.append(
            [
                PROFILES[p],
                money(orig["neto"]),
                money(v["neto"]),
                money(v["neto"] - orig["neto"]),
                f"{v['ventas_tp1']}/{v['tp1']}",
                f"{v['ventas_tp2']}/{v['tp2']}",
                count(v["abiertas_bajo_minimo"]) + " / " + number(sum(st.small_holdings(p).values())),
            ]
        )
    d.table(
        ["Perfil", "Anterior", "Actual", "Cambio", "Ventas / TP1", "Ventas / TP2", "N.º / USDT¹"],
        rows,
        [98, 60, 55, 56, 78, 78, 75],
        height=21,
    )
    d.paragraph(
        "Ventas sobre objetivos alcanzados. ¹ Posiciones pendientes bajo el mínimo de venta y valor neto "
        "que se les atribuye en USDT. Ese importe está incluido en el capital final y puede no estar "
        "disponible de inmediato en efectivo.",
        size=8.7,
    )
    d.note(
        "Ejemplo con un mínimo de venta de 5 USDT",
        "Si compras 10 USDT y vendes el 60 %, te quedan cerca de 4 USDT. El segundo tramo del 20 % equivale a "
        "unos 2 USDT. Con los objetivos configurados se mantienen las unidades hasta la salida. El seguimiento "
        "sí se activa al alcanzar el primer objetivo.",
    )
    d.title("De bruto a neto  /  Cesta spot con el ADX actual")
    rows = []
    for p in st.plans:
        x = spot(st, p)
        rows.append(
            [
                PROFILES[p],
                money(x["bruto"]),
                money(-x["comisiones"]),
                money(-x["deslizamiento"]),
                money(x["neto"]),
                number(x["comision_equilibrio_pb"], 1),
                signed_net(st, p, case="sin_friccion"),
            ]
        )
    d.table(
        ["Perfil", "Bruto", "Comisión", "Desliz.", "Neto", "Equil. pb", "Sin costes"],
        rows,
        [97, 59, 65, 59, 53, 60, 70],
        height=21,
    )
    d.paragraph(
        "El equilibrio indica cuántos puntos básicos por lado admite el resultado manteniendo fijas las "
        "operaciones. Si es negativo, eliminar la comisión por sí solo resulta insuficiente. La columna sin "
        "costes vuelve a simular las entradas y salidas desde el inicio."
    )
    d.note(
        "El margen entre el objetivo y los costes es estrecho",
        "Una operación de ida y vuelta soporta aproximadamente un 0,24 % entre comisiones y deslizamiento. "
        "Tras tocar TP1, un retroceso hasta el nivel de protección del 0,20 % puede terminar en pérdida neta.",
        accent=AMBER,
    )


def filters(d, st):
    d.start(
        "ADX  /  Diagnóstico",
        "Cuántas oportunidades bloquea el ADX",
        "El bot exige que el ADX de 14 períodos esté por encima de 23 y como máximo en 34. "
        "Cada intervalo debe cumplirlo, además de tener la pendiente que corresponde al color de LazyBear.",
    )
    rows = []
    for p in st.plans:
        f = signal(st, p)
        rows.append(
            [
                PROFILES[p],
                count(f["colores_mtf"]),
                count(f["pendientes_mtf"]),
                count(f["pasa"]),
                pct(f["rechazo_rango"]),
                pct(f["rechazo_adx_total"]),
                count(f["entradas_actual"]),
                count(f["entradas_sin_rango"]),
            ]
        )
    d.title("De los cierres candidatos a las compras spot")
    d.table(
        ["Perfil", "Color", "Pendiente", "Banda", "Fuera¹", "Total²", "Entr.", "Sin banda"],
        rows,
        [99, 70, 69, 55, 57, 51, 43, 66],
        height=21,
        size=8.5,
    )
    d.paragraph(
        "Color incluye el orden de las EMA, los colores y el contador de la entrada. Pendiente añade "
        "tres lecturas estrictamente ascendentes o descendentes. Banda añade los límites de nivel. "
        "¹ Rechazo del rango después de la pendiente. ² Rechazo de ambas reglas sobre la columna Color.",
        size=8.8,
    )
    rows = []
    for p in st.plans:
        f = signal(st, p)
        rows.append(
            [
                PROFILES[p],
                *[count(f[k]) for k in ("bajo", "alto", "mixto", "falla_raiz", "falla_confirmacion", "fallan_ambas")],
            ]
        )
    d.title("Dónde se incumple la banda")
    d.table(
        ["Perfil", "Bajo", "Alto", "Mixto", "Entrada", "Confirm.", "Ambas"],
        rows,
        [96, 63, 63, 56, 66, 67, 65],
        height=20,
    )
    d.paragraph(
        "Las tres primeras columnas numéricas reparten los rechazos según el nivel del ADX. Las tres últimas "
        "reparten esos mismos rechazos según el intervalo donde se incumplió. Un caso mixto tiene al menos "
        "un intervalo con ADX de 23 o menos y otro superior a 34.",
        size=8.8,
    )
    f = signal(st, LIGHT)
    d.note(
        "Por qué eliminar el límite no genera una compra por señal",
        f"Sin la banda, Light detectó {count(f['pendientes_mtf'])} cierres candidatos. En "
        f"{count(f['ocupada_sin_rango'])} ya había una posición abierta y en "
        f"{count(f['reentrada_sin_rango'])} se esperaba un nuevo toque a la EMA55. Quedaron "
        f"{count(f['entradas_sin_rango'])} entradas. Los cierres consecutivos pueden pertenecer a la misma señal.",
    )
    d.paragraph(
        "Para saber si conviene retirar el filtro hay que volver a simular todas las operaciones. "
        "Una nueva entrada puede ocupar el lugar de otra más rentable y cambiar el saldo disponible.",
        space=5,
    )


def variants(d, st):
    d.start(
        "ADX  /  Alternativas",
        "Qué se gana o pierde al relajar cada condición",
        "Neto en USDT de cada cartera spot entre 2022 y 2026. Se conservan las EMA, la regla de color, "
        "el contador de entrada, las restricciones de reentrada y los costes.",
    )
    names = [
        "Actual",
        "Sin rango",
        "Sin máximo",
        "Sin mínimo",
        "Solo en entrada",
        "Solo en confirm.",
        "Sin pendiente",
        "Sin ADX",
    ]
    rows = [[name, *[signed_net(st, p, rule=r) for p in st.plans]] for name, r in zip(names, MAIN, strict=True)]
    d.table(["Banda activa", *HEAD], rows, [101, 55, 64, 64, 63, 64, 72], height=21, highlight=(0, 1))
    d.paragraph(
        "Sin rango mantiene la pendiente. Sin máximo conserva solo ADX mayor que 23. Sin mínimo conserva "
        "solo ADX de hasta 34. Las reglas por intervalo indican dónde sigue activo el rango. Sin pendiente "
        "mantiene el nivel. Sin ADX elimina ambos requisitos.",
        size=8.9,
    )
    groups = ("coincidentes", "desplazadas", "reordenadas", "bajo", "alto", "mixto")
    effects = []
    for p in st.plans:
        vals = {r["grupo"]: r["impacto"] for r in st.rows("atribucion", "spot", p, "completo")}
        effects.append([PROFILES[p], *[money(vals[k]) for k in groups], money(sum(vals.values()))])
    d.title("Qué explica la diferencia al quitar la banda")
    d.table(
        ["Perfil", "Iguales", "Salen", "Cambian", "Bajo", "Alto", "Mixto", "Total"],
        effects,
        [95, 57, 54, 62, 54, 53, 54, 53],
        height=20.5,
    )
    d.paragraph(
        "Iguales recoge el cambio de tamaño en las mismas entradas. Salen descuenta las operaciones que "
        "desaparecen. Cambian incluye nuevas entradas que habrían pasado el filtro original, ahora posibles "
        "por otro orden de posiciones. Las restantes se agrupan por nivel del ADX.",
        size=8.9,
    )
    levels = st.rows("tramos", "spot", LIGHT, "completo", criterio="intervalo")
    category = {r["grupo"]: r for r in levels}
    d.note(
        "El papel de las confirmaciones en Light",
        f"Al retirar el rango se abrieron {count(category['solo_confirmacion']['entradas'])} posiciones que "
        "cumplían la banda en 15 minutos y fallaban en 1 hora. Su resultado conjunto fue "
        f"{money(category['solo_confirmacion']['neto'])} USDT. Las que fallaban solo en 15 minutos aportaron "
        f"{money(category['solo_raiz']['neto'])} USDT. Estas contribuciones dependen del resto de entradas.",
    )


def matrix(d, st):
    d.start(
        "ADX  /  Sensibilidad",
        "Los 42 rangos en Light",
        "Rentabilidad neta sobre la cuenta completa. Filas con límite inferior estricto y columnas con límite superior "
        "inclusivo. El marco señala el filtro actual. Cada celda conserva la pendiente.",
    )
    levels = st.rows("rangos", "spot", LIGHT)
    for field, title in [("completo", "Cartera continua  /  2022-2026"), ("prueba", "Cartera reiniciada  /  2026")]:
        d.title(title)
        d.heat(levels, field, height=20.2)
    positive = sum(z["completo"] > 0 for z in levels)
    test = sum(z["prueba"] > 0 for z in levels)
    both = sum(z["validacion"] > 0 and z["prueba"] > 0 for z in levels)
    d.note(
        "Estabilidad entre períodos",
        f"En la serie continua terminaron en positivo {positive} de 42 rangos. En 2026 fueron {test}. "
        f"Solo {both} obtuvieron resultados positivos tanto en 2025 como en 2026. Esas celdas comparten señales "
        "y están correlacionadas entre sí.",
    )
    d.paragraph(
        "La escala de color se normaliza en cada tabla. El comparador permite consultar las seis entradas "
        "y cada dirección, con la caída máxima y el número de operaciones por celda. La elección formal "
        "se fijó utilizando exclusivamente los datos anteriores a 2026.",
        space=6,
    )


def selection(d, st):
    d.start(
        "ADX  /  Validación",
        "Qué filtros pasaron la prueba temporal",
        "Se entrenó con los años 2022 a 2024. El año 2025 sirvió para aceptar o rechazar una sola opción. "
        "La prueba final va del 1 de enero al 28 de diciembre de 2026, sin posiciones iniciales.",
    )
    rows = []
    for p in st.plans:
        x = st.selection["spot", p]
        r = spot(st, p, period="prueba", rule=x["congelado"])
        rows.append(
            [
                PROFILES[p],
                str(x["candidatos"]),
                label(x["ganador"]),
                rate(x["ganador_2025"], 3),
                label(x["congelado"]),
                count(r["entradas"]),
                money(r["neto"]),
            ]
        )
    d.title("Selección en spot")
    d.table(
        ["Perfil", "Aptos", "Primero", "2025", "Fijado", "N.º 26", "Neto 26"],
        rows,
        [94, 43, 96, 59, 91, 47, 57],
        height=21,
        size=8.2,
        left=(0, 2, 4),
    )
    d.paragraph(
        "Se exigen al menos 100 entradas y cinco pares en desarrollo. Se maximiza retorno menos caída máxima. "
        "En 2025, el primero debe tener 30 entradas, tres pares y un resultado positivo superior al del filtro "
        "actual. Si falla, se conserva la referencia sin probar al segundo.",
        size=9.0,
    )
    d.title("Sensibilidad por perfil  /  Cuántos de los 42 rangos cumplen cada criterio")
    rows = []
    for p in st.plans:
        grid = st.rows("rangos", "spot", p)
        rows.append(
            [
                PROFILES[p],
                *[count(sum(r[k] > 0 for r in grid)) for k in ("completo", "validacion", "prueba")],
                count(sum(r["validacion"] > 0 and r["prueba"] > 0 for r in grid)),
                count(sum(r["anos_positivos"] >= 4 for r in grid)),
                count(sum(r["anos_mejores"] >= 4 for r in grid)),
            ]
        )
    d.table(
        ["Perfil", "+ Total", "+ 2025", "+ 2026", "+ Ambos", "+ 4 años¹", "Mejor 4²"],
        rows,
        [100, 61, 59, 59, 64, 70, 68],
        height=20,
    )
    d.paragraph(
        "¹ En positivo al menos cuatro años, reiniciando la cartera. ² Mejor que el filtro actual al menos "
        "cuatro años con los mismos reinicios. Cada criterio se evalúa por separado.",
        size=8.7,
    )
    picks = [st.selection[group, p] for group in ("spot", *FUTURES) for p in st.plans]
    changed = sum(x["aceptado"] for x in picks)
    d.note(
        "Resultado del proceso de selección",
        f"En las 24 combinaciones de perfil y mercado, {changed} alternativas a la banda original superaron la "
        "validación. Mantener el rango por descarte no demuestra rentabilidad. Escoger ahora la mejor celda de "
        "2026 requeriría evaluarla de nuevo con datos posteriores.",
    )


def evidence(d, st):
    d.start(
        "ADX  /  Incertidumbre",
        "Qué tan sólida es la diferencia",
        "La comparación principal mide el resultado sin rango menos el resultado actual en 2026. "
        "Un número positivo favorece retirar la banda. Las diferencias y los límites del 95 % se indican en USDT.",
    )
    for contrast, title in (
        ("rango", "Efecto de eliminar solo el rango"),
        ("efectivo", "Regla actual frente a efectivo sin intereses"),
    ):
        rows = []
        for p in st.plans:
            a, b = (band(st, p, "prueba", "spot", contrast, k) for k in (14, 60))
            rows.append(
                [
                    PROFILES[p],
                    money(a["delta"] * INITIAL),
                    money(a["limite_inf"] * INITIAL),
                    money(a["limite_sup"] * INITIAL),
                    number(a["p_holm"], 4) if a["variacion"] else "s/d",
                    money(b["limite_inf"] * INITIAL),
                    money(b["limite_sup"] * INITIAL),
                    count(a["dias_distintos"]),
                ]
            )
        d.title("Spot  /  " + title)
        d.table(
            ["Perfil", "Efecto", "Inf. 14", "Sup. 14", "p Holm", "Inf. 60", "Sup. 60", "Días¹"],
            rows,
            [96, 58, 56, 55, 57, 55, 55, 45],
            height=20,
        )
    d.paragraph(
        f"¹ Días con retornos diferentes. Se tomaron {count(st.replicates)} muestras emparejadas de bloques "
        "circulares de 14 y 60 días. Los percentiles de la diferencia acumulada forman intervalos individuales. "
        "El valor p bilateral de 14 días se aproxima con diferencias logarítmicas centradas y se ajusta "
        "por Holm entre las 24 combinaciones de cada contraste."
    )
    n = sum(band(st, p, "prueba", mode)["p_holm"] < 0.05 for mode in ("spot", *FUTURES) for p in st.plans)
    better = sum(
        band(st, p, "prueba", mode)["p_holm"] < 0.05 and band(st, p, "prueba", mode)["delta"] > 0
        for mode in ("spot", *FUTURES)
        for p in st.plans
    )
    d.note(
        "Interpretación de las 24 comparaciones de banda",
        f"{n} quedaron por debajo del umbral ajustado de 0,05. De ellas, {better} favorecieron quitar la banda. "
        "Un intervalo que cruza cero admite tanto mejora como deterioro. Con pocas operaciones o posiciones muy "
        "largas hay poca información para medir su incertidumbre.",
    )
    d.paragraph(
        "Con 362 días disponibles solo caben seis bloques completos de 60 días. La comprobación de 60 días "
        "muestra sensibilidad a una dependencia más larga. Reordenar días no vuelve a generar las señales "
        "ni corrige sesgos de ejecución o de selección de activos.",
        size=8.9,
    )


def contributions(d, st):
    d.start(
        "Spot  /  Composición",
        "Qué aportó cada par",
        "Resultado en USDT de cada activo dentro de la cartera de cada perfil. Los importes comparten un "
        "saldo, por lo que pueden diferir de las simulaciones de un único par. Se incluyen posiciones abiertas.",
    )
    parts = {p: {r["par"]: r for r in st.rows("pares", "spot", p, "completo", regla="actual")} for p in st.plans}
    ordered = sorted(st.symbols, key=lambda s: parts[LIGHT][s]["neto"])
    rows = []
    for symbol in ordered:
        rows.append(
            [
                symbol.removesuffix("USDT"),
                *[money(parts[p][symbol]["neto"]) if parts[p][symbol]["entradas"] else "s/op." for p in st.plans],
            ]
        )
    rows.append(["Total", *[signed_net(st, p) for p in st.plans]])
    d.table(["Par", *HEAD], rows, [70, 60, 67, 66, 67, 66, 75], height=18.7, highlight=(len(rows) - 1,))
    d.paragraph(
        "Los pares están ordenados por su contribución a Light. «s/op.» significa que no hubo una entrada. "
        "Un resultado que redondea a cero puede incluir operaciones muy pequeñas.",
        size=8.6,
    )
    d.title("¿Depende el resultado de una sola moneda?")
    rows = []
    for plan in st.plans:
        loo = st.rows("exclusiones", "spot", plan, "completo")
        vals = [x["actual"] * INITIAL for x in loo]
        rows.append(
            [
                PROFILES[plan],
                money(min(vals)),
                money(max(vals)),
                count(sum(x > 0 for x in vals)),
                count(sum(x["delta"] > 0 for x in loo)),
                signed_net(st, plan, period="comun", scope="cuatro"),
            ]
        )
    d.table(
        ["Entrada", "Mín. sin 1", "Máx. sin 1", "Positivos¹", "Mejora²", "4 pares³"],
        rows,
        [102, 71, 71, 72, 65, 68],
        height=18.5,
    )
    d.paragraph(
        "Se recalculó la cartera excluyendo un par cada vez. ¹ Casos positivos con la banda. ² Casos donde "
        "quitar el rango mejora el neto. ³ BTC, ETH, XRP y SOL con 55 cierres semanales disponibles desde "
        "2023 y saldo inicial propio.",
        size=8.6,
        space=2,
    )


def calendar(d, st):
    d.start(
        "Spot  /  Calendario",
        "Cómo cambian los resultados con el mercado",
        "La cartera continua mantiene el saldo y el inventario a través de cada cambio de año. "
        "Los porcentajes se calculan sobre el valor de la cartera al cierre del período anterior.",
    )
    rows = []
    for plan in st.plans:
        years = st.rows("calendario", "spot", plan, "completo", regla="actual", frecuencia="Y")
        months = st.rows("calendario", "spot", plan, "completo", regla="actual", frecuencia="M")
        pos = sum(x["retorno"] > 1e-12 for x in months)
        neg = sum(x["retorno"] < -1e-12 for x in months)
        rows.append([PROFILES[plan], *[rate(y["retorno"], 2) for y in years], f"{pos} / {neg}"])
    d.title("Retornos anuales y meses positivos o negativos")
    d.table(
        ["Perfil", "2022", "2023", "2024", "2025", "2026¹", "Meses + / -"],
        rows,
        [96, 58, 58, 58, 58, 58, 77],
        height=21,
    )
    d.paragraph(
        "¹ Hasta el 28 de diciembre. Los meses sin movimiento se excluyen del recuento final. "
        "Una posición que lleva varios años abierta puede explicar gran parte de los cambios de un año.",
        size=8.8,
    )
    d.title("Contribución en USDT según el contexto de BTC")
    rows = []
    for plan in st.plans:
        regimes = {x["segmento"]: x for x in st.rows("regimen", "spot", plan, "completo", regla="actual")}
        rows.append(
            [PROFILES[plan], *[money(regimes[k]["neto"]) for k in ("subida", "lateral", "caida", "alta", "moderada")]]
        )
    d.table(
        ["Perfil", "Subida", "Lateral", "Caída", "Vol. alta", "Vol. moderada"],
        rows,
        [98, 68, 68, 68, 73, 93],
        height=21,
    )
    d.paragraph(
        "Subida y caída exigen un cambio superior al 10 % en valor absoluto durante los 90 días anteriores. "
        "La segunda agrupación distingue si la volatilidad anualizada de 30 días supera el 60 %. "
        "Toda la clasificación utiliza precios anteriores al día medido. Las dos agrupaciones se solapan.",
        size=8.8,
    )
    months = st.rows("calendario", "spot", LIGHT, "completo", regla="actual", frecuencia="M")
    worst = min(months, key=lambda x: x["retorno"])
    best = max(months, key=lambda x: x["retorno"])
    light = spot(st, LIGHT)
    d.note(
        "Cuánto duró la caída en Light",
        f"El mes más adverso fue {worst['fecha']} con {rate(worst['retorno'], 3)}. El mejor fue "
        f"{best['fecha']} con {rate(best['retorno'], 3)}. La cartera pasó hasta "
        f"{count(light['dias_bajo_maximo'])} días consecutivos por debajo de un máximo previo.",
    )
    d.paragraph(
        "El comparador desglosa los meses de cada perfil. Los registros también permiten distinguir la "
        "influencia de los episodios anteriores al comenzar la prueba reservada de 2026.",
        size=8.9,
        space=6,
    )


def starts(d, st):
    d.start(
        "Spot  /  Sensibilidad a la fecha",
        "Qué pasaría al empezar en otro mes",
        "Cada primer día de mes, desde enero de 2022 hasta diciembre de 2025, se inicia una cartera de "
        "1.000 USDT sin posiciones y se opera durante doce meses. Al final se valoran también las posiciones "
        "pendientes. Cada cifra de resultado es el neto en USDT.",
    )
    for scope, heading in [("cartera", "Cartera de pares disponibles"), ("BTC", "Solo BTCUSDT")]:
        rows = []
        for plan in st.plans:
            samples = st.rows("inicios", "spot", plan, universo=scope)
            current = {v["inicio"]: v for v in samples if v["regla"] == "actual"}
            other = {v["inicio"]: v["neto"] for v in samples if v["regla"] == "sin_rango"}
            x = np.array([v["neto"] for v in current.values()])
            y = np.array([other[k] for k in current])
            rows.append(
                [
                    PROFILES[plan],
                    count(np.sum(x > 1e-10)),
                    count(np.sum(x < -1e-10)),
                    count(sum(v["entradas"] == 0 for v in current.values())),
                    money(np.min(x)),
                    money(np.median(x)),
                    money(np.max(x)),
                    money(np.median(y)),
                    count(np.sum(y - x > 1e-9)),
                ]
            )
        d.title(heading)
        d.table(
            ["Perfil", "Pos.", "Neg.", "Vacías", "Peor", "Mediana", "Mejor", "Med. sin¹", "Mejora²"],
            rows,
            [99, 36, 37, 44, 52, 59, 48, 60, 54],
            height=20.8,
            size=8.5,
            highlight=(0,),
        )
    d.paragraph(
        "Pos. y Neg. son períodos con ganancias y pérdidas bajo el rango actual. Vacías cuenta los que no "
        "tuvieron operaciones. ¹ Mediana del neto al retirar la banda, manteniendo la pendiente. "
        "² Número de períodos en los que quitar la banda elevó el neto, incluso si siguió siendo negativo.",
        size=8.9,
    )
    btc = st.rows("inicios", "spot", LIGHT, universo="BTC", regla="actual")
    worst = min(btc, key=lambda x: x["neto"])
    d.note(
        "Por qué tantas ventanas positivas pueden coexistir con una pérdida acumulada",
        f"En BTC, Light obtuvo saldo positivo en {sum(r['neto'] > 1e-10 for r in btc)} de {len(btc)} inicios. "
        f"El peor comenzó en {worst['inicio']} y acabó con {money(worst['neto'])} USDT. La simulación continua "
        f"de BTC acabó con {signed_net(st, LIGHT, scope='BTC')} USDT. Al volver a empezar se eliminan los "
        "bloqueos de posiciones heredadas y se cambia la secuencia de entradas.",
    )
    d.paragraph(
        "Dos ventanas consecutivas comparten once meses. Contar períodos positivos describe la sensibilidad "
        "a la fecha de inicio. No estima la probabilidad de ganar el próximo año. Los inicios de enero se "
        "conciliaron con sus respectivos libros anuales. La prueba de 2026 se trata aparte porque termina "
        "el 28 de diciembre.",
        size=8.9,
    )


def benchmarks(d, st):
    d.start(
        "Referencias  /  Exposición",
        "Qué pasó si el capital se mantuvo en efectivo o en spot",
        "Las referencias compran en la primera apertura diaria disponible de cada activo y conservan la "
        "posición. El presupuesto asignado a activos aún no negociables permanece en efectivo, sin intereses.",
    )
    rows = []
    for key, text in BENCH_LABEL.items():
        if ("completo", key) not in st.benchmarks:
            continue
        x, y = (st.benchmarks[k, key] for k in ("completo", "prueba"))
        rows.append(
            [
                text,
                money(x["retorno"] * INITIAL),
                rate(x["retorno"]),
                pct(x["dd"], 2),
                money(y["retorno"] * INITIAL),
                rate(y["retorno"]),
                pct(y["dd"], 2),
            ]
        )
    d.title("Tenencia pasiva  /  Retornos de la cuenta completa")
    d.table(
        ["Referencia", "USDT", "Retorno", "Caída", "USDT 26", "Ret. 26", "Caída 26"],
        rows,
        [108, 68, 69, 60, 66, 65, 62],
        height=20,
    )
    d.paragraph(
        "La cesta del 1 % invierte 10 USDT por activo. Las cestas del 100 % reparten todo el capital a partes "
        "iguales. Se aplican costes de entrada y salida. Las cuatro monedas son BTC, ETH, XRP y SOL.",
        size=8.8,
    )
    d.title("Light en BTC frente a mantener 10 USDT en BTC  /  Neto en USDT")
    d.trajectory(
        [
            ("BTC con Light", st.curve("spot", LIGHT, suffix="BTC") - INITIAL, TEAL),
            ("Tenencia de BTC al 1 %", st.benchmark("completo", "btc_1") - INITIAL, BLUE),
        ],
        height=166,
    )
    x = spot(st, LIGHT, scope="BTC")
    y = st.benchmarks["completo", "btc_1"]
    d.note(
        "La exposición diferencia los riesgos",
        f"El nominal medio de Light en BTC fue el {pct(x['exposicion_media'], 3)} del capital inicial. "
        f"Mantener 10 USDT en BTC desde el inicio dejó {money(y['retorno'] * INITIAL)} USDT y tuvo una caída "
        f"máxima del {pct(y['dd'], 3)} de la cuenta. Las dos estrategias pasaron distinto tiempo en el mercado.",
    )
    d.paragraph(
        "Una caída baja de la cuenta puede coexistir con pérdidas grandes sobre una compra individual. "
        "El efectivo no genera rendimiento en el modelo. No se incluyen impuestos, intereses por el saldo "
        "ni costes fijos de alojamiento del bot.",
        space=5,
    )


def stress(d, st):
    d.start(
        "Spot  /  Pruebas de estrés",
        "Cuánto influyen la ejecución y las salidas",
        "La tabla muestra el neto en USDT de cada escenario con el ADX actual. Cada fila repite la cronología "
        "completa de entradas, parciales y cierres sobre el mismo historial.",
    )
    cases = (
        "base",
        "desl_0",
        "desl_5",
        "desl_10",
        "sin_comision",
        "comision_doble",
        "sin_friccion",
        "adverso_primero",
        "favorable_primero",
        "solo_cierres",
        "retraso_1m",
        "esperar_volumen",
        "confirmacion_previa",
        "historia_200",
        "proteccion_previa",
        "solo_stop_previo",
        "solo_giro_previo",
        "venta_unica",
        "venta_unica_protegida",
    )
    names = (
        "Actual",
        "Sin deslizamiento",
        "Deslizamiento 5 pb",
        "Deslizamiento 10 pb",
        "Sin comisión",
        "Comisión doble",
        "Sin ningún coste",
        "Adverso primero",
        "Favorable primero",
        "Apertura y cierre",
        "Retraso de 1 min",
        "Esperar volumen",
        "Confirmación previa",
        "Exigir 200 velas",
        "Stop y giro previos",
        "Solo stop previo",
        "Solo giro previo",
        "Una venta final",
        "Una venta y protección",
    )
    rows = []
    for sc, name in zip(cases, names, strict=True):
        values = [
            "n/a" if sc == "confirmacion_previa" and p == CONTROL else signed_net(st, p, case=sc) for p in st.plans
        ]
        rows.append([name, *values])
    d.table(["Escenario", *HEAD], rows, [126, 58, 63, 61, 62, 62, 69], height=17.7, size=8.25, highlight=(0, 14))
    d.paragraph(
        "Un punto básico equivale al 0,01 %. Los extremos se prueban en orden opuesto dentro del minuto. "
        "La confirmación previa omite el cierre superior que coincide con la entrada. El control de un minuto "
        "carece de confirmaciones. Exigir 200 cierres reduce en particular la muestra semanal. "
        "Esperar volumen retrasa la entrada hasta la apertura del primer minuto con negociación.",
        size=8.7,
    )
    x = spot(st, LIGHT)
    z = spot(st, LIGHT, case="proteccion_previa")
    d.note(
        "El coste de salir antes del primer objetivo",
        f"En Light, activar stop y giro desde la entrada cambió el número de operaciones de "
        f"{count(x['entradas'])} a {count(z['entradas'])}. Las comisiones pasaron de {number(x['comisiones'])} "
        f"a {number(z['comisiones'])} USDT. La caída máxima pasó del {pct(x['dd'], 2)} al {pct(z['dd'], 2)}.",
    )
    ctrl = spot(st, CONTROL, case="proteccion_previa")
    d.paragraph(
        f"En Pruebas de 1 minuto con protección previa hubo {count(ctrl['sin_capital'])} candidatas sin "
        "efectivo libre. Un rechazo mantiene libre el par para una señal posterior. Ningún cambio de esta "
        "tabla modifica las reglas del servicio.",
        size=8.9,
        space=3,
    )


def futures(d, st):
    d.start(
        "Perpetuos  /  Direcciones",
        "Cómo cambia el resultado en futuros",
        "Perpetuos lineales con exposición teórica de 1x. Un 1 % del saldo realizado determina el nominal de "
        "cada operación. Se admiten fracciones para comparar las señales. Más adelante se exigen lotes enteros.",
    )
    for period, title in (("completo", "Cartera continua  /  2022-2026"), ("prueba", "Año reservado  /  2026")):
        rows = []
        for p in st.plans:
            a, b, c = (st.result(m, p, period) for m in FUTURES)
            rows.append(
                [
                    PROFILES[p],
                    count(a["entradas"]),
                    money(a["neto"]),
                    count(b["entradas"]),
                    money(b["neto"]),
                    count(c["entradas"]),
                    money(c["neto"]),
                    pct(c["dd"], 2),
                ]
            )
        d.title(title)
        d.table(
            ["Perfil", "N.º L", "Largos", "N.º C", "Cortos", "N.º A", "Ambos", "Caída A"],
            rows,
            [96, 53, 60, 54, 60, 56, 60, 59],
            height=20.7,
        )
    d.paragraph(
        "Los recuentos corresponden a largos (L), cortos (C) o ambos (A). Importes netos en USDT. "
        "Ambos comparte un saldo y admite una posición por par, de modo que no equivale a sumar las columnas "
        "de compras y ventas.",
        size=8.8,
    )
    d.title("Ambos sentidos  /  Costes y financiación en toda la serie")
    rows = []
    for p in st.plans:
        r = st.result("ambos", p)
        rows.append(
            [
                PROFILES[p],
                money(r["bruto"]),
                money(-r["comisiones"]),
                money(-r["deslizamiento"]),
                money(r["financiacion"]),
                money(r["neto"]),
                money(st.result("ambos", p, case="taker_5.5pb")["neto"]),
            ]
        )
    d.table(
        ["Perfil", "Bruto", "Comisión", "Desliz.", "Financ.", "Neto", "A 5,5 pb¹"],
        rows,
        [94, 56, 62, 54, 57, 58, 64],
        height=18.5,
        size=8.3,
    )
    d.paragraph(
        "¹ Cambia la comisión por lado del 0,06 % del bot al 0,055 %. La financiación positiva es un ingreso. "
        "Se calcula sobre el remanente en cada instante de pago.",
        size=8.6,
        space=5,
    )


def futures_adx(d, st):
    d.start(
        "Perpetuos  /  ADX y apalancamiento",
        "Cómo se comporta la banda en cada dirección",
        "Cambios en USDT al retirar el rango y conservar la pendiente, con un nominal de 1x. "
        "Los números positivos indican un mejor resultado sin banda, incluso si ambas carteras perdieron dinero.",
    )
    for period, title in [("completo", "Diferencias en toda la serie"), ("prueba", "Diferencias en 2026")]:
        rows = []
        for p in st.plans:
            v = st.result("ambos", p, period, "sin_rango")
            f = st.one("embudo", "ambos", p, period)
            rows.append(
                [
                    PROFILES[p],
                    *[money(band(st, p, period, m)["delta"] * INITIAL) for m in FUTURES],
                    pct(f["rechazo_rango"]),
                    count(v["entradas"]),
                    money(v["neto"]),
                ]
            )
        d.title(title + "  /  Efecto sin rango")
        d.table(
            ["Perfil", "Largos", "Cortos", "Ambos", "Excluye¹", "Entr. sin²", "Neto sin²"],
            rows,
            [96, 60, 58, 60, 62, 63, 63],
            height=19.5,
        )
    d.paragraph(
        "¹ Porcentaje de cierres en ambos sentidos excluidos solo por el rango tras cumplir la pendiente. "
        "² Número y neto de las operaciones en ambos sentidos al retirar esa banda.",
        size=8.6,
    )
    rows = []
    for p in st.plans:
        x = st.result("ambos", p, case="futuros_10x")
        y = st.result("ambos", p, case="futuros_10x_5pb")
        rows.append(
            [
                PROFILES[p],
                money(st.result("ambos", p)["neto"]),
                money(x["neto"]),
                pct(x["dd"], 2),
                count(x["liquidaciones"]),
                money(y["neto"]),
                count(x["entradas_fuera_minimo"]),
            ]
        )
    d.title("Ambos  /  Sensibilidad al apalancamiento con la banda vigente")
    d.table(
        ["Perfil", "Neto 1x", "Neto 10x", "Caída 10x", "Liq. 10x", "10x, 5 pb", "Bajo mín."],
        rows,
        [96, 58, 61, 66, 54, 62, 65],
        height=18.5,
    )
    d.paragraph(
        "Se usa 10x sobre la misma fracción de saldo como margen. Las liquidaciones son aproximadas. "
        "El escenario de 5 pb aumenta el deslizamiento. La última columna indica entradas teóricas de 10x "
        "que incumplirían los mínimos actuales.",
        size=8.7,
        space=3,
    )


def contracts(d, st):
    d.start(
        "Perpetuos  /  Lotes",
        "Qué entradas caben en contratos enteros",
        "La cantidad se redondea hacia abajo según el paso de cada contrato. Una compra o venta rechazada "
        "deja el par libre para la señal posterior. Cada política vuelve a calcular el saldo compartido.",
    )

    def book(p, lev, policy="tres_tramos", scope="cartera", rule="actual", period="completo", mode="ambos"):
        return st.one("contratos", mode, p, period, regla=rule, apalancamiento=lev, universo=scope, politica=policy)

    for lev in (1, 10):
        rows = []
        for plan in st.plans:
            x = book(plan, lev)
            y = book(plan, lev, "retener")
            rows.append(
                [
                    PROFILES[plan],
                    count(x["rechazo_entrada"]),
                    count(x["rechazo_tramos"]),
                    count(x["entradas"]),
                    money(x["neto"]),
                    money(book(plan, lev, rule="sin_rango")["neto"]),
                    count(y["entradas"]),
                    money(y["neto"]),
                ]
            )
        d.title(f"Ambos sentidos a {lev}x  /  Cesta de perpetuos, 2022-2026")
        d.table(
            ["Perfil", "Rech. E", "Rech. P", "Entr. T", "Neto T", "Sin rango T", "Entr. R", "Neto R"],
            rows,
            [95, 58, 56, 52, 54, 69, 53, 56],
            height=20,
            size=8.25,
        )
    d.paragraph(
        "T exige desde el inicio que quepan tres tramos vendibles. R retiene la cantidad de cada parcial que "
        "resulte demasiado pequeño hasta una salida posterior. Los rechazos se cuentan para T por cantidad o "
        "importe al entrar (E) y por parciales inviables (P). Se muestran importes netos en USDT.",
        size=8.9,
    )
    x = book(LIGHT, 1, scope="BTC")
    y = book(LIGHT, 10, scope="BTC")
    z = book(LIGHT, 10, "retener", "BTC")
    d.note(
        "BTC perpetuo  /  Light de 15 minutos",
        f"Con ambos sentidos y tres tramos, a 1x hubo {count(x['entradas'])} entradas. A 10x fueron "
        f"{count(y['entradas'])} con {money(y['neto'])} USDT netos. Al conservar parciales pequeños se llega a "
        f"{count(z['entradas'])} entradas con {money(z['neto'])} USDT. Mayor apalancamiento implica más "
        "exposición y riesgo.",
        accent=AMBER,
    )
    d.paragraph(
        "Son hipótesis de viabilidad. El bot de futuros puede requerir verificación manual ante reducciones "
        "sin confirmar. En una orden de reducción se aplica la cantidad mínima y se omite el mínimo nocional. "
        "Los límites de la consulta son actuales y pueden diferir de los históricos.",
        space=5,
    )


def linear_validation(d, st):
    d.start(
        "Perpetuos  /  Comprobación",
        "Contratos enteros en el año reservado",
        "Resultados de 2026 con el ADX original y la política que exige dos parciales y el cierre. La simulación "
        "comienza con la cuenta libre. Si no se alcanza el tamaño mínimo, el resultado puede ser cero.",
    )
    for lev in (1, 10):
        rows = []
        for plan in st.plans:
            vals = [
                st.one(
                    "contratos",
                    mode,
                    plan,
                    "prueba",
                    regla="actual",
                    apalancamiento=lev,
                    universo="cartera",
                    politica="tres_tramos",
                )
                for mode in FUTURES
            ]
            alt = st.one(
                "contratos",
                "ambos",
                plan,
                "prueba",
                regla="sin_rango",
                apalancamiento=lev,
                universo="cartera",
                politica="tres_tramos",
            )
            rows.append(
                [
                    PROFILES[plan],
                    *[v for x in vals for v in (count(x["entradas"]), money(x["neto"]))],
                    money(alt["neto"]),
                ]
            )
        d.title(f"Con {lev}x  /  Número de posiciones y resultado neto en USDT")
        d.table(
            ["Perfil", "N.º L", "Largos", "N.º C", "Cortos", "N.º A", "Ambos", "Sin rango¹"],
            rows,
            [96, 50, 59, 50, 59, 51, 59, 68],
            height=21,
        )
    d.paragraph(
        "¹ La última columna vuelve a simular ambos sentidos sin banda y conserva la pendiente. "
        "Los demás resultados exigen la banda en todas las temporalidades. En ambos sentidos una operación "
        "abierta puede bloquear otra del lado contrario.",
        size=8.9,
    )
    d.title("Qué revisar antes de considerar un contrato")
    d.paragraph(
        "El tamaño depende del saldo disponible, el precio y el paso del activo. Las cantidades admitidas pueden "
        "cambiar de un día al siguiente. Un filtro que impide casi todas las entradas reduce la muestra y puede "
        "ocultar tanto ganancias como pérdidas. El modelo no agrega posiciones para superar un mínimo."
    )
    d.note(
        "Alcance del escenario de 10x",
        "Se mantiene el 1 % del saldo realizado como referencia de margen. El apalancamiento multiplica la "
        "exposición nominal. Los objetivos y el seguimiento se siguen calculando sobre el cambio de precio. "
        "La liquidación y los costes efectivos dependen también del tipo y estado de la cuenta.",
        accent=AMBER,
    )


def quality(d, st):
    d.start(
        "Verificación  /  Datos",
        "Qué se pudo contrastar con Bybit",
        "Se cotejaron las velas históricas de negociación, los minutos de ejecución, los precios de marca y las "
        "tasas de financiación. Se conservaron las huellas SHA-256 de las series utilizadas.",
    )
    audit = st.audits[False]
    spot10 = st.audits[True]
    data = st.sources
    prices = [r for r in data if r["serie"] not in ("funding", "mark1m", "mark1h")]
    d.metrics(
        [
            ("Velas de negociación", count(sum(r["raw"] for r in prices)), "Nativas con calentamiento"),
            ("Cotejadas con el bot", count(audit["indicadores"]), "Entradas y confirmaciones"),
            (
                "Tasas de financiación",
                count(sum(r["used"] for r in data if r["serie"] == "funding")),
                "Con precio de marca",
            ),
        ]
    )
    d.title("Cruce entre velas nativas y minutos por serie")
    rows = []
    for tf in ("1m", "15m", "1h", "4h", "12h", "1d", "1w", "mark1m", "mark1h", "funding"):
        g = [r for r in data if r["serie"] == tf]
        rows.append(
            [
                {"mark1m": "Marca 1 min", "mark1h": "Marca 1 h", "funding": "Financiación"}.get(tf, tf),
                count(len(g)),
                *[count(sum(r[k] for r in g)) for k in ("raw", "used", "compared", "mismatch", "repaired")],
            ]
        )
    d.table(
        ["Intervalo", "Series", "Originales", "Usadas", "Cotejadas", "Difieren", "Recup."],
        rows,
        [82, 46, 74, 74, 72, 57, 51],
        height=19.5,
    )
    d.paragraph(
        "Se reconstruye una vela superior ausente solo con todos sus minutos observados, en orden. "
        "Si existe una vela nativa se mantiene. Originales incluye calentamiento. En financiación se excluyen "
        "pagos previos al inicio de negociación que carezcan de marca disponible.",
        size=8.8,
    )
    if audit.get("minutos_ausentes"):
        d.paragraph(
            f"Faltan {audit['minutos_ausentes']} minutos en BNB spot el 24 de marzo de 2022. El volumen del "
            "cuarto de hora coincide con el de los minutos observados. No se imputaron precios. "
            f"{count(audit['variantes_sin_precio'])} rangos exploratorios de Pruebas omitieron una compra. "
            "Ninguna posición se cerró por la interrupción.",
            size=8.8,
        )
    d.note(
        "Control del precio de marca",
        f"Se revisaron {audit.get('marcas_revisadas', 0)} aperturas de marca fuera de rango con el cierre anterior "
        "y los intervalos de 3, 5 y 60 minutos. Cuando se repetía el error se exigió además confirmación en "
        "15 y 30 minutos. Al incluir la apertura en el rango, "
        f"{audit.get('cambios_liquidacion', 0)} recorridos cambiaron el resultado del umbral de liquidación.",
    )
    d.title("Conciliación de saldos y de señales")
    d.paragraph(
        f"Se revisaron {count(audit['libros'] + spot10['libros'] + audit['libros_lotes'])} libros de posiciones, "
        f"con {count(audit['filas_operaciones'] + spot10['filas_operaciones'] + audit['operaciones_lotes'])} filas "
        "entre escenarios repetidos. Se reconstruyeron cantidades, comisiones, financiación, orden temporal y "
        "valor de abiertas y cerradas. Las señales comprobadas contra StrategyRT coinciden vela a vela. "
        f"El selector de la aplicación verificó la hora y el sentido de {count(audit.get('entradas_contrastadas', 0))} "
        "entradas con los dos criterios de confirmación."
    )
    d.paragraph(
        "Las repeticiones entre escenarios no son observaciones independientes. Una coincidencia de señales "
        "no garantiza que una operación en vivo reciba el mismo precio.",
        size=8.7,
        space=2,
    )


def intraminute(d, st):
    d.start(
        "Verificación  /  Ejecución",
        "Qué cambia al mirar transacciones reales",
        "Se utilizaron operaciones públicas de BTC, ETH y SOL, spot y perpetuos, en siete fechas de 2023 a 2026. "
        "Se comparó una hora de gestión de posición a partir de cada entrada de control.",
    )
    days = read(st.root / "validacion_ticks.parquet")
    tests = read(st.root / "validacion_gestor.parquet")
    paths = read(st.root / "recorridos.parquet")
    n = sum(r["no_planas"] for r in days)
    hit = sum(r["orden_acertado"] for r in days)
    d.metrics(
        [
            ("Transacciones", count(sum(r["ticks"] for r in days)), f"{len(days)} archivos diarios"),
            ("Ventanas de control", count(len(tests)), "Pueden solaparse"),
            ("Orden de extremos", pct(hit / n, 2), f"{count(n)} minutos con rango"),
        ]
    )
    rows = []
    for j, title in enumerate(["Por color de vela", "Adverso primero", "Favorable primero", "Apertura y cierre"]):
        g = [r for r in paths if r["recorrido"] == j]
        diffs = np.array([r["diferencia_pb"] for r in g])
        z = sum(r["resultado_distinto"] for r in g)
        rows.append(
            [
                title,
                *[count(sum(r[k] for r in g)) for k in ("tp1_distinto", "tp2_distinto", "cierre_distinto")],
                count(z),
                pct(z / len(g), 2),
                money(diffs.mean(), 2),
                number(np.mean(abs(diffs)), 2),
            ]
        )
    d.title("Diferencias respecto de la secuencia observada")
    d.table(
        ["Ruta intraminuto", "TP1", "TP2", "Cierre", "Alguno", "% dif.", "Sesgo¹", "Abs.¹"],
        rows,
        [119, 41, 43, 51, 55, 60, 54, 48],
        height=22,
        highlight=(0,),
    )
    d.paragraph(
        "Se cuenta cada ventana con distinto estado de TP1, TP2 o tipo de salida. Una ventana puede diferir en "
        "más de un estado. ¹ Diferencias medias y absolutas del neto en puntos básicos del nominal. El signo "
        "positivo indica que la vela produjo un resultado más alto.",
        size=8.8,
    )
    compare = sum(r["comparables"] for r in days)
    bad = sum(r["ohlc_distintos"] for r in days)
    d.note(
        "Qué valida la muestra",
        f"De {count(compare)} minutos comparables, {count(bad)} tuvieron al menos un precio distinto entre el archivo "
        "de operaciones y las velas de la API. Se excluyeron ventanas con minutos sin operaciones. La muestra sirve "
        "para estimar el error de ejecución y no se utiliza para elegir una estrategia.",
    )
    d.title("Control independiente con el gestor del bot")
    d.paragraph(
        f"Se reprodujeron las {count(len(tests))} ventanas con el gestor de posiciones del proyecto, "
        "transacción a transacción y con 100 USDT nominales para permitir los parciales. Coincidieron "
        "los precios de los objetivos y el tipo de salida. La diferencia de neto no superó el redondeo de "
        "seis decimales de los comprobantes."
    )
    d.paragraph(
        "Las entradas se fijaron cada 15 minutos donde había una hora completa. El control opera al precio "
        "de la primera negociación con deslizamiento supuesto. No reproduce latencia real, libro de órdenes, "
        "interrupciones del WebSocket, colas ni llenados parciales.",
        space=3,
    )


def rules(d, st):
    d.start(
        "Método  /  Reproducción",
        "Reglas exactas que se simularon",
        "Se procesa cada par desde el 1 de enero de 2022 o su alta posterior. Los indicadores usan hasta "
        "200 velas previas. Antes de operar se requieren 55 cierres por intervalo.",
    )
    d.title("1   Condiciones de entrada y confirmación")
    d.paragraph(
        "Compra con cierre mayor que EMA10 y EMA10 mayor que EMA55. Venta con el orden inverso. En compras "
        "se exige verde claro con ADX ascendente o rojo oscuro con ADX descendente. En ventas se exige rojo "
        "claro con ADX ascendente o verde oscuro con ADX descendente. Las tres últimas lecturas se comparan "
        "sin redondear. El nivel debe ser mayor que 23 y como máximo 34."
    )
    d.paragraph(
        "En la entrada, tras rojo oscuro se bloquea la vía del verde claro desde el sexto consecutivo. "
        "Tras verde oscuro se aplica lo mismo al rojo claro. El contador estricto no se exige para confirmar. "
        "El régimen de mercado es descriptivo. Una reentrada del mismo lado requiere que la vela haya "
        "tocado de nuevo la EMA55."
    )
    d.title("2   Reloj de órdenes y salidas")
    d.paragraph(
        "Las series superiores se alinean por el último cierre disponible, admitiendo cierres simultáneos. "
        "Se entra a la apertura del minuto siguiente a la vela de señal. Se visita primero el mínimo si la "
        "vela cierra al alza o plana, y primero el máximo si cae. En un salto se utiliza la primera apertura "
        "disponible. Dentro de la vela se imputa el precio de cruce."
    )
    d.paragraph(
        "TP1 vende el 60 % al avanzar un 0,30 %. TP2 vende otro 20 % del tamaño original al avanzar un "
        "0,50 %. El seguimiento conserva una distancia del 0,30 % y un avance mínimo del 0,20 % tras TP1. "
        "En spot el seguimiento y el cierre por giro esperan al primer objetivo, incluso si no se puede "
        "realizar la venta parcial."
    )
    d.paragraph(
        "En futuros el stop inicial se fija al 1 % de la EMA55, con al menos un 0,05 % de distancia del precio "
        "de entrada. Antes de TP1 también se permite la salida por giro. La liquidación se aproxima con marca, "
        "margen aislado y primer nivel de mantenimiento. Si coinciden liquidación y stop dentro del minuto se "
        "prioriza la liquidación y se usa el precio estimado de quiebra."
    )
    d.title("3   Contabilidad y alcance")
    d.paragraph(
        "Se aplica 0,10 % en spot y 0,06 % en contratos por lado, con 0,02 % de deslizamiento adverso por "
        "ejecución. La financiación usa la tasa publicada, la apertura de la marca en el minuto de pago y la "
        "cantidad aún abierta. Se excluyen pagos en el instante exacto de entrada y se incluyen al salir."
    )
    d.note(
        "Límites de la simulación",
        "La lista actual de pares introduce sesgo de supervivencia. No se conocen todas las revisiones históricas "
        "de lotes y tarifas. El capital se valora a diario, por lo que la peor caída intradía podría ser mayor. "
        "Los resultados no incluyen costes de infraestructura ni impuestos.",
        accent=AMBER,
    )


def sources(d, st):
    d.start(
        "Referencias  /  Lectura",
        "Cómo comprobar los resultados",
        "El comparador adjunto permite revisar cada perfil y el archivo de datos contiene las operaciones "
        "principales, los saldos diarios y los controles de integridad. Los enlaces siguientes llevan a Bybit.",
    )
    d.title("Datos de mercado y ejecución")
    root = "https://bybit-exchange.github.io/docs/v5/market/"
    for name, url in [
        ("01   Velas de negociación de Bybit V5", root + "kline"),
        ("02   Precios de marca para contratos", root + "mark-kline"),
        ("03   Tasas históricas de financiación", root + "history-fund-rate"),
        ("04   Archivo diario de operaciones públicas", "https://public.bybit.com/"),
        ("05   Filtros de instrumento y pasos de cantidad", root + "instrument"),
        ("06   Límites de riesgo y margen de mantenimiento", root + "risk-limit"),
        (
            "07   Órdenes de mercado, unidad de compra y reducción",
            "https://bybit-exchange.github.io/docs/v5/order/create-order",
        ),
    ]:
        d.link(name, url)
    d.title("Reglas de negociación")
    root = "https://www.bybit.com/en/help-center/article/"
    for name, path in [
        ("08   Estructura de comisiones", "Trading-Fee-Structure"),
        ("09   Cálculo de la financiación", "Funding-fee-calculation"),
        ("10   Reglas y mínimos de los contratos de futuros", "Futures-Trading-Rules"),
        ("11   Proceso de liquidación de margen", "UTA-Trading-Rules-Liquidation-Process"),
    ]:
        d.link(name, root + path)
    d.title("Dónde está cada comprobación")
    d.paragraph(
        "El protocolo describe qué se fijó antes de calcular los resultados y qué se añadió al encontrar "
        "problemas de tamaño. El archivo README del estudio incluye los comandos de reproducción y explica "
        "cada tabla. Los importes se expresan en USDT y las tasas de los datos en fracciones."
    )
    d.paragraph(
        "En el paquete, informe/spot10 contiene la versión actual de spot. La carpeta informe contiene "
        "el spot fraccionario original y los perpetuos. La tabla contratos.parquet recoge los lotes enteros. "
        "La tabla incertidumbre_conjunta.parquet reúne los contrastes de las 24 combinaciones vigentes."
    )
    d.note(
        "Qué comprobar antes de dar por buena una mejora",
        "Una mejora debe sobrevivir a costes realistas, posiciones pendientes y tamaños que se puedan ejecutar. "
        "Una regla elegida después de inspeccionar los resultados exige una nueva prueba temporal. Se puede "
        "seguir registrando señales con precios públicos y las órdenes desactivadas.",
    )


PAGES = (
    cover,
    profile_results,
    btc,
    waiting,
    costs,
    filters,
    variants,
    matrix,
    selection,
    evidence,
    contributions,
    calendar,
    starts,
    benchmarks,
    stress,
    futures,
    futures_adx,
    contracts,
    linear_validation,
    quality,
    intraminute,
    rules,
    sources,
)


def generate(src, dest):
    with Study(src) as st:
        if st.symbols != list(SYMBOLS) or not st.audits[False].get("transacciones"):
            raise ValueError("Se necesita el conjunto completo de resultados auditados")
        d = Document(dest)
        for page in PAGES:
            page(d, st)
        d.save()
    print(dest, dest.stat().st_size, "bytes")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=REPORT)
    parser.add_argument("--dest", type=Path, default=PDF)
    args = parser.parse_args()
    generate(args.out, args.dest)


if __name__ == "__main__":
    main()
