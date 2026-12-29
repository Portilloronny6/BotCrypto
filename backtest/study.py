"""Interfaz común de lectura del informe. Los números siempre proceden de los libros conciliados."""

import json
from collections import defaultdict
from contextlib import ExitStack
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq

from .build import KEY
from .inference import read
from .spec import FEES, MAIN, PLANS, REPORT, ROOT

OUT = ROOT / "output/backtest"
PDF = ROOT / "output/pdf" / "BotCrypto-Bybit.pdf"
SPOT = "spot"
OLD = "anterior"
MODES = {
    SPOT: ("spot", "BUY", "Spot · 10 USDT"),
    "largos": ("linear", "BUY", "Perpetuos · compras"),
    "cortos": ("linear", "SELL", "Perpetuos · ventas"),
    "ambos": ("linear", "BOTH", "Perpetuos · ambos"),
    OLD: ("spot", "BUY", "Spot · parciales ideales"),
}
PROFILES = {
    k: k.replace("-", " ")
    .replace("15m", "15 min")
    .replace("1m", "1 min")
    .replace("1h", "1 h")
    .replace("4h", "4 h")
    .replace("1d", "1 día")
    for k in PLANS
}
RULE_LABEL = {
    "actual": "Actual",
    "sin_rango": "Sin rango",
    "sin_techo": "Sin máximo",
    "sin_piso": "Sin mínimo",
    "solo_entrada": "Rango solo en entrada",
    "solo_confirmacion": "Rango solo en confirmaciones",
    "sin_pendiente": "Sin pendiente",
    "sin_adx": "Sin ADX",
}
SCENARIOS = {
    "base": "Modelo base",
    "desl_0": "Sin deslizamiento",
    "desl_5": "Deslizamiento de 5 pb",
    "desl_10": "Deslizamiento de 10 pb",
    "adverso_primero": "Extremo adverso primero",
    "favorable_primero": "Extremo favorable primero",
    "solo_cierres": "Apertura y cierre de minuto",
    "retraso_1m": "Un minuto de retraso",
    "esperar_volumen": "Primer minuto con volumen",
    "confirmacion_previa": "Confirmación anterior",
    "historia_200": "Exigir 200 velas",
    "proteccion_previa": "Stop y giro antes de TP1",
    "solo_stop_previo": "Solo stop antes de TP1",
    "solo_giro_previo": "Solo giro antes de TP1",
    "venta_unica": "Una venta al cierre",
    "venta_unica_protegida": "Venta única con protección",
    "sin_friccion": "Sin costes ni financiación",
    "sin_comision": "Sin comisión",
    "comision_doble": "Doble comisión",
    "sin_funding": "Sin financiación",
    "taker_5.5pb": "Comisión de 5,5 pb",
    "futuros_10x": "Futuros 10x",
    "futuros_10x_5pb": "Futuros 10x y 5 pb",
}
PERIOD_LABEL = {
    "completo": "2022-2026",
    "prueba": "2026 reservado",
    "validacion": "2025",
    "desarrollo": "2022-2024",
    "2022": "2022",
    "2023": "2023",
    "2024": "2024",
    "comun": "2023-2026",
}
BENCH_LABEL = {
    "efectivo": "Efectivo",
    "btc_1": "BTC · 1 %",
    "btc_100": "BTC · 100 %",
    "cesta_1": "Cesta · 1 % por par",
    "cesta_100": "Cesta · 100 %",
    "cuatro_1": "4 pares · 1 % por par",
    "cuatro_100": "4 pares · 100 %",
}
CORE = ("completo", "prueba")


def label(rule):
    if rule in RULE_LABEL:
        return RULE_LABEL[rule]
    if not rule:
        return "Sin candidato"
    lo, hi = rule[1:].split("_")
    return f"{lo if lo != '0' else 'sin mín.'} / {hi if hi != '100' else 'sin máx.'}"


def wanted(row):
    return row["escenario"] == "base" and row["regla"] in KEY and row["periodo"] in CORE


def variant(row, revised):
    if row["mercado"] == "spot":
        return SPOT if revised else OLD
    return {"BUY": "largos", "SELL": "cortos", "BOTH": "ambos"}[row["modo"]]


class Study:
    def __init__(self, out=REPORT):
        self.root = Path(out)
        self.files = ExitStack()
        self.packs = {}
        cfg = json.loads((self.root / "ejecucion.json").read_text())
        self.symbols = cfg["simbolos"]
        self.plans = cfg["planes"]
        self.groups = [k for k, (market, _, _) in MODES.items() if market in cfg["mercados"]]
        self.data = {}
        self.tables = defaultdict(list)
        self.selection = {}
        self.benchmarks = {(r["periodo"], r["referencia"]): r for r in read(self.root / "referencias.parquet")}
        self.sources = read(self.root / "datos.parquet")
        self.audits = {}
        joint = self.root / "incertidumbre_conjunta.parquet"
        if joint.is_file():
            for r in read(joint):
                self.tables["incertidumbre", variant(r, True), r["plan"], r["periodo"]].append(r)
        if (self.root / "contratos.parquet").is_file():
            for r in read(self.root / "contratos.parquet"):
                self.tables["contratos", variant(r, False), r["plan"], r["periodo"]].append(r)
        self.replicates = json.loads((self.root / "remuestreo.json").read_text())["repeticiones"]
        for revised, base in [(False, self.root), (True, self.root / "spot10")]:
            meta = json.loads((base / "ejecucion.json").read_text())
            if meta["minimo_spot"] != revised or meta["simbolos"] != self.symbols or meta["planes"] != self.plans:
                raise ValueError(f"Resultados incompatibles en {base}")
            self.audits[revised] = json.loads((base / "auditoria.json").read_text())
            for row in read(base / "resumen.parquet"):
                sig = (
                    variant(row, revised),
                    row["plan"],
                    row["periodo"],
                    row["regla"],
                    row["escenario"],
                    row["universo"],
                )
                self.data[sig] = row
            for row in json.loads((base / "seleccion.json").read_text()):
                self.selection[variant(row, revised), row["plan"]] = row
            if (base / "inicios.parquet").is_file():
                for r in read(base / "inicios.parquet"):
                    self.tables["inicios", variant(r, revised), r["plan"], ""].append(r)
            for name in (
                "embudo",
                "atribucion",
                "regimen",
                "incertidumbre",
                "rangos",
                "progresivo",
                "extremos",
                "tramos",
                "minimos",
                "exclusiones",
                "duraciones",
                "calendario",
                "retorno_posterior",
            ):
                for r in read(base / (name + ".parquet")):
                    if name == "incertidumbre" and joint.is_file() and variant(r, revised) != OLD:
                        continue
                    self.tables[name, variant(r, revised), r["plan"], r.get("periodo", "")].append(r)
            for m in meta["mercados"]:
                for plan in self.plans:
                    name = base / "detalle" / f"{m}-{plan}-evaluacion" / "pares.parquet"
                    for r in pq.read_table(
                        name,
                        filters=[("escenario", "=", "base"), ("regla", "in", list(KEY)), ("periodo", "in", list(CORE))],
                    ).to_pylist():
                        self.tables["pares", variant(r, revised), plan, r["periodo"]].append(r)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.files.close()

    def base(self, mode):
        return self.root / "spot10" if mode == SPOT else self.root

    def result(self, mode, plan, period="completo", rule="actual", case="base", scope="cartera"):
        return self.data[mode, plan, period, rule, case, scope]

    def rows(self, name, mode, plan, period="", **conds):
        return [r for r in self.tables[name, mode, plan, period] if all(r.get(k) == v for k, v in conds.items())]

    def one(self, name, mode, plan, period="", **conds):
        (row,) = self.rows(name, mode, plan, period, **conds)
        return row

    def pack(self, name):
        if name not in self.packs:
            self.packs[name] = self.files.enter_context(np.load(name, allow_pickle=False))
        return self.packs[name]

    def curve(self, mode, plan, period="completo", rule="actual", suffix="", scenario="base"):
        m, d, _ = MODES[mode]
        phase = "formacion" if period in ("desarrollo", "validacion") else "evaluacion"
        path = self.base(mode) / "detalle" / f"{m}-{plan}-{phase}" / "curvas.npz"
        key = f"{period}|{d}|{rule}|{scenario}" + ("|" + suffix if suffix else "")
        return self.pack(path)[key]

    def benchmark(self, period, name):
        return self.pack(self.root / "referencias.npz")[period + "|" + name]

    def ledger(self, mode, plan, period="completo", rule="actual", scenario="base"):
        m, d, _ = MODES[mode]
        return pq.read_table(self.base(mode) / "operaciones" / f"{m}-{d}-{plan}-{period}-{scenario}-{rule}.parquet")

    def small_holdings(self, plan, period="completo", rule="actual"):
        """Valor neto atribuido a unidades que no alcanzaban el mínimo de venta al corte."""
        expected = self.result(SPOT, plan, period, rule)["abiertas_bajo_minimo"]
        path = self.base(SPOT) / "operaciones" / f"spot-BUY-{plan}-{period}-base-{rule}.parquet"
        rows = pq.read_table(
            path,
            columns=["par", "cantidad", "fraccion_final", "precio_final", "motivo"],
            filters=[("abierta_bajo_minimo", "=", True)],
        ).to_pylist()
        if len(rows) != expected or any(r["motivo"] != "abierta" for r in rows):
            raise ValueError(f"Incoherencia en las posiciones pequeñas de {plan} {period} {rule}")
        return {r["par"]: r["cantidad"] * r["fraccion_final"] * r["precio_final"] * (1 - FEES["spot"]) for r in rows}

    def labels(self, mode, plan, period):
        chosen = self.selection[mode, plan]["congelado"]
        rules = list(MAIN)
        if chosen not in rules and (mode, plan, period, chosen, "base", "cartera") in self.data:
            rules.append(chosen)
        return rules
