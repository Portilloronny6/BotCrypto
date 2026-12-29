"""Crea un paquete local de resultados con una lista explícita de archivos y validación de integridad."""

import argparse
import hashlib
import json
import os
import zipfile
from pathlib import Path

from .spec import DATA, REPORT
from .study import OUT

TABLES = """atribucion calendario datos duraciones embudo exclusiones extremos filtros horizontes incertidumbre
minimos progresivo rangos referencias regimen resumen retorno_posterior tramos""".split()
METADATA = (
    "auditoria.json",
    "ejecucion.json",
    "remuestreo.json",
    "seleccion.json",
    "referencias.npz",
    "control_huecos.json",
    "inicios.parquet",
)
CONTROLS = """validacion_indicadores.json validacion_gestor.parquet validacion_ticks.parquet recorridos.parquet
control_marcas.json contratos.npz contratos.parquet lotes.json incertidumbre_conjunta.parquet""".split()

GUIDE = """BotCrypto | Resultados de Bybit | UTC

Abre primero README.md y PROTOCOLO.md para consultar la metodología y los campos.
Las cifras financieras están en USDT, con 1.000 USDT iniciales por cada simulación.
Los retornos y las caídas son fracciones. Un valor de 0,01 representa el 1 %.

La carpeta informe/spot10 contiene las carteras spot con entrada mínima de 10 USDT.
En informe se incluyen el spot de fracciones ideales y los perpetuos. La tabla
contratos.parquet vuelve a simular las entradas con pasos enteros. Las tablas de
operaciones conservan las posiciones abiertas a la fecha de corte. Cada fila es
un episodio en un escenario. No sumes episodios de escenarios o perfiles distintos.

El contraste principal está en informe/incertidumbre_conjunta.parquet. Selecciona
periodo=prueba, contraste=rango y bloque=14. Un delta positivo favorece quitar
solo los límites del ADX, manteniendo su pendiente. El año 2026 reservado comienza
sin posiciones anteriores. La cartera continua sí conserva esas posiciones.

Los archivos de referencia de precios se identifican por sus huellas en datos.parquet.
Los históricos completos se guardan por separado. instrumentos/ contiene la consulta
pública de filtros y riesgos de mercado. El archivo SHA256SUMS permite comprobar
el contenido descomprimido con shasum -a 256 -c SHA256SUMS.

Los resultados son simulados. Tanto la selección de activos como los límites de los
instrumentos corresponden al momento del estudio. Una orden real podría ejecutarse
parcialmente, ser rechazada o tener otro coste.
"""


def files(source):
    here = Path(__file__).parent
    for book in ("README.md", "PROTOCOLO.md"):
        yield book, here / book
    for name in ("instruments-spot.json", "instruments-linear.json", "risk-linear.json"):
        yield "instrumentos/" + name, DATA / name
    for branch in (source, source / "spot10"):
        prefix = "informe/" if branch == source else "informe/spot10/"
        meta = metadata(branch)
        for name in METADATA:
            yield prefix + name, branch / name
        for table in TABLES:
            name = table + ".parquet"
            yield prefix + name, branch / name
        for market in meta["mercados"]:
            for plan in meta["planes"]:
                for phase in ("formacion", "evaluacion"):
                    for filename in ("resumen.parquet", "pares.parquet", "curvas.npz"):
                        name = f"detalle/{market}-{plan}-{phase}/{filename}"
                        yield prefix + name, branch / name
        for path in sorted((branch / "operaciones").glob("*.parquet")):
            yield prefix + "operaciones/" + path.name, path
    for name in CONTROLS:
        yield "informe/" + name, source / name
    cfg = metadata(source)
    for market in cfg["mercados"]:
        for symbol in cfg["simbolos"]:
            name = f"validacion_perfiles/{market}-{symbol}.json"
            yield "informe/" + name, source / name
    for path in sorted((source / "operaciones_lotes").glob("*.parquet")):
        yield "informe/operaciones_lotes/" + path.name, path


def metadata(root):
    return json.loads((root / "ejecucion.json").read_text())


def manifest_line(digest, name):
    return f"{digest}  {name}\n"


def verify(path):
    """Verificar los bytes que leerá quien extraiga el ZIP, incluido el CRC por archivo."""
    with zipfile.ZipFile(path, "r") as z:
        rows = [s.split("  ", 1) for s in z.read("SHA256SUMS").decode().splitlines()]
        names = {name for _, name in rows}
        if (
            names | {"SHA256SUMS"} != set(z.namelist())
            or len(names) != len(z.namelist()) - 1
            or len(names) != len(rows)
        ):
            raise ValueError("El índice de archivos no concilia con el ZIP")
        for digest, name in rows:
            with z.open(name) as f:
                if hashlib.file_digest(f, "sha256").hexdigest() != digest:
                    raise ValueError(f"No se pudo validar {name}")
    return len(rows)


def export(source, dest):
    audit = json.loads((source / "auditoria.json").read_text())
    policy = json.loads((source / "spot10" / "auditoria.json").read_text())
    if not audit.get("transacciones") or not audit.get("indicadores") or not audit.get("libros_lotes"):
        raise ValueError("Se requiere la auditoría completa de Bybit antes de empaquetar")
    material = list(files(source))
    for key, n in [
        ("informe/operaciones/", audit["libros"]),
        ("informe/spot10/operaciones/", policy["libros"]),
        ("informe/operaciones_lotes/", audit["libros_lotes"]),
    ]:
        if sum(name.startswith(key) for name, _ in material) != n:
            raise ValueError("Los libros han cambiado desde la auditoría")
    for name, path in material:
        if not path.is_file() or path.is_symlink() or ".." in Path(name).parts or name.startswith("/"):
            raise ValueError(f"Archivo no disponible o ruta inválida en {name}")
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".partial")
    entries = [manifest_line(hashlib.sha256(GUIDE.encode()).hexdigest(), "LEEME.txt")]
    with zipfile.ZipFile(tmp, "w", allowZip64=True) as z:
        z.writestr("LEEME.txt", GUIDE.encode(), compress_type=zipfile.ZIP_DEFLATED)
        for name, path in material:
            with path.open("rb") as f:
                entries.append(manifest_line(hashlib.file_digest(f, "sha256").hexdigest(), name))
            # Parquet y NPZ ya se comprimieron durante el análisis.
            method = zipfile.ZIP_DEFLATED if path.suffix in (".md", ".json") else zipfile.ZIP_STORED
            z.write(path, name, compress_type=method)
        z.writestr("SHA256SUMS", "".join(entries).encode(), compress_type=zipfile.ZIP_DEFLATED)
    count = verify(tmp)
    os.replace(tmp, dest)
    print(dest, count, "archivos verificados", dest.stat().st_size, "bytes", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=REPORT)
    parser.add_argument("--dest", type=Path, default=OUT / "Datos-Bybit.zip")
    args = parser.parse_args()
    export(args.out, args.dest)


if __name__ == "__main__":
    main()
