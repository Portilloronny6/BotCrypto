"""Comprobar el inventario del paquete sin abrir la caché real del estudio."""

import hashlib
import json
import zipfile

import pytest

from backtest import exports


def test_manifest_covers_all_files_and_their_contents(tmp_path):
    dest = tmp_path / "paquete.zip"
    payload = b"recuento,valor\n1,20\n"
    row = exports.manifest_line(hashlib.sha256(payload).hexdigest(), "tabla.csv")
    for data, manifest, stray in [
        (payload, row, False),
        (payload, row + row, False),
        (payload, row, True),
        (b"datos alterados", row, False),
        (payload, row.replace("tabla", "otra"), False),
    ]:
        with zipfile.ZipFile(dest, "w") as archive:
            archive.writestr("tabla.csv", data)
            archive.writestr("SHA256SUMS", manifest)
            if stray:
                archive.writestr("extra.txt", "fuera del inventario")
        if manifest == row and data == payload and not stray:
            assert exports.verify(dest) == 1
        else:
            with pytest.raises(ValueError):
                exports.verify(dest)


def test_export_whitelists_results_and_keeps_previous_package_on_failure(tmp_path, monkeypatch):
    source = tmp_path / "informe"
    public = tmp_path / "bybit"
    monkeypatch.setattr(exports, "DATA", public)
    dest = tmp_path / "entrega" / "resultados.zip"
    cfg = {"mercados": ["spot"], "planes": ["Light-15m"], "simbolos": ["BTCUSDT"]}
    audit = {"libros": 1, "libros_lotes": 1, "indicadores": 1, "transacciones": 1}
    for root in (source, source / "spot10"):
        (root / "operaciones").mkdir(parents=True)
        (root / "operaciones" / "libro.parquet").touch()
        (root / "ejecucion.json").write_text(json.dumps(cfg))
        (root / "auditoria.json").write_text(json.dumps(audit))
        (root / ".env").write_text("NO_INCLUIR")
    (source / "operaciones_lotes").mkdir()
    (source / "operaciones_lotes" / "lotes.parquet").touch()
    for _, path in exports.files(source):
        if tmp_path in path.parents and not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"tabla")
    (public / "otro.json").write_text("NO_INCLUIR")
    exports.export(source, dest)
    old = dest.read_bytes()
    with zipfile.ZipFile(dest) as z:
        assert "informe/spot10/operaciones/libro.parquet" in z.namelist()
        assert all(b"NO_INCLUIR" not in z.read(name) for name in z.namelist())
    (source / "operaciones" / "extra.parquet").touch()
    with pytest.raises(ValueError, match="libros"):
        exports.export(source, dest)
    assert dest.read_bytes() == old
    (source / "auditoria.json").write_text("{}")
    with pytest.raises(ValueError, match="auditoría"):
        exports.export(source, dest)
