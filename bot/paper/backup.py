"""Copia lógica coherente de la simulación. El destino de restauración debe ser una base vacía."""

import argparse
import hashlib
import json
import os
import shutil
import tempfile
from contextlib import closing
from datetime import UTC, date, datetime
from typing import BinaryIO
from zipfile import ZIP_DEFLATED, ZipFile

import psycopg
from psycopg import sql

from bot.paper.database import SCHEMA

TABLES = ("paper_session", "paper_events", "paper_equity", "paper_reports", "paper_incidents", "paper_health")
SEQUENCES = ("paper_events", "paper_equity")
PREFIX = "botcrypto/v1"


def create_archive(dsn: str, stream: BinaryIO) -> None:
    """COPY guarda solo datos de tablas conocidas, sin usuarios, permisos ni sentencias ejecutables."""
    with psycopg.connect(dsn, connect_timeout=10, options="-c timezone=UTC -c statement_timeout=120000") as conn:
        with conn.cursor() as cur, ZipFile(stream, "w", ZIP_DEFLATED, compresslevel=5) as archive:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            row = cur.execute("SELECT revision FROM paper_session WHERE id=1").fetchone()
            if not row:
                raise ValueError("No hay sesión para respaldar")
            manifest = {"version": 1, "revision": row[0], "created_at": datetime.now(UTC).isoformat()}
            archive.writestr("manifest.json", json.dumps(manifest))
            for table in TABLES:
                statement = sql.SQL("COPY {} TO STDOUT").format(sql.Identifier(table))
                with archive.open(f"{table}.copy", "w") as out, cur.copy(statement) as data:
                    for part in data:
                        out.write(part)
    stream.seek(0)


def verify_archive(stream: BinaryIO) -> dict:
    stream.seek(0)
    with ZipFile(stream) as archive:
        manifest = json.loads(archive.read("manifest.json"))
        if manifest["version"] != 1 or archive.testzip() is not None:
            raise ValueError("Copia incompatible o dañada")
        for table in TABLES:
            archive.getinfo(f"{table}.copy")
        if not archive.getinfo("paper_session.copy").file_size:
            raise ValueError("Falta la cartera en la copia")
        return manifest


def restore_archive(target_dsn: str, stream: BinaryIO) -> int:
    """Restaura todo o nada. Nunca borra, sustituye ni fusiona una sesión existente."""
    manifest = verify_archive(stream)
    stream.seek(0)
    with psycopg.connect(target_dsn, connect_timeout=10) as conn, conn.cursor() as cur, ZipFile(stream) as archive:
        if cur.execute("SELECT 1 FROM pg_tables WHERE schemaname=current_schema() LIMIT 1").fetchone():
            raise ValueError("Se requiere una base de destino vacía")
        cur.execute(SCHEMA)
        for table in TABLES:
            with (
                archive.open(f"{table}.copy") as src,
                cur.copy(sql.SQL("COPY {} FROM STDIN").format(sql.Identifier(table))) as data,
            ):
                while block := src.read(65536):
                    data.write(block)
        for table in SEQUENCES:
            cur.execute(
                sql.SQL("SELECT setval(pg_get_serial_sequence(%s,'seq'),coalesce(max(seq),0)+1,false) FROM {}").format(
                    sql.Identifier(table)
                ),
                (table,),
            )
        row = cur.execute("SELECT revision FROM paper_session WHERE id=1").fetchone()
        if not row or row[0] != manifest["revision"]:
            raise ValueError("La revisión de la copia no coincide")
    return manifest["revision"]


def bucket_client():
    import boto3
    from botocore.config import Config

    endpoint = os.environ["PAPER_BACKUP_ENDPOINT"]
    if not endpoint.startswith("https://"):
        raise ValueError("El almacenamiento debe utilizar HTTPS")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name=os.getenv("PAPER_BACKUP_REGION", "auto"),
        aws_access_key_id=os.environ["PAPER_BACKUP_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["PAPER_BACKUP_SECRET_ACCESS_KEY"],
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=8,
            read_timeout=45,
            retries={"total_max_attempts": 3},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )


def key(day: date, revision: int = 0) -> str:
    suffix = f"-r{revision:020d}" if revision else ""
    return f"{PREFIX}/{day.isoformat()}{suffix}.zip"


def checksum(stream: BinaryIO) -> str:
    digest = hashlib.sha256()
    stream.seek(0)
    while block := stream.read(65536):
        digest.update(block)
    return digest.hexdigest()


def download(client, bucket: str, day: date, stream: BinaryIO) -> dict:
    # Una corrección del saldo inicial conserva la copia anterior con su nombre original.
    prefix = f"{PREFIX}/{day.isoformat()}-r"
    extra = client.list_objects_v2(Bucket=bucket, Prefix=prefix)
    latest = max((item["Key"] for item in extra.get("Contents", []) if item["Key"].endswith(".zip")), default=key(day))
    response = client.get_object(Bucket=bucket, Key=latest)
    with closing(response["Body"]) as src:
        shutil.copyfileobj(src, stream, length=65536)
    actual = checksum(stream)
    if actual != response["Metadata"]["sha256"]:
        raise ValueError("Falló la verificación de la copia descargada")
    return verify_archive(stream)


def ensure_daily(dsn: str, day: date, minimum_revision: int = 0) -> dict:
    """Verifica la copia del día en cada arranque. Una copia correcta nunca se sobrescribe."""
    from botocore.exceptions import ClientError

    bucket = os.environ["PAPER_BACKUP_BUCKET"]
    with closing(bucket_client()) as client, tempfile.TemporaryFile() as result:
        target = key(day)
        try:
            info = download(client, bucket, day, result)
            if info["revision"] >= minimum_revision:
                return info
            target = key(day, minimum_revision)
            result.seek(0)
            result.truncate()
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in {"NoSuchKey", "404", "NotFound"}:
                raise
        with tempfile.TemporaryFile() as archive:
            create_archive(dsn, archive)
            digest = checksum(archive)
            archive.seek(0)
            client.put_object(
                Bucket=bucket, Key=target, Body=archive, ContentType="application/zip", Metadata={"sha256": digest}
            )
        verified = download(client, bucket, day, result)
        if verified["revision"] < minimum_revision:
            raise ValueError("La copia no contiene la revisión solicitada")
        return verified


def main() -> None:
    parser = argparse.ArgumentParser(description="Verifica o recupera una copia privada del bot")
    parser.add_argument("action", choices=("verify", "restore"))
    parser.add_argument("day", type=date.fromisoformat, help="Fecha UTC, AAAA-MM-DD")
    args = parser.parse_args()
    with closing(bucket_client()) as client, tempfile.TemporaryFile() as archive:
        info = download(client, os.environ["PAPER_BACKUP_BUCKET"], args.day, archive)
        print(f"Copia verificada de {info['created_at']}, revisión {info['revision']}")
        if args.action == "restore":
            target = os.environ["PAPER_RESTORE_DATABASE_URL"]
            if not target or target == os.getenv("PAPER_DATABASE_URL"):
                raise ValueError("Indica otra base de datos vacía")
            print("Revisión recuperada", restore_archive(target, archive))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        raise SystemExit(f"No se pudo validar o recuperar la copia ({type(exc).__name__})") from None
