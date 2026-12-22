"""Extrai a tabela auxiliar de ocupações CBO 2002 da Base dos Dados para a camada Bronze."""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import ssl
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import certifi
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from google.api_core.exceptions import GoogleAPICallError
from google.auth.exceptions import GoogleAuthError
from google.cloud import bigquery

ROOT = Path(__file__).resolve().parents[1]
TARGET_DIR = ROOT / "bronze" / "dim_cbo_2002"
SQL_PATH = ROOT / "sql" / "dim_cbo_2002.sql"
PROJECT = "mercado-de-trabalho-brasileiro"
SOURCE_TABLE = "basedosdados.br_bd_diretorios_brasil.cbo_2002"
MIB = 1024**2
DEFAULT_LIMIT = 100 * MIB  # Tabela de diretório tem menos de 1 MiB

ARROW_TYPES = {
    "INTEGER": pa.int64(),
    "INT64": pa.int64(),
    "FLOAT": pa.float64(),
    "FLOAT64": pa.float64(),
    "STRING": pa.string(),
    "BOOLEAN": pa.bool_(),
    "BOOL": pa.bool_(),
}
LOG = logging.getLogger("dim_cbo")


def configure_windows_ca_bundle() -> None:
    """Inclui certificados confiáveis do Windows (útil em redes corporativas com proxy HTTPS)."""
    if os.name != "nt" or os.environ.get("REQUESTS_CA_BUNDLE"):
        return
    bundle_path = ROOT / ".gcloud-config" / "windows-ca-bundle.pem"
    bundle_path.parent.mkdir(parents=True, exist_ok=True)
    parts = [Path(certifi.where()).read_text(encoding="utf-8")]
    for store in ("ROOT", "CA"):
        for cert_bytes, encoding, _ in ssl.enum_certificates(store):
            if encoding == "x509_asn":
                parts.append(ssl.DER_cert_to_PEM_cert(cert_bytes))
    bundle_path.write_text("\n".join(parts) + "\n", encoding="utf-8")
    os.environ["REQUESTS_CA_BUNDLE"] = str(bundle_path)
    os.environ["SSL_CERT_FILE"] = str(bundle_path)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Extrai o diretório oficial de ocupações CBO 2002 do BigQuery."
    )
    parser.add_argument("--localizacao", help="Localização no BigQuery. Padrão: inferida pelo serviço.")
    parser.add_argument(
        "--max-bytes-billed",
        type=int,
        default=DEFAULT_LIMIT,
        help="Limite de bytes faturáveis. Padrão: 100 MiB.",
    )
    parser.add_argument("--sobrescrever", action="store_true", help="Rebaixa a tabela mesmo se já existir.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="Apenas estima o custo da consulta.")
    mode.add_argument("--validar", action="store_true", help="Valida o arquivo local sem acessar o BigQuery.")
    return parser.parse_args()


def arrow_schema(bq_schema) -> pa.Schema:
    fields = []
    for field in bq_schema:
        arrow_type = ARROW_TYPES.get(field.field_type)
        if arrow_type is None or field.mode not in {"NULLABLE", "REQUIRED"}:
            raise RuntimeError(f"Tipo sem mapeamento: {field.name} ({field.field_type}, {field.mode}).")
        fields.append(pa.field(field.name, arrow_type, nullable=field.mode == "NULLABLE"))
    return pa.schema(fields)


def write_parquet(rows, destination: Path) -> int:
    schema = arrow_schema(rows.schema)
    row_count = 0
    with pq.ParquetWriter(destination, schema, compression="zstd") as writer:
        for page in rows.pages:
            values = [[] for _ in schema]
            for row in page:
                for column, value in zip(values, row.values(), strict=True):
                    column.append(value)
            if page.num_items:
                batch = pa.RecordBatch.from_arrays(values, schema=schema)
                writer.write_batch(batch)
                row_count += batch.num_rows
    if row_count != rows.total_rows:
        raise RuntimeError(f"BigQuery informou {rows.total_rows} linhas, mas foram gravadas {row_count}.")
    return row_count


def validate_local(directory: Path) -> dict:
    parquet = directory / "dados.parquet"
    meta_path = directory / "metadados.json"
    if not parquet.is_file() or not meta_path.is_file():
        raise FileNotFoundError(f"Tabela auxiliar dim_cbo_2002 não encontrada em {directory}.")

    metadata = json.loads(meta_path.read_text(encoding="utf-8"))
    with duckdb.connect() as con:
        row_count = int(
            con.execute(f"SELECT COUNT(*) FROM read_parquet('{parquet.as_posix()}', hive_partitioning=False)").fetchone()[0]
        )
        cols = [
            r[0]
            for r in con.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{parquet.as_posix()}', hive_partitioning=False)"
            ).fetchall()
        ]
    if row_count != metadata["registros"] or row_count == 0:
        raise RuntimeError(f"dim_cbo_2002: contagem ({row_count}) diverge dos metadados ({metadata['registros']}).")
    if "cbo_2002" not in cols or "descricao" not in cols:
        raise RuntimeError(f"dim_cbo_2002: colunas esperadas 'cbo_2002' e 'descricao' ausentes ({cols}).")
    LOG.info("dim_cbo_2002 validada: %d ocupações (%d bytes) | colunas=%s", row_count, parquet.stat().st_size, cols)
    return metadata


def run(args: argparse.Namespace) -> None:
    if args.validar:
        validate_local(TARGET_DIR)
        return

    if not args.dry_run and not args.sobrescrever and (TARGET_DIR / "dados.parquet").is_file():
        LOG.info("dim_cbo_2002 já existe localmente. Validando e reutilizando.")
        validate_local(TARGET_DIR)
        return

    sql = SQL_PATH.read_text(encoding="utf-8")
    with bigquery.Client(project=PROJECT, location=args.localizacao) as client:
        dry_job = client.query(
            sql,
            job_config=bigquery.QueryJobConfig(dry_run=True, use_legacy_sql=False, use_query_cache=False),
            timeout=60,
        )
        est = dry_job.total_bytes_processed
        LOG.info("dim_cbo_2002 | dry run: %s bytes estimados", est)
        if est is not None and est > args.max_bytes_billed:
            raise RuntimeError(f"Estimativa ({est} bytes) excede o limite configurado ({args.max_bytes_billed} bytes).")
        if args.dry_run:
            return

        job = client.query(
            sql,
            job_config=bigquery.QueryJobConfig(
                use_legacy_sql=False,
                use_query_cache=False,
                maximum_bytes_billed=args.max_bytes_billed,
            ),
            job_retry=None,
            timeout=60,
        )
        LOG.info("dim_cbo_2002 | extraindo (job %s)", job.job_id)
        rows = job.result(page_size=50_000, timeout=300)

        TARGET_DIR.parent.mkdir(parents=True, exist_ok=True)
        staging = TARGET_DIR.parent / f".tmp_dim_cbo_{uuid4().hex[:8]}"
        staging.mkdir()
        try:
            parquet = staging / "dados.parquet"
            row_count = write_parquet(rows, parquet)
            metadata = {
                "origem": SOURCE_TABLE,
                "extracao_utc": datetime.now(timezone.utc).isoformat(),
                "registros": row_count,
                "bytes_parquet": parquet.stat().st_size,
                "bytes_processados": job.total_bytes_processed,
                "bytes_faturados": job.total_bytes_billed,
                "projeto_bigquery": job.project,
                "localizacao_bigquery": job.location,
                "job_bigquery": job.job_id,
                "consulta": "sql/dim_cbo_2002.sql",
                "esquema_bigquery": [f.to_api_repr() for f in rows.schema],
            }
            (staging / "metadados.json").write_text(
                json.dumps(metadata, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
            )
            validate_local(staging)
            if TARGET_DIR.exists():
                shutil.rmtree(TARGET_DIR)
            staging.rename(TARGET_DIR)
        finally:
            if staging.exists():
                shutil.rmtree(staging, ignore_errors=True)


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    configure_windows_ca_bundle()
    args = parse_args()
    try:
        run(args)
    except GoogleAuthError:
        LOG.error("Falha nas credenciais ADC. Faça login com gcloud conforme o README e tente novamente.")
        return 1
    except (GoogleAPICallError, RuntimeError, OSError, ValueError, duckdb.Error) as error:
        LOG.error("%s", error)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
