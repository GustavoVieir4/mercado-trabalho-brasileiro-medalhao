import argparse
import json
import logging
import os
import ssl
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import certifi
import duckdb
import google.auth
import pyarrow as pa
import pyarrow.parquet as pq
from google.api_core.exceptions import GoogleAPICallError
from google.auth.exceptions import GoogleAuthError
from google.auth.transport.requests import AuthorizedSession
from google.cloud import bigquery

ROOT = Path(__file__).resolve().parents[1]
BRONZE = ROOT / "bronze"
PROJECT = "mercado-de-trabalho-brasileiro"
SOURCE_DATASET = "basedosdados.br_me_caged"
TABLES = (
    "microdados_movimentacao",
    "microdados_movimentacao_fora_prazo",
    "microdados_movimentacao_excluida",
)
PILOT = (2022, 1)
MIN_COMPETENCE = (2022, 1)
MAX_COMPETENCE = (2025, 12)
MIB = 1024**2
GIB = 1024**3
PILOT_LIMIT = 10 * GIB
REFERENCE = {
    "registros": 3_400_114,
    "admissoes": 1_777_646,
    "desligamentos": 1_622_468,
    "saldo": 155_178,
    "cbo_nulos": 0,
    "ufs_distintas": 28,
}
ARROW_TYPES = {
    "INTEGER": pa.int64(),
    "INT64": pa.int64(),
    "FLOAT": pa.float64(),
    "FLOAT64": pa.float64(),
    "STRING": pa.string(),
    "BOOLEAN": pa.bool_(),
    "BOOL": pa.bool_(),
}
LOG = logging.getLogger("bronze")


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


def iter_competences(start: tuple[int, int], end: tuple[int, int]) -> list[tuple[int, int]]:
    ano, mes = start
    end_ano, end_mes = end
    result = []
    while (ano, mes) <= (end_ano, end_mes):
        result.append((ano, mes))
        mes += 1
        if mes > 12:
            mes = 1
            ano += 1
    return result


def parse_args():
    parser = argparse.ArgumentParser(
        description="Extrai competências do Novo CAGED (2022–2025) para a camada Bronze."
    )
    parser.add_argument("--ano", type=int, help="Ano da competência (ou ano único para --mes-inicio/--mes-fim).")
    parser.add_argument("--mes", type=int, help="Mês único da competência (1 a 12).")
    parser.add_argument("--ano-inicio", type=int, help="Ano inicial do intervalo.")
    parser.add_argument("--mes-inicio", type=int, help="Mês inicial do intervalo (1 a 12).")
    parser.add_argument("--ano-fim", type=int, help="Ano final do intervalo.")
    parser.add_argument("--mes-fim", type=int, help="Mês final do intervalo (1 a 12).")
    parser.add_argument("--localizacao", help="Localização no BigQuery. Padrão: inferida pelo serviço.")
    parser.add_argument(
        "--max-bytes-billed", type=int, default=PILOT_LIMIT,
        help="Limite de bytes faturáveis por consulta. Padrão: 10 GiB.",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="Estima as consultas sem extrair.")
    mode.add_argument("--validar", action="store_true", help="Valida os arquivos locais sem acessar o Google Cloud.")
    mode.add_argument(
        "--autorizar-sem-estimativa", action="store_true",
        help="Permite extração com estimativa ocultada por segurança de linha e faturamento desativado.",
    )
    args = parser.parse_args()

    has_range = any(v is not None for v in (args.ano_inicio, args.mes_inicio, args.ano_fim, args.mes_fim))
    has_single = any(v is not None for v in (args.ano, args.mes))

    if has_range:
        if args.mes is not None:
            parser.error("Não combine --mes com parâmetros de intervalo (--mes-inicio/--mes-fim).")
        start_ano = args.ano_inicio if args.ano_inicio is not None else args.ano
        end_ano = args.ano_fim if args.ano_fim is not None else start_ano
        start_mes = args.mes_inicio if args.mes_inicio is not None else 1
        end_mes = args.mes_fim if args.mes_fim is not None else 12
        if start_ano is None or end_ano is None:
            parser.error("Informe --ano ou --ano-inicio/--ano-fim para definir o intervalo.")
        if not (1 <= start_mes <= 12 and 1 <= end_mes <= 12):
            parser.error("Meses do intervalo devem estar entre 1 e 12.")
        start, end = (start_ano, start_mes), (end_ano, end_mes)
        if start > end:
            parser.error("Competência inicial não pode ser posterior à competência final.")
        if start < MIN_COMPETENCE or end > MAX_COMPETENCE:
            parser.error("O recorte permitido vai de 2022-01 a 2025-12.")
        args.competences = iter_competences(start, end)
    elif has_single:
        ano = args.ano if args.ano is not None else PILOT[0]
        mes = args.mes if args.mes is not None else PILOT[1]
        if not 1 <= mes <= 12:
            parser.error("--mes deve estar entre 1 e 12.")
        if not (MIN_COMPETENCE <= (ano, mes) <= MAX_COMPETENCE):
            parser.error("O recorte permitido vai de 2022-01 a 2025-12.")
        args.competences = [(ano, mes)]
    elif args.validar:
        # No modo --validar sem filtros, descobre todas as partições locais existentes.
        args.competences = []
    else:
        args.competences = [PILOT]

    if not 10 * MIB <= args.max_bytes_billed <= 2**63 - 1:
        parser.error("--max-bytes-billed deve estar entre 10 MiB (10.485.760 bytes) e o máximo de INT64.")
    if args.autorizar_sem_estimativa and args.max_bytes_billed != PILOT_LIMIT:
        parser.error("A exceção exige o teto de 10 GiB (10.737.418.240 bytes) por consulta.")
    return args


def confirm_sandbox():
    credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    # Consulta somente o status, sem atribuir a chamada de Cloud Billing à cota do Sandbox.
    with AuthorizedSession(credentials.with_quota_project(None)) as session:
        response = session.get(
            f"https://cloudbilling.googleapis.com/v1/projects/{PROJECT}/billingInfo",
            timeout=20,
        )
        if not response.ok:
            raise RuntimeError(f"Falha ao verificar o faturamento de {PROJECT} (HTTP {response.status_code}).")
        details = response.json()
    if details.get("projectId") != PROJECT or details.get("billingEnabled") is not False:
        raise RuntimeError(f"O status de faturamento desativado não pôde ser confirmado para {PROJECT}.")
    LOG.info("%s | Sandbox confirmado pela API do Cloud Billing (billingEnabled=false)", PROJECT)
    return datetime.now(timezone.utc).isoformat()


def query_config(ano, mes, max_bytes_billed, dry_run):
    config = bigquery.QueryJobConfig(
        dry_run=dry_run,
        use_legacy_sql=False,
        use_query_cache=False,
        query_parameters=[
            bigquery.ScalarQueryParameter("ano", "INT64", ano),
            bigquery.ScalarQueryParameter("mes", "INT64", mes),
        ],
    )
    if not dry_run:
        config.maximum_bytes_billed = max_bytes_billed
    return config


def estimate_query(client, table, sql, ano, mes, args):
    LOG.info("%04d-%02d | %s | iniciando dry run", ano, mes, table)
    job = client.query(sql, job_config=query_config(ano, mes, args.max_bytes_billed, dry_run=True), timeout=60)
    if job.error_result:
        raise RuntimeError(f"{table}: dry run rejeitado pelo BigQuery: {job.error_result.get('message')}.")
    # A versão fixada do cliente preserva o campo REST aqui e o omite em to_api_repr().
    statistics = job._properties.get("statistics", {})
    if statistics.get("rowLevelSecurityStatistics", {}).get("rowLevelSecurityApplied"):
        LOG.warning("%s | consulta validada; o BigQuery aplicou segurança por linha e omitiu a estimativa", table)
        return {
            "bytes_estimados_processamento": None,
            "precisao_estimativa": None,
            "bytes_estimados_faturamento": None,
            "estimativa_ocultada_por_seguranca_por_linha": True,
        }
    accuracy = statistics.get("query", {}).get("totalBytesProcessedAccuracy")
    estimated_bytes = job.total_bytes_processed
    if not estimated_bytes or estimated_bytes < 0 or accuracy not in {"PRECISE", "UPPER_BOUND"}:
        LOG.warning(
            "%s | dry run sem estimativa utilizável (bytes=%s, precisão=%s)",
            table, estimated_bytes, accuracy,
        )
        return None

    # O BigQuery arredonda em MiB e aplica um mínimo de 10 MiB para a tabela consultada.
    rounded_bytes = ((estimated_bytes + MIB - 1) // MIB) * MIB
    billing_estimate = max(10 * MIB, rounded_bytes)
    LOG.info(
        "%s | dry run: %d bytes processáveis (%s), até %d bytes faturáveis estimados",
        table, estimated_bytes, accuracy, billing_estimate,
    )
    return {
        "bytes_estimados_processamento": estimated_bytes,
        "precisao_estimativa": accuracy,
        "bytes_estimados_faturamento": billing_estimate,
        "estimativa_ocultada_por_seguranca_por_linha": False,
    }


def arrow_schema(bigquery_schema):
    if not bigquery_schema:
        raise RuntimeError("O BigQuery retornou um resultado sem esquema.")
    fields = []
    for field in bigquery_schema:
        arrow_type = ARROW_TYPES.get(field.field_type)
        if field.field_type in {"NUMERIC", "DECIMAL"}:
            arrow_type = (
                pa.decimal128(field.precision, field.scale or 0)
                if field.precision is not None else pa.decimal128(38, 9)
            )
        if arrow_type is None or field.mode not in {"NULLABLE", "REQUIRED"}:
            raise RuntimeError(f"Tipo ou modo sem mapeamento: {field.name} ({field.field_type}, {field.mode}).")
        fields.append(pa.field(field.name, arrow_type, nullable=field.mode == "NULLABLE"))
    return pa.schema(fields)


def write_parquet(rows, destination, label=""):
    schema = arrow_schema(rows.schema)
    row_count = 0
    total_rows = rows.total_rows or 0
    page_num = 0
    with pq.ParquetWriter(destination, schema, compression="zstd") as writer:
        for page in rows.pages:
            page_num += 1
            values = [[] for field in schema]
            for row in page:
                for column, value in zip(values, row.values(), strict=True):
                    column.append(value)
            if page.num_items:
                batch = pa.RecordBatch.from_arrays(values, schema=schema)
                writer.write_batch(batch)
                row_count += batch.num_rows
                if total_rows >= 500_000 and (page_num % 10 == 0 or row_count == total_rows):
                    pct = (row_count / total_rows) * 100
                    LOG.info("%s | progresso: %d / %d registros (%.1f%%)", label, row_count, total_rows, pct)
    if row_count != rows.total_rows:
        raise RuntimeError(f"BigQuery informou {rows.total_rows} linhas, mas foram gravadas {row_count}.")
    return row_count


def validate_partition(directory, table, ano, mes):
    parquet = directory / "dados.parquet"
    metadata = json.loads((directory / "metadados.json").read_text(encoding="utf-8"))
    source = f"{SOURCE_DATASET}.{table}"
    competence = {"ano": ano, "mes": mes}
    if metadata["origem"] != source or metadata["competencia"] != competence:
        raise RuntimeError(f"{directory}: origem ou competência divergente nos metadados.")
    source_schema = [bigquery.SchemaField.from_api_repr(field) for field in metadata["esquema_bigquery"]]
    if not pq.read_schema(parquet).equals(arrow_schema(source_schema)):
        raise RuntimeError(f"{table}: esquema do Parquet diverge do esquema retornado pelo BigQuery.")
    year_field, month_field = (
        ("ano", "mes") if table == TABLES[0]
        else ("ano_competencia_movimentacao", "mes_competencia_movimentacao")
    )

    with duckdb.connect() as connection:
        connection.read_parquet(str(parquet), hive_partitioning=False).create_view("dados")
        row_count, invalid = connection.execute(
            f"""SELECT count(*), count(*) FILTER (
                    WHERE {year_field} IS DISTINCT FROM ? OR {month_field} IS DISTINCT FROM ?
                )
                FROM dados""",
            [ano, mes],
        ).fetchone()
        if row_count != metadata["registros"] or invalid:
            raise RuntimeError(f"{table}: contagem ou competência do Parquet diverge da extração.")

        if table == TABLES[0]:
            counts = connection.execute("""
                SELECT count(*) FILTER (WHERE saldo_movimentacao = 1),
                       count(*) FILTER (WHERE saldo_movimentacao = -1),
                       coalesce(sum(saldo_movimentacao), 0),
                       count(*) FILTER (WHERE cbo_2002 IS NULL),
                       count(DISTINCT sigla_uf),
                       count(*) FILTER (WHERE sigla_uf IS NULL)
                FROM dados
            """).fetchone()
            actual = dict(zip(REFERENCE, (row_count, *counts[:-1]), strict=True))
            if (ano, mes) == PILOT:
                for metric, expected in REFERENCE.items():
                    if actual[metric] == expected:
                        LOG.info("Janeiro/2022 | %s: %s (igual à referência)", metric, expected)
                    else:
                        LOG.warning("Janeiro/2022 | %s: %s (referência: %s)", metric, actual[metric], expected)
                LOG.info("Janeiro/2022 | linhas com UF nula: %d", counts[-1])
            else:
                LOG.info(
                    "%04d-%02d | movimentacao: registros=%d, adm=%d, desl=%d, saldo=%+d, cbo_nulos=%d, ufs=%d, uf_nulas=%d",
                    ano, mes, row_count, counts[0], counts[1], counts[2], counts[3], counts[4], counts[5],
                )

    file_size = parquet.stat().st_size
    if file_size != metadata["bytes_parquet"]:
        raise RuntimeError(f"{table}: tamanho do Parquet diverge dos metadados.")
    LOG.info(
        "%04d-%02d | %s | DuckDB: %d registros, %d bytes em Parquet, bytes processados no BigQuery: %s",
        ano, mes, table, row_count, file_size,
        metadata["bytes_processados"] if metadata["bytes_processados"] is not None else "indisponíveis",
    )
    return metadata


def extract_partition(client, table, sql, estimate, target, ano, mes, args):
    target.parent.mkdir(parents=True, exist_ok=True)
    staging = target.parent / f".extracao-{uuid4().hex}"
    staging.mkdir()
    parquet = staging / "dados.parquet"
    metadata_path = staging / "metadados.json"
    try:
        job = client.query(
            sql,
            job_config=query_config(ano, mes, args.max_bytes_billed, dry_run=False),
            job_retry=None,
            timeout=60,
        )
        LOG.info("%04d-%02d | %s | consulta iniciada, job %s", ano, mes, table, job.job_id)
        rows = job.result(page_size=50_000, timeout=600)
        if job.maximum_bytes_billed != args.max_bytes_billed:
            raise RuntimeError(f"{table}: BigQuery não confirmou o limite configurado no job {job.job_id}.")
        processed = job.total_bytes_processed
        billed = job.total_bytes_billed
        exception = args.autorizar_sem_estimativa and estimate["estimativa_ocultada_por_seguranca_por_linha"]
        if exception and processed is None:
            LOG.warning("%s | bytes processados omitidos pelo BigQuery no job %s", table, job.job_id)
        elif processed is None or processed < 0:
            raise RuntimeError(f"{table}: processamento ou limite não pôde ser confirmado (job {job.job_id}).")
        if billed is not None and not 0 <= billed <= args.max_bytes_billed:
            raise RuntimeError(f"{table}: bytes faturados fora do intervalo permitido (job {job.job_id}).")
        LOG.info("%04d-%02d | %s | baixando %s registros em páginas", ano, mes, table, rows.total_rows)
        row_count = write_parquet(rows, parquet, label=f"{ano:04d}-{mes:02d} | {table}")
        metadata = {
            "origem": f"{SOURCE_DATASET}.{table}",
            "competencia": {"ano": ano, "mes": mes},
            "extracao_utc": datetime.now(timezone.utc).isoformat(),
            "registros": row_count,
            "bytes_parquet": parquet.stat().st_size,
            "bytes_processados": processed,
            "bytes_faturados": billed,
            "limite_bytes_faturados": args.max_bytes_billed,
            "excecao_sem_estimativa_aplicada": exception,
            "projeto_bigquery": job.project,
            "localizacao_bigquery": job.location,
            "job_bigquery": job.job_id,
            "consulta": f"sql/{table}.sql",
            "esquema_bigquery": [field.to_api_repr() for field in rows.schema],
            **estimate,
        }
        metadata_path.write_text(json.dumps(metadata, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        validate_partition(staging, table, ano, mes)
        try:
            staging.rename(target)
        except OSError:
            if not target.exists():
                raise
            LOG.info("%s | outra execução gravou esta partição; validando os arquivos existentes", table)
            return validate_partition(target, table, ano, mes)
        return metadata
    finally:
        if staging.exists():
            parquet.unlink(missing_ok=True)
            metadata_path.unlink(missing_ok=True)
            staging.rmdir()


def discover_local_competences() -> list[tuple[int, int]]:
    base = BRONZE / TABLES[0]
    found: list[tuple[int, int]] = []
    if not base.exists():
        return found
    for parquet in sorted(base.glob("*/*/dados.parquet")):
        try:
            ano = int(parquet.parent.parent.name)
            mes = int(parquet.parent.name)
        except ValueError:
            continue
        found.append((ano, mes))
    return sorted(set(found))


def run(args):
    competences = args.competences
    if args.validar and not competences:
        competences = discover_local_competences()
        if not competences:
            raise RuntimeError(f"Nenhuma partição local encontrada em {BRONZE / TABLES[0]}.")

    queries = {table: (ROOT / "sql" / f"{table}.sql").read_text(encoding="utf-8") for table in TABLES}
    client = None
    verified_at = None

    try:
        for ano, mes in competences:
            partitions = {table: BRONZE / table / str(ano) / f"{mes:02d}" for table in TABLES}
            completed = {}
            if not args.dry_run:
                for table, target in partitions.items():
                    if target.exists():
                        completed[table] = validate_partition(target, table, ano, mes)
                    elif args.validar:
                        raise RuntimeError(f"Partição ainda indisponível: {target}")

            pending = [table for table in TABLES if table not in completed]
            if pending:
                if client is None:
                    client = bigquery.Client(project=PROJECT, location=args.localizacao)
                estimates = {table: estimate_query(client, table, queries[table], ano, mes, args) for table in pending}
                unavailable = [
                    table for table, estimate in estimates.items()
                    if estimate is None or (
                        estimate["estimativa_ocultada_por_seguranca_por_linha"] and not args.autorizar_sem_estimativa
                    )
                ]
                if unavailable:
                    raise RuntimeError(
                        f"{ano:04d}-{mes:02d}: estimativa indisponível para {', '.join(unavailable)}. "
                        "Nenhuma consulta de extração foi enviada."
                    )
                oversized = [
                    f"{table} ({estimate['bytes_estimados_faturamento']} bytes)"
                    for table, estimate in estimates.items()
                    if estimate["bytes_estimados_faturamento"] is not None
                    and estimate["bytes_estimados_faturamento"] > args.max_bytes_billed
                ]
                if oversized:
                    raise RuntimeError(
                        f"{ano:04d}-{mes:02d}: limite de {args.max_bytes_billed} bytes excedido no dry run: "
                        f"{', '.join(oversized)}."
                    )
                if args.dry_run:
                    continue
                if args.autorizar_sem_estimativa:
                    if verified_at is None:
                        verified_at = confirm_sandbox()
                    for estimate in estimates.values():
                        estimate["faturamento_ativo"] = False
                        estimate["faturamento_verificado_utc"] = verified_at
                for table in pending:
                    completed[table] = extract_partition(
                        client, table, queries[table], estimates[table], partitions[table], ano, mes, args,
                    )

            LOG.info(
                "%04d-%02d | %d tabelas locais, %d registros, %d bytes em Parquet",
                ano, mes, len(completed),
                sum(item["registros"] for item in completed.values()),
                sum(item["bytes_parquet"] for item in completed.values()),
            )
            processed = [item["bytes_processados"] for item in completed.values()]
            if any(value is None for value in processed):
                LOG.info("%04d-%02d | Bytes processados no BigQuery: total indisponível nos metadados.", ano, mes)
            else:
                LOG.info("%04d-%02d | Bytes processados no BigQuery: %d", ano, mes, sum(processed))
    finally:
        if client is not None:
            client.close()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    configure_windows_ca_bundle()
    args = parse_args()
    try:
        run(args)
    except GoogleAuthError:
        LOG.error("Falha nas credenciais ADC. Faça login com gcloud conforme o README e tente novamente.")
        return 1
    except (GoogleAPICallError, RuntimeError, OSError, ValueError, KeyError, TimeoutError, duckdb.Error) as error:
        LOG.error("%s", error)
        return 1
    except KeyboardInterrupt:
        LOG.error("Execução interrompida. As partições concluídas podem ser reutilizadas.")
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
