"""Processa e valida a camada Silver do Novo CAGED a partir dos Parquets da Bronze."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
BRONZE_DIR = ROOT / "bronze"
SILVER_DIR = ROOT / "silver" / "movimentacoes"
SQL_PATH = ROOT / "sql" / "silver_movimentacoes.sql"

BRONZE_TABLES = (
    "microdados_movimentacao",
    "microdados_movimentacao_fora_prazo",
    "microdados_movimentacao_excluida",
)

# Referências oficiais verificadas para o piloto de janeiro/2022
PILOT_REF_2022_01 = {
    "linhas_totais": 3_553_880,
    "saldo_sem_ajuste": 155_178,
    "saldo_ajustado_12m_mte": 167_269,
    "saldo_ajustado_total": 167_430,
    "uf_nao_identificada_mov": 21_417,
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Processa e valida a camada Silver do Novo CAGED com DuckDB."
    )
    parser.add_argument("--ano", type=int, default=2022, help="Ano da competência (padrão: 2022).")
    parser.add_argument("--mes", type=int, default=1, help="Mês da competência (1 a 12; padrão: 1).")
    parser.add_argument(
        "--sobrescrever",
        action="store_true",
        help="Reprocessa a partição Silver mesmo se já existir e estiver válida.",
    )
    parser.add_argument(
        "--validar",
        action="store_true",
        help="Valida a partição Silver existente sem reprocessar.",
    )
    args = parser.parse_args()
    if not 1 <= args.mes <= 12:
        parser.error("--mes deve estar entre 1 e 12.")
    return args


def bronze_paths(ano: int, mes: int) -> dict[str, Path]:
    mes_str = f"{mes:02d}"
    return {
        "mov": BRONZE_DIR / "microdados_movimentacao" / str(ano) / mes_str / "dados.parquet",
        "for": BRONZE_DIR / "microdados_movimentacao_fora_prazo" / str(ano) / mes_str / "dados.parquet",
        "exc": BRONZE_DIR / "microdados_movimentacao_excluida" / str(ano) / mes_str / "dados.parquet",
    }


def silver_partition_dir(ano: int, mes: int) -> Path:
    return SILVER_DIR / str(ano) / f"{mes:02d}"


def check_bronze_inputs(paths: dict[str, Path]) -> dict[str, int]:
    counts: dict[str, int] = {}
    con = duckdb.connect()
    try:
        for key, path in paths.items():
            if not path.is_file():
                raise FileNotFoundError(f"Arquivo Bronze ausente: {path}")
            row = con.execute(
                f"SELECT COUNT(*) FROM read_parquet('{path.as_posix()}', hive_partitioning=False)"
            ).fetchone()
            counts[key] = int(row[0])
    finally:
        con.close()
    return counts


def render_sql(paths: dict[str, Path]) -> str:
    template = SQL_PATH.read_text(encoding="utf-8")
    return template.format(
        path_mov=paths["mov"].as_posix(),
        path_for=paths["for"].as_posix(),
        path_exc=paths["exc"].as_posix(),
    )


def collect_metrics(parquet_path: Path, ano: int, mes: int) -> dict:
    p = parquet_path.as_posix()
    con = duckdb.connect()
    try:
        resumo = con.execute(
            f"""
            SELECT
                COUNT(*) AS linhas_totais,
                COUNT(*) FILTER (WHERE ano_competencia <> {ano} OR mes_competencia <> {mes}
                                    OR ano_competencia IS NULL OR mes_competencia IS NULL) AS fora_competencia,
                SUM(admissao_ajustada) AS admissoes_ajustadas_total,
                SUM(desligamento_ajustado) AS desligamentos_ajustados_total,
                SUM(saldo_ajustado) AS saldo_ajustado_total,
                SUM(admissao_ajustada) FILTER (WHERE dentro_janela_12m) AS admissoes_ajustadas_12m,
                SUM(desligamento_ajustado) FILTER (WHERE dentro_janela_12m) AS desligamentos_ajustados_12m,
                SUM(saldo_ajustado) FILTER (WHERE dentro_janela_12m) AS saldo_ajustado_12m,
                SUM(saldo_ajustado) FILTER (WHERE origem_tabela = 'movimentacao') AS saldo_sem_ajuste,
                COUNT(*) FILTER (WHERE LENGTH(cbo_2002) <> 6 OR cbo_2002 IS NULL) AS cbo_invalido,
                COUNT(*) FILTER (WHERE grande_setor = 'Não identificado' AND COALESCE(cnae_2_secao, '') <> 'Z') AS setor_nao_identificado,
                COUNT(*) FILTER (WHERE descricao_tipo_movimentacao = 'Não identificado') AS tipo_mov_nao_identificado,
                COUNT(*) FILTER (WHERE sigla_uf = 'UF não identificada') AS uf_nao_identificada_total,
                COUNT(*) FILTER (WHERE sigla_uf = 'UF não identificada' AND origem_tabela = 'movimentacao') AS uf_nao_identificada_mov,
                COUNT(DISTINCT sigla_uf) AS ufs_distintas,
                COUNT(*) FILTER (WHERE salario_admissao_valido) AS admissoes_salario_valido,
                ROUND(AVG(salario_admissao_elegivel), 2) AS salario_medio_admissao_elegivel,
                ROUND(MEDIAN(salario_admissao_elegivel), 2) AS salario_mediano_admissao_elegivel
            FROM read_parquet('{p}', hive_partitioning=False)
            """
        ).fetchone()

        por_origem = con.execute(
            f"""
            SELECT
                origem_tabela,
                COUNT(*) AS linhas,
                SUM(admissao_ajustada) AS admissoes_efeito,
                SUM(desligamento_ajustado) AS desligamentos_efeito,
                SUM(saldo_ajustado) AS saldo_efeito
            FROM read_parquet('{p}', hive_partitioning=False)
            GROUP BY 1
            ORDER BY 1
            """
        ).fetchall()

        por_setor_12m = con.execute(
            f"""
            SELECT
                grande_setor,
                SUM(admissao_ajustada) AS admissoes,
                SUM(desligamento_ajustado) AS desligamentos,
                SUM(saldo_ajustado) AS saldo
            FROM read_parquet('{p}', hive_partitioning=False)
            WHERE dentro_janela_12m
            GROUP BY 1
            ORDER BY saldo DESC
            """
        ).fetchall()

        schema_rows = con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{p}', hive_partitioning=False)"
        ).fetchall()
    finally:
        con.close()

    return {
        "linhas_totais": int(resumo[0]),
        "fora_competencia": int(resumo[1]),
        "admissoes_ajustadas_total": int(resumo[2]),
        "desligamentos_ajustados_total": int(resumo[3]),
        "saldo_ajustado_total": int(resumo[4]),
        "admissoes_ajustadas_12m": int(resumo[5]),
        "desligamentos_ajustados_12m": int(resumo[6]),
        "saldo_ajustado_12m": int(resumo[7]),
        "saldo_sem_ajuste": int(resumo[8]),
        "cbo_invalido": int(resumo[9]),
        "setor_nao_identificado": int(resumo[10]),
        "tipo_mov_nao_identificado": int(resumo[11]),
        "uf_nao_identificada_total": int(resumo[12]),
        "uf_nao_identificada_mov": int(resumo[13]),
        "ufs_distintas": int(resumo[14]),
        "admissoes_salario_valido": int(resumo[15]),
        "salario_medio_admissao_elegivel": float(resumo[16]) if resumo[16] is not None else None,
        "salario_mediano_admissao_elegivel": float(resumo[17]) if resumo[17] is not None else None,
        "por_origem": [
            {
                "origem_tabela": r[0],
                "linhas": int(r[1]),
                "admissoes_efeito": int(r[2]),
                "desligamentos_efeito": int(r[3]),
                "saldo_efeito": int(r[4]),
            }
            for r in por_origem
        ],
        "por_grande_setor_12m": [
            {
                "grande_setor": r[0],
                "admissoes": int(r[1]),
                "desligamentos": int(r[2]),
                "saldo": int(r[3]),
            }
            for r in por_setor_12m
        ],
        "esquema": [{"coluna": r[0], "tipo": r[1]} for r in schema_rows],
    }


def validate_metrics(metrics: dict, bronze_counts: dict[str, int] | None, ano: int, mes: int) -> list[str]:
    erros: list[str] = []

    if metrics["fora_competencia"] != 0:
        erros.append(f"Encontradas {metrics['fora_competencia']} linhas fora da competência {ano}-{mes:02d}.")

    if bronze_counts is not None:
        esperado_bronze = sum(bronze_counts.values())
        if metrics["linhas_totais"] != esperado_bronze:
            erros.append(
                f"Contagem Silver ({metrics['linhas_totais']}) difere da soma Bronze ({esperado_bronze})."
            )

    if metrics["admissoes_ajustadas_total"] - metrics["desligamentos_ajustados_total"] != metrics["saldo_ajustado_total"]:
        erros.append("Identidade contábil total falhou: admissões - desligamentos != saldo.")

    if metrics["admissoes_ajustadas_12m"] - metrics["desligamentos_ajustados_12m"] != metrics["saldo_ajustado_12m"]:
        erros.append("Identidade contábil 12m falhou: admissões - desligamentos != saldo.")

    if metrics["cbo_invalido"] != 0:
        erros.append(f"Encontrados {metrics['cbo_invalido']} códigos CBO fora do padrão de 6 dígitos.")

    if metrics["setor_nao_identificado"] != 0:
        erros.append(f"Encontrados {metrics['setor_nao_identificado']} registros sem Grande Setor CNAE.")

    if metrics["tipo_mov_nao_identificado"] != 0:
        erros.append(f"Encontrados {metrics['tipo_mov_nao_identificado']} códigos de tipo_movimentacao sem tradução.")

    if (ano, mes) == (2022, 1):
        if metrics["saldo_sem_ajuste"] != PILOT_REF_2022_01["saldo_sem_ajuste"]:
            erros.append(
                f"Saldo sem ajuste ({metrics['saldo_sem_ajuste']}) difere da referência ({PILOT_REF_2022_01['saldo_sem_ajuste']})."
            )
        if metrics["saldo_ajustado_12m"] != PILOT_REF_2022_01["saldo_ajustado_12m_mte"]:
            erros.append(
                f"Saldo ajustado 12m ({metrics['saldo_ajustado_12m']}) difere da referência MTE ({PILOT_REF_2022_01['saldo_ajustado_12m_mte']})."
            )
        if metrics["saldo_ajustado_total"] != PILOT_REF_2022_01["saldo_ajustado_total"]:
            erros.append(
                f"Saldo ajustado total ({metrics['saldo_ajustado_total']}) difere da referência ({PILOT_REF_2022_01['saldo_ajustado_total']})."
            )
        if metrics["uf_nao_identificada_mov"] != PILOT_REF_2022_01["uf_nao_identificada_mov"]:
            erros.append(
                f"UF não identificada em MOV ({metrics['uf_nao_identificada_mov']}) difere da referência ({PILOT_REF_2022_01['uf_nao_identificada_mov']})."
            )

    return erros


def print_summary(metrics: dict, parquet_path: Path, ano: int, mes: int) -> None:
    tamanho = parquet_path.stat().st_size
    print(f"\n=== SILVER VALIDADA — COMPETÊNCIA {ano}-{mes:02d} ===")
    print(f"Arquivo: {parquet_path.relative_to(ROOT)} ({tamanho:,} bytes)")
    print(f"Linhas totais (MOV + FOR + EXC): {metrics['linhas_totais']:,}")
    print(f"Saldo sem ajuste (somente MOV):   {metrics['saldo_sem_ajuste']:+,}")
    print(
        f"Saldo ajustado 12m (ref. MTE):    {metrics['saldo_ajustado_12m']:+,} "
        f"(Adm: {metrics['admissoes_ajustadas_12m']:,} | Desl: {metrics['desligamentos_ajustados_12m']:,})"
    )
    print(
        f"Saldo ajustado total (completo):  {metrics['saldo_ajustado_total']:+,} "
        f"(Adm: {metrics['admissoes_ajustadas_total']:,} | Desl: {metrics['desligamentos_ajustados_total']:,})"
    )
    print(
        f"Salário médio admissão elegível:  R$ {metrics['salario_medio_admissao_elegivel']:,.2f} "
        f"(mediana: R$ {metrics['salario_mediano_admissao_elegivel']:,.2f} | "
        f"n={metrics['admissoes_salario_valido']:,})"
    )
    print(
        f"Qualidade: CBO inválido={metrics['cbo_invalido']} | "
        f"Setor N/I={metrics['setor_nao_identificado']} | "
        f"Tipo mov N/I={metrics['tipo_mov_nao_identificado']} | "
        f"UFs distintas={metrics['ufs_distintas']} (UF N/I total={metrics['uf_nao_identificada_total']:,})"
    )
    print("\nResumo por origem:")
    for item in metrics["por_origem"]:
        print(
            f"  - {item['origem_tabela']:<14} linhas={item['linhas']:>10,} | "
            f"adm={item['admissoes_efeito']:>+10,} | desl={item['desligamentos_efeito']:>+10,} | "
            f"saldo={item['saldo_efeito']:>+9,}"
        )
    print("\nResumo por Grande Setor (janela 12m):")
    for item in metrics["por_grande_setor_12m"]:
        print(
            f"  - {item['grande_setor']:<14} adm={item['admissoes']:>10,} | "
            f"desl={item['desligamentos']:>10,} | saldo={item['saldo']:>+9,}"
        )


def process_silver(ano: int, mes: int, sobrescrever: bool) -> int:
    destino = silver_partition_dir(ano, mes)
    parquet_final = destino / "dados.parquet"
    meta_final = destino / "metadados.json"

    paths = bronze_paths(ano, mes)
    bronze_counts = check_bronze_inputs(paths)

    if parquet_final.is_file() and meta_final.is_file() and not sobrescrever:
        metrics = collect_metrics(parquet_final, ano, mes)
        erros = validate_metrics(metrics, bronze_counts, ano, mes)
        if not erros:
            print(f"Partição Silver {ano}-{mes:02d} já existe e está válida. Reutilizando.")
            print_summary(metrics, parquet_final, ano, mes)
            return 0
        raise RuntimeError("Partição Silver existente falhou na validação: " + "; ".join(erros))

    destino.parent.mkdir(parents=True, exist_ok=True)
    tmp_dir = destino.parent / f".tmp_{mes:02d}_{uuid.uuid4().hex[:8]}"
    tmp_dir.mkdir(parents=True, exist_ok=False)
    tmp_parquet = tmp_dir / "dados.parquet"
    tmp_meta = tmp_dir / "metadados.json"

    try:
        query = render_sql(paths).strip().rstrip(";")
        con = duckdb.connect()
        try:
            con.execute(
                f"COPY ({query}) TO '{tmp_parquet.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)"
            )
        finally:
            con.close()

        metrics = collect_metrics(tmp_parquet, ano, mes)
        erros = validate_metrics(metrics, bronze_counts, ano, mes)
        if erros:
            raise RuntimeError("Validação da Silver falhou: " + "; ".join(erros))

        metadados = {
            "camada": "silver",
            "tabela": "movimentacoes",
            "competencia": f"{ano}-{mes:02d}",
            "ano_competencia": ano,
            "mes_competencia": mes,
            "gerado_em_utc": datetime.now(timezone.utc).isoformat(),
            "sql_origem": str(SQL_PATH.relative_to(ROOT)).replace("\\", "/"),
            "entradas_bronze": {
                k: {
                    "caminho": str(v.relative_to(ROOT)).replace("\\", "/"),
                    "linhas": bronze_counts[k],
                }
                for k, v in paths.items()
            },
            "tamanho_parquet_bytes": tmp_parquet.stat().st_size,
            "metricas": metrics,
        }
        tmp_meta.write_text(json.dumps(metadados, ensure_ascii=False, indent=2), encoding="utf-8")

        if destino.exists():
            shutil.rmtree(destino)
        tmp_dir.rename(destino)
    except Exception:
        if tmp_dir.exists():
            shutil.rmtree(tmp_dir, ignore_errors=True)
        raise

    print_summary(metrics, parquet_final, ano, mes)
    return 0


def validate_existing(ano: int, mes: int) -> int:
    destino = silver_partition_dir(ano, mes)
    parquet_final = destino / "dados.parquet"
    meta_final = destino / "metadados.json"

    if not parquet_final.is_file() or not meta_final.is_file():
        print(f"Erro: partição Silver {ano}-{mes:02d} não encontrada em {destino}.", file=sys.stderr)
        return 1

    paths = bronze_paths(ano, mes)
    bronze_counts = check_bronze_inputs(paths)
    metrics = collect_metrics(parquet_final, ano, mes)
    erros = validate_metrics(metrics, bronze_counts, ano, mes)
    if erros:
        print("Erros de validação:", file=sys.stderr)
        for erro in erros:
            print(f"  - {erro}", file=sys.stderr)
        return 1

    print_summary(metrics, parquet_final, ano, mes)
    return 0


def main() -> int:
    args = parse_args()
    if args.validar:
        return validate_existing(args.ano, args.mes)
    return process_silver(args.ano, args.mes, args.sobrescrever)


if __name__ == "__main__":
    raise SystemExit(main())
