"""Gera e reconcilia as tabelas agregadas da camada Gold a partir da Silver."""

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
BRONZE_DIM_CBO = ROOT / "bronze" / "dim_cbo_2002" / "dados.parquet"
SILVER_DIR = ROOT / "silver" / "movimentacoes"
GOLD_DIR = ROOT / "gold"
SQL_GOLD_DIR = ROOT / "sql" / "gold"

GOLD_TABLES = (
    "resumo_mensal",
    "uf_mensal",
    "setor_mensal",
    "uf_setor_mensal",
    "cbo_mensal",
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Gera e reconcilia as tabelas da camada Gold do Novo CAGED com DuckDB."
    )
    parser.add_argument(
        "--validar",
        action="store_true",
        help="Valida e reconcilia as tabelas Gold existentes contra a Silver sem reprocessar.",
    )
    return parser.parse_args()


def discover_silver_files() -> list[Path]:
    files = sorted(SILVER_DIR.glob("*/*/dados.parquet"))
    if not files:
        raise FileNotFoundError(f"Nenhuma partição Silver encontrada em {SILVER_DIR}.")
    return files


def silver_glob_pattern() -> str:
    return (SILVER_DIR / "*" / "*" / "dados.parquet").as_posix()


def silver_reference_totals(silver_glob: str) -> dict[str, dict]:
    con = duckdb.connect()
    try:
        rows = con.execute(
            f"""
            SELECT
                STRFTIME(competencia, '%Y-%m') AS comp,
                CAST(SUM(admissao_ajustada) FILTER (WHERE dentro_janela_12m) AS BIGINT) AS adm,
                CAST(SUM(desligamento_ajustado) FILTER (WHERE dentro_janela_12m) AS BIGINT) AS desl,
                CAST(SUM(saldo_ajustado) FILTER (WHERE dentro_janela_12m) AS BIGINT) AS saldo,
                CAST(COUNT(*) FILTER (WHERE dentro_janela_12m AND salario_admissao_valido) AS BIGINT) AS n_sal,
                ROUND(SUM(salario_admissao_elegivel) FILTER (WHERE dentro_janela_12m), 2) AS soma_sal
            FROM read_parquet('{silver_glob}', hive_partitioning=False)
            GROUP BY 1
            ORDER BY 1
            """
        ).fetchall()
    finally:
        con.close()

    return {
        r[0]: {
            "admissoes": int(r[1]),
            "desligamentos": int(r[2]),
            "saldo": int(r[3]),
            "admissoes_salario_valido": int(r[4]),
            "soma_salario_admissao": float(r[5]),
        }
        for r in rows
    }


def reconcile_gold_table(table_name: str, parquet_path: Path, silver_ref: dict[str, dict]) -> tuple[dict, list[str]]:
    p = parquet_path.as_posix()
    con = duckdb.connect()
    try:
        total_rows = int(
            con.execute(f"SELECT COUNT(*) FROM read_parquet('{p}', hive_partitioning=False)").fetchone()[0]
        )
        rows = con.execute(
            f"""
            SELECT
                STRFTIME(competencia, '%Y-%m') AS comp,
                CAST(SUM(admissoes) AS BIGINT) AS adm,
                CAST(SUM(desligamentos) AS BIGINT) AS desl,
                CAST(SUM(saldo) AS BIGINT) AS saldo,
                CAST(SUM(admissoes_salario_valido) AS BIGINT) AS n_sal,
                ROUND(SUM(soma_salario_admissao), 2) AS soma_sal
            FROM read_parquet('{p}', hive_partitioning=False)
            GROUP BY 1
            ORDER BY 1
            """
        ).fetchall()
        schema_rows = con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{p}', hive_partitioning=False)"
        ).fetchall()
    finally:
        con.close()

    erros: list[str] = []
    gold_by_comp = {
        r[0]: {
            "admissoes": int(r[1]),
            "desligamentos": int(r[2]),
            "saldo": int(r[3]),
            "admissoes_salario_valido": int(r[4]),
            "soma_salario_admissao": float(r[5]),
        }
        for r in rows
    }

    if set(gold_by_comp.keys()) != set(silver_ref.keys()):
        erros.append(
            f"{table_name}: competências divergentes (Gold={sorted(gold_by_comp)} vs Silver={sorted(silver_ref)})."
        )

    for comp, ref in silver_ref.items():
        g = gold_by_comp.get(comp)
        if g is None:
            continue
        if g["admissoes"] - g["desligamentos"] != g["saldo"]:
            erros.append(f"{table_name} [{comp}]: adm - desl != saldo.")
        for campo in ("admissoes", "desligamentos", "saldo", "admissoes_salario_valido"):
            if g[campo] != ref[campo]:
                erros.append(f"{table_name} [{comp}]: {campo} Gold ({g[campo]}) != Silver ({ref[campo]}).")
        # Tolerância mínima de arredondamento de centavos por soma de grupos arredondados
        diff_sal = abs(g["soma_salario_admissao"] - ref["soma_salario_admissao"])
        if diff_sal > 5.0:
            erros.append(
                f"{table_name} [{comp}]: soma_salario_admissao Gold ({g['soma_salario_admissao']}) "
                f"diverge da Silver ({ref['soma_salario_admissao']}) em R$ {diff_sal:.2f}."
            )

    info = {
        "tabela": table_name,
        "linhas": total_rows,
        "tamanho_parquet_bytes": parquet_path.stat().st_size,
        "competencias": gold_by_comp,
        "esquema": [{"coluna": r[0], "tipo": r[1]} for r in schema_rows],
    }
    return info, erros


def print_highlights(gold_dir: Path) -> None:
    con = duckdb.connect()
    try:
        resumo = con.execute(
            f"SELECT STRFTIME(competencia, '%Y-%m'), admissoes, desligamentos, saldo, salario_medio_admissao, salario_mediano_admissao "
            f"FROM read_parquet('{(gold_dir / 'resumo_mensal' / 'dados.parquet').as_posix()}', hive_partitioning=False) ORDER BY 1"
        ).fetchall()
        top_ufs = con.execute(
            f"SELECT sigla_uf, nome_uf, SUM(saldo) AS saldo, "
            f"ROUND(SUM(soma_salario_admissao) / NULLIF(SUM(admissoes_salario_valido), 0), 2) AS sal_med "
            f"FROM read_parquet('{(gold_dir / 'uf_mensal' / 'dados.parquet').as_posix()}', hive_partitioning=False) "
            f"GROUP BY 1, 2 ORDER BY saldo DESC LIMIT 5"
        ).fetchall()
        top_cbos = con.execute(
            f"SELECT cbo_2002, ANY_VALUE(descricao_cbo) AS desc_cbo, SUM(admissoes) AS adm, SUM(saldo) AS saldo, "
            f"ROUND(SUM(soma_salario_admissao) / NULLIF(SUM(admissoes_salario_valido), 0), 2) AS sal_med "
            f"FROM read_parquet('{(gold_dir / 'cbo_mensal' / 'dados.parquet').as_posix()}', hive_partitioning=False) "
            f"GROUP BY 1 ORDER BY adm DESC LIMIT 5"
        ).fetchall()
    finally:
        con.close()

    print("\nResumo mensal (Gold — janela oficial 12m):")
    for r in resumo:
        print(
            f"  - {r[0]}: adm={r[1]:,} | desl={r[2]:,} | saldo={r[3]:+,} | "
            f"salário médio=R$ {r[4]:,.2f} (mediana=R$ {r[5]:,.2f})"
        )
    print("\nTop 5 UFs por saldo acumulado:")
    for r in top_ufs:
        print(f"  - {r[0]} ({r[1]}): saldo={r[2]:+,} | salário médio=R$ {r[3]:,.2f}")
    print("\nTop 5 CBOs por volume de admissões acumulado:")
    for r in top_cbos:
        print(f"  - {r[0]} ({r[1]}): adm={r[2]:,} | saldo={r[3]:+,} | salário médio=R$ {r[4]:,.2f}")


def build_dim_cbo_cte() -> str:
    if BRONZE_DIM_CBO.is_file():
        return (
            "    SELECT\n"
            "        LPAD(TRIM(CAST(cbo_2002 AS VARCHAR)), 6, '0') AS cbo_2002,\n"
            "        ANY_VALUE(TRIM(CAST(descricao AS VARCHAR)))   AS descricao_cbo\n"
            f"    FROM read_parquet('{BRONZE_DIM_CBO.as_posix()}', hive_partitioning=False)\n"
            "    GROUP BY 1"
        )
    return "    SELECT CAST(NULL AS VARCHAR) AS cbo_2002, CAST(NULL AS VARCHAR) AS descricao_cbo WHERE FALSE"


def process_gold() -> int:
    silver_files = discover_silver_files()
    silver_glob = silver_glob_pattern()
    silver_ref = silver_reference_totals(silver_glob)
    dim_cbo_cte = build_dim_cbo_cte()

    resultados: dict[str, dict] = {}
    erros_gerais: list[str] = []

    for table in GOLD_TABLES:
        sql_path = SQL_GOLD_DIR / f"{table}.sql"
        if not sql_path.is_file():
            raise FileNotFoundError(f"SQL da Gold não encontrado: {sql_path}")

        query = (
            sql_path.read_text(encoding="utf-8")
            .format(silver_glob=silver_glob, dim_cbo_cte=dim_cbo_cte)
            .strip()
            .rstrip(";")
        )
        destino = GOLD_DIR / table
        tmp_dir = GOLD_DIR / f".tmp_{table}_{uuid.uuid4().hex[:8]}"
        tmp_dir.mkdir(parents=True, exist_ok=False)
        tmp_parquet = tmp_dir / "dados.parquet"
        tmp_meta = tmp_dir / "metadados.json"

        try:
            con = duckdb.connect()
            try:
                con.execute(
                    f"COPY ({query}) TO '{tmp_parquet.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)"
                )
            finally:
                con.close()

            info, erros = reconcile_gold_table(table, tmp_parquet, silver_ref)
            if erros:
                erros_gerais.extend(erros)
                raise RuntimeError("Reconciliação falhou: " + "; ".join(erros))

            metadados = {
                "camada": "gold",
                "tabela": table,
                "gerado_em_utc": datetime.now(timezone.utc).isoformat(),
                "sql_origem": str(sql_path.relative_to(ROOT)).replace("\\", "/"),
                "particoes_silver_lidas": [
                    str(f.relative_to(ROOT)).replace("\\", "/") for f in silver_files
                ],
                **info,
            }
            tmp_meta.write_text(json.dumps(metadados, ensure_ascii=False, indent=2), encoding="utf-8")

            if destino.exists():
                shutil.rmtree(destino)
            tmp_dir.rename(destino)
            resultados[table] = info
        except Exception:
            if tmp_dir.exists():
                shutil.rmtree(tmp_dir, ignore_errors=True)
            raise

    print("\n=== GOLD GERADA E RECONCILIADA COM A SILVER ===")
    for table, info in resultados.items():
        print(
            f"  - gold/{table}/dados.parquet: {info['linhas']:,} linhas "
            f"({info['tamanho_parquet_bytes']:,} bytes)"
        )
    print_highlights(GOLD_DIR)
    return 0


def validate_gold() -> int:
    silver_glob = silver_glob_pattern()
    silver_ref = silver_reference_totals(silver_glob)
    erros_gerais: list[str] = []

    print("\n=== VALIDAÇÃO DA CAMADA GOLD ===")
    for table in GOLD_TABLES:
        parquet_path = GOLD_DIR / table / "dados.parquet"
        if not parquet_path.is_file():
            erros_gerais.append(f"Arquivo ausente: {parquet_path}")
            continue
        info, erros = reconcile_gold_table(table, parquet_path, silver_ref)
        erros_gerais.extend(erros)
        print(
            f"  - gold/{table}/dados.parquet: {info['linhas']:,} linhas "
            f"({info['tamanho_parquet_bytes']:,} bytes) — {'OK' if not erros else 'FALHOU'}"
        )

    if erros_gerais:
        print("\nErros encontrados:", file=sys.stderr)
        for e in erros_gerais:
            print(f"  - {e}", file=sys.stderr)
        return 1

    print_highlights(GOLD_DIR)
    return 0


def main() -> int:
    args = parse_args()
    if args.validar:
        return validate_gold()
    return process_gold()


if __name__ == "__main__":
    raise SystemExit(main())
