"""Orquestra a execução local das camadas Silver e Gold para todas as competências presentes na Bronze."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import extrair_bronze  # noqa: E402
import processar_gold  # noqa: E402
import processar_silver  # noqa: E402


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Executa Silver e Gold localmente para todas as competências completas da Bronze."
    )
    parser.add_argument(
        "--sobrescrever-silver",
        action="store_true",
        help="Reprocessa todas as partições Silver mesmo se já estiverem válidas.",
    )
    parser.add_argument(
        "--validar",
        action="store_true",
        help="Apenas valida Bronze, Silver e Gold existentes sem reprocessar.",
    )
    return parser.parse_args()


def discover_complete_bronze_competences() -> list[tuple[int, int]]:
    base = extrair_bronze.BRONZE
    candidates = extrair_bronze.discover_local_competences()
    complete: list[tuple[int, int]] = []
    for ano, mes in candidates:
        mes_str = f"{mes:02d}"
        if all((base / t / str(ano) / mes_str / "dados.parquet").is_file() for t in extrair_bronze.TABLES):
            complete.append((ano, mes))
    return complete


def main() -> int:
    args = parse_args()
    competences = discover_complete_bronze_competences()
    if not competences:
        print("Erro: nenhuma competência completa encontrada na Bronze.", file=sys.stderr)
        return 1

    print(
        f"Competências completas encontradas na Bronze ({len(competences)}): "
        + ", ".join(f"{a:04d}-{m:02d}" for a, m in competences)
    )

    for ano, mes in competences:
        if args.validar:
            rc = processar_silver.validate_existing(ano, mes)
        else:
            rc = processar_silver.process_silver(ano, mes, sobrescrever=args.sobrescrever_silver)
        if rc != 0:
            return rc

    if args.validar:
        return processar_gold.validate_gold()
    return processar_gold.process_gold()


if __name__ == "__main__":
    raise SystemExit(main())
