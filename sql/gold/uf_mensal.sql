-- Gold: indicadores mensais por UF e Região (janela oficial de 12 meses)
-- Preserva explicitamente 'UF não identificada' para manter a soma igual ao total Brasil.
-- Parâmetro substituído por scripts/processar_gold.py: {silver_glob}

SELECT
    ano_competencia,
    mes_competencia,
    competencia,
    sigla_uf,
    nome_uf,
    regiao,
    CAST(SUM(admissao_ajustada) AS BIGINT)                                    AS admissoes,
    CAST(SUM(desligamento_ajustado) AS BIGINT)                                AS desligamentos,
    CAST(SUM(saldo_ajustado) AS BIGINT)                                       AS saldo,
    CAST(COUNT(*) FILTER (WHERE salario_admissao_valido) AS BIGINT)           AS admissoes_salario_valido,
    ROUND(SUM(salario_admissao_elegivel), 2)                                  AS soma_salario_admissao,
    ROUND(AVG(salario_admissao_elegivel), 2)                                  AS salario_medio_admissao,
    ROUND(MEDIAN(salario_admissao_elegivel), 2)                               AS salario_mediano_admissao
FROM read_parquet('{silver_glob}', hive_partitioning=False)
WHERE dentro_janela_12m
GROUP BY 1, 2, 3, 4, 5, 6
ORDER BY competencia, saldo DESC;
