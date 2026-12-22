-- Gold: indicadores mensais por Ocupação CBO 2002 (6 dígitos, janela oficial de 12 meses)
-- Quando bronze/dim_cbo_2002/dados.parquet estiver disponível, traz automaticamente a descrição da ocupação.
-- Parâmetros substituídos por scripts/processar_gold.py: {silver_glob}, {dim_cbo_cte}

WITH dim_cbo AS (
{dim_cbo_cte}
)
SELECT
    s.ano_competencia,
    s.mes_competencia,
    s.competencia,
    s.cbo_2002,
    COALESCE(d.descricao_cbo, 'Descrição não carregada')                       AS descricao_cbo,
    CAST(SUM(s.admissao_ajustada) AS BIGINT)                                   AS admissoes,
    CAST(SUM(s.desligamento_ajustado) AS BIGINT)                               AS desligamentos,
    CAST(SUM(s.saldo_ajustado) AS BIGINT)                                      AS saldo,
    CAST(COUNT(*) FILTER (WHERE s.salario_admissao_valido) AS BIGINT)          AS admissoes_salario_valido,
    ROUND(SUM(s.salario_admissao_elegivel), 2)                                 AS soma_salario_admissao,
    ROUND(AVG(s.salario_admissao_elegivel), 2)                                 AS salario_medio_admissao
FROM read_parquet('{silver_glob}', hive_partitioning=False) AS s
LEFT JOIN dim_cbo AS d
    ON s.cbo_2002 = d.cbo_2002
WHERE s.dentro_janela_12m
GROUP BY 1, 2, 3, 4, 5
ORDER BY s.competencia, admissoes DESC;
