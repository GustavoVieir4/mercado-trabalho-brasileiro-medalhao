-- Gold: indicadores mensais por Ocupação CBO 2002 (6 dígitos, janela oficial de 12 meses)
-- Pronto para relacionamento 1:N com a dimensão de nomes CBO no Power BI.
-- Parâmetro substituído por scripts/processar_gold.py: {silver_glob}

SELECT
    ano_competencia,
    mes_competencia,
    competencia,
    cbo_2002,
    CAST(SUM(admissao_ajustada) AS BIGINT)                                    AS admissoes,
    CAST(SUM(desligamento_ajustado) AS BIGINT)                                AS desligamentos,
    CAST(SUM(saldo_ajustado) AS BIGINT)                                       AS saldo,
    CAST(COUNT(*) FILTER (WHERE salario_admissao_valido) AS BIGINT)           AS admissoes_salario_valido,
    ROUND(SUM(salario_admissao_elegivel), 2)                                  AS soma_salario_admissao,
    ROUND(AVG(salario_admissao_elegivel), 2)                                  AS salario_medio_admissao
FROM read_parquet('{silver_glob}', hive_partitioning=False)
WHERE dentro_janela_12m
GROUP BY 1, 2, 3, 4
ORDER BY competencia, admissoes DESC;
