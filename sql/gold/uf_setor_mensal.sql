-- Gold: indicadores mensais cruzados por UF e Grande Setor (janela oficial de 12 meses)
-- Permite filtrar simultaneamente UF x Setor no Power BI mantendo média salarial ponderada exata.
-- Parâmetro substituído por scripts/processar_gold.py: {silver_glob}

SELECT
    ano_competencia,
    mes_competencia,
    competencia,
    sigla_uf,
    nome_uf,
    regiao,
    grande_setor,
    CAST(SUM(admissao_ajustada) AS BIGINT)                                    AS admissoes,
    CAST(SUM(desligamento_ajustado) AS BIGINT)                                AS desligamentos,
    CAST(SUM(saldo_ajustado) AS BIGINT)                                       AS saldo,
    CAST(COUNT(*) FILTER (WHERE salario_admissao_valido) AS BIGINT)           AS admissoes_salario_valido,
    ROUND(SUM(salario_admissao_elegivel), 2)                                  AS soma_salario_admissao,
    ROUND(AVG(salario_admissao_elegivel), 2)                                  AS salario_medio_admissao
FROM read_parquet('{silver_glob}', hive_partitioning=False)
WHERE dentro_janela_12m
GROUP BY 1, 2, 3, 4, 5, 6, 7
ORDER BY competencia, sigla_uf, grande_setor;
