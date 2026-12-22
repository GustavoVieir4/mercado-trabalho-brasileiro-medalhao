-- Gold: resumo mensal nacional com reconciliação das 3 visões (sem ajuste, 12m MTE e total)
-- Parâmetro substituído por scripts/processar_gold.py: {silver_glob}

SELECT
    ano_competencia,
    mes_competencia,
    competencia,

    -- Visão oficial fechada (janela de 12 meses, padrão MTE)
    CAST(SUM(admissao_ajustada) FILTER (WHERE dentro_janela_12m) AS BIGINT)     AS admissoes,
    CAST(SUM(desligamento_ajustado) FILTER (WHERE dentro_janela_12m) AS BIGINT) AS desligamentos,
    CAST(SUM(saldo_ajustado) FILTER (WHERE dentro_janela_12m) AS BIGINT)        AS saldo,

    -- Visões de auditoria/reconciliação
    CAST(SUM(saldo_ajustado) FILTER (WHERE origem_tabela = 'movimentacao') AS BIGINT) AS saldo_sem_ajuste,
    CAST(SUM(saldo_ajustado) AS BIGINT)                                               AS saldo_ajustado_total,

    -- Numerador e denominador para média ponderada exata no Power BI (DAX)
    CAST(COUNT(*) FILTER (WHERE dentro_janela_12m AND salario_admissao_valido) AS BIGINT) AS admissoes_salario_valido,
    ROUND(SUM(salario_admissao_elegivel) FILTER (WHERE dentro_janela_12m), 2)             AS soma_salario_admissao,
    ROUND(AVG(salario_admissao_elegivel) FILTER (WHERE dentro_janela_12m), 2)             AS salario_medio_admissao,
    ROUND(MEDIAN(salario_admissao_elegivel) FILTER (WHERE dentro_janela_12m), 2)          AS salario_mediano_admissao
FROM read_parquet('{silver_glob}', hive_partitioning=False)
GROUP BY 1, 2, 3
ORDER BY competencia;
