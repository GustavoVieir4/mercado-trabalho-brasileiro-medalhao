SELECT
    ano,
    mes,
    ano_competencia_movimentacao,
    mes_competencia_movimentacao,
    sigla_uf,
    id_municipio,
    cnae_2_secao,
    cnae_2_subclasse,
    cbo_2002,
    tipo_movimentacao,
    saldo_movimentacao,
    salario_mensal,
    indicador_fora_prazo
FROM `basedosdados.br_me_caged.microdados_movimentacao_fora_prazo`
WHERE ano_competencia_movimentacao = @ano
  AND mes_competencia_movimentacao = @mes;
