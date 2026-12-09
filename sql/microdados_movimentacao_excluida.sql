SELECT
    ano,
    mes,
    ano_competencia_movimentacao,
    mes_competencia_movimentacao,
    ano_declaracao_movimentacao,
    mes_declaracao_movimentacao,
    sigla_uf,
    id_municipio,
    cnae_2_secao,
    cnae_2_subclasse,
    cbo_2002,
    tipo_movimentacao,
    saldo_movimentacao,
    salario_mensal,
    indicador_exclusao,
    indicador_fora_prazo
FROM `basedosdados.br_me_caged.microdados_movimentacao_excluida`
WHERE ano_competencia_movimentacao = @ano
  AND mes_competencia_movimentacao = @mes;
