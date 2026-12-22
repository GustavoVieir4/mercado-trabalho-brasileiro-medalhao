-- Transformação da camada Silver — Novo CAGED (DuckDB SQL)
-- Combina as três origens da Bronze (movimentacao, fora_prazo e excluida)
-- de uma mesma competência, aplica o sinal de ajuste nas exclusões,
-- padroniza códigos, traduz tabelas de domínio e marca elegibilidade salarial.
--
-- Parâmetros substituídos pelo script Python (scripts/processar_silver.py):
--   {path_mov}, {path_for}, {path_exc}

WITH salario_minimo_ref AS (
    -- Valores nominais oficiais do salário mínimo nacional (2022 a 2025)
    -- Usados no filtro oficial do MTE para salário médio de admissão (0,3 a 150 SM)
    SELECT * FROM (VALUES
        (2022,  1, 1212.00), (2022,  2, 1212.00), (2022,  3, 1212.00), (2022,  4, 1212.00),
        (2022,  5, 1212.00), (2022,  6, 1212.00), (2022,  7, 1212.00), (2022,  8, 1212.00),
        (2022,  9, 1212.00), (2022, 10, 1212.00), (2022, 11, 1212.00), (2022, 12, 1212.00),
        (2023,  1, 1302.00), (2023,  2, 1302.00), (2023,  3, 1302.00), (2023,  4, 1302.00),
        (2023,  5, 1320.00), (2023,  6, 1320.00), (2023,  7, 1320.00), (2023,  8, 1320.00),
        (2023,  9, 1320.00), (2023, 10, 1320.00), (2023, 11, 1320.00), (2023, 12, 1320.00),
        (2024,  1, 1412.00), (2024,  2, 1412.00), (2024,  3, 1412.00), (2024,  4, 1412.00),
        (2024,  5, 1412.00), (2024,  6, 1412.00), (2024,  7, 1412.00), (2024,  8, 1412.00),
        (2024,  9, 1412.00), (2024, 10, 1412.00), (2024, 11, 1412.00), (2024, 12, 1412.00),
        (2025,  1, 1518.00), (2025,  2, 1518.00), (2025,  3, 1518.00), (2025,  4, 1518.00),
        (2025,  5, 1518.00), (2025,  6, 1518.00), (2025,  7, 1518.00), (2025,  8, 1518.00),
        (2025,  9, 1518.00), (2025, 10, 1518.00), (2025, 11, 1518.00), (2025, 12, 1518.00)
    ) AS t(ano, mes, salario_minimo)
),

dim_uf AS (
    SELECT * FROM (VALUES
        ('AC', 'Acre',                'Norte'),
        ('AL', 'Alagoas',             'Nordeste'),
        ('AM', 'Amazonas',            'Norte'),
        ('AP', 'Amapá',               'Norte'),
        ('BA', 'Bahia',               'Nordeste'),
        ('CE', 'Ceará',               'Nordeste'),
        ('DF', 'Distrito Federal',    'Centro-Oeste'),
        ('ES', 'Espírito Santo',      'Sudeste'),
        ('GO', 'Goiás',               'Centro-Oeste'),
        ('MA', 'Maranhão',            'Nordeste'),
        ('MG', 'Minas Gerais',        'Sudeste'),
        ('MS', 'Mato Grosso do Sul',  'Centro-Oeste'),
        ('MT', 'Mato Grosso',         'Centro-Oeste'),
        ('PA', 'Pará',                'Norte'),
        ('PB', 'Paraíba',             'Nordeste'),
        ('PE', 'Pernambuco',          'Nordeste'),
        ('PI', 'Piauí',               'Nordeste'),
        ('PR', 'Paraná',              'Sul'),
        ('RJ', 'Rio de Janeiro',      'Sudeste'),
        ('RN', 'Rio Grande do Norte', 'Nordeste'),
        ('RO', 'Rondônia',            'Norte'),
        ('RR', 'Roraima',             'Norte'),
        ('RS', 'Rio Grande do Sul',   'Sul'),
        ('SC', 'Santa Catarina',      'Sul'),
        ('SE', 'Sergipe',             'Nordeste'),
        ('SP', 'São Paulo',           'Sudeste'),
        ('TO', 'Tocantins',           'Norte'),
        ('UF não identificada', 'UF não identificada', 'Não identificada')
    ) AS t(sigla_uf, nome_uf, regiao)
),

dim_cnae_secao AS (
    SELECT * FROM (VALUES
        ('A', 'Agricultura, pecuária, produção florestal, pesca e aquicultura',              'Agropecuária'),
        ('B', 'Indústrias extrativas',                                                       'Indústria'),
        ('C', 'Indústrias de transformação',                                                 'Indústria'),
        ('D', 'Eletricidade e gás',                                                          'Indústria'),
        ('E', 'Água, esgoto, atividades de gestão de resíduos e descontaminação',            'Indústria'),
        ('F', 'Construção',                                                                  'Construção'),
        ('G', 'Comércio; reparação de veículos automotores e motocicletas',                  'Comércio'),
        ('H', 'Transporte, armazenagem e correio',                                           'Serviços'),
        ('I', 'Alojamento e alimentação',                                                    'Serviços'),
        ('J', 'Informação e comunicação',                                                    'Serviços'),
        ('K', 'Atividades financeiras, de seguros e serviços relacionados',                  'Serviços'),
        ('L', 'Atividades imobiliárias',                                                     'Serviços'),
        ('M', 'Atividades profissionais, científicas e técnicas',                            'Serviços'),
        ('N', 'Atividades administrativas e serviços complementares',                        'Serviços'),
        ('O', 'Administração pública, defesa e seguridade social',                           'Serviços'),
        ('P', 'Educação',                                                                    'Serviços'),
        ('Q', 'Saúde humana e serviços sociais',                                             'Serviços'),
        ('R', 'Artes, cultura, esporte e recreação',                                         'Serviços'),
        ('S', 'Outras atividades de serviços',                                               'Serviços'),
        ('T', 'Serviços domésticos',                                                         'Serviços'),
        ('U', 'Organismos internacionais e outras instituições extraterritoriais',           'Serviços'),
        ('Z', 'Não identificado',                                                            'Não identificado')
    ) AS t(cnae_2_secao, descricao_cnae_secao, grande_setor)
),

dim_tipo_movimentacao AS (
    SELECT * FROM (VALUES
        ('10', 'Admissão por primeiro emprego'),
        ('20', 'Admissão por reemprego'),
        ('25', 'Admissão por contrato a prazo determinado'),
        ('31', 'Desligamento por demissão sem justa causa'),
        ('32', 'Desligamento por demissão com justa causa'),
        ('33', 'Desligamento por culpa recíproca'),
        ('35', 'Admissão por reintegração'),
        ('40', 'Desligamento a pedido'),
        ('43', 'Término de contrato de trabalho por prazo determinado'),
        ('45', 'Desligamento por término de contrato'),
        ('50', 'Desligamento por aposentadoria'),
        ('60', 'Desligamento por morte'),
        ('70', 'Admissão por transferência'),
        ('80', 'Desligamento por transferência'),
        ('90', 'Desligamento por acordo entre empregado e empregador'),
        ('97', 'Admissão de tipo ignorado'),
        ('98', 'Desligamento de tipo ignorado')
    ) AS t(tipo_movimentacao, descricao_tipo_movimentacao)
),

uniao_bronze AS (
    -- 1) Movimentações declaradas no prazo (CAGEDMOV)
    SELECT
        'movimentacao'                 AS origem_tabela,
        CAST(ano AS INTEGER)           AS ano_competencia,
        CAST(mes AS INTEGER)           AS mes_competencia,
        CAST(ano AS INTEGER)           AS ano_arquivo,
        CAST(mes AS INTEGER)           AS mes_arquivo,
        CAST(ano AS INTEGER)           AS ano_declaracao,
        CAST(mes AS INTEGER)           AS mes_declaracao,
        TRIM(sigla_uf)                 AS sigla_uf,
        TRIM(id_municipio)             AS id_municipio,
        UPPER(TRIM(cnae_2_secao))      AS cnae_2_secao,
        TRIM(cnae_2_subclasse)         AS cnae_2_subclasse,
        LPAD(TRIM(cbo_2002), 6, '0')   AS cbo_2002,
        TRIM(tipo_movimentacao)        AS tipo_movimentacao,
        CAST(saldo_movimentacao AS INTEGER)   AS saldo_original,
        CAST(1 AS INTEGER)                    AS fator_ajuste,
        CAST(salario_mensal AS DOUBLE)        AS salario_mensal,
        CAST(indicador_fora_prazo AS INTEGER) AS indicador_fora_prazo,
        CAST(0 AS INTEGER)                    AS indicador_exclusao
    FROM read_parquet('{path_mov}', hive_partitioning=False)

    UNION ALL

    -- 2) Movimentações declaradas fora do prazo (CAGEDFOR)
    SELECT
        'fora_prazo'                                  AS origem_tabela,
        CAST(ano_competencia_movimentacao AS INTEGER) AS ano_competencia,
        CAST(mes_competencia_movimentacao AS INTEGER) AS mes_competencia,
        CAST(ano AS INTEGER)                          AS ano_arquivo,
        CAST(mes AS INTEGER)                          AS mes_arquivo,
        CAST(ano AS INTEGER)                          AS ano_declaracao,
        CAST(mes AS INTEGER)                          AS mes_declaracao,
        TRIM(sigla_uf)                                AS sigla_uf,
        TRIM(id_municipio)                            AS id_municipio,
        UPPER(TRIM(cnae_2_secao))                     AS cnae_2_secao,
        TRIM(cnae_2_subclasse)                        AS cnae_2_subclasse,
        LPAD(TRIM(cbo_2002), 6, '0')                  AS cbo_2002,
        TRIM(tipo_movimentacao)                       AS tipo_movimentacao,
        CAST(saldo_movimentacao AS INTEGER)           AS saldo_original,
        CAST(1 AS INTEGER)                            AS fator_ajuste,
        CAST(salario_mensal AS DOUBLE)                AS salario_mensal,
        CAST(indicador_fora_prazo AS INTEGER)         AS indicador_fora_prazo,
        CAST(0 AS INTEGER)                            AS indicador_exclusao
    FROM read_parquet('{path_for}', hive_partitioning=False)

    UNION ALL

    -- 3) Movimentações excluídas / retificadas (CAGEDEXC)
    -- Na Base dos Dados, saldo_movimentacao preserva o sinal do evento original
    -- (+1 para admissão excluída, -1 para desligamento excluído), exigindo fator_ajuste = -1.
    SELECT
        'excluida'                                    AS origem_tabela,
        CAST(ano_competencia_movimentacao AS INTEGER) AS ano_competencia,
        CAST(mes_competencia_movimentacao AS INTEGER) AS mes_competencia,
        CAST(ano AS INTEGER)                          AS ano_arquivo,
        CAST(mes AS INTEGER)                          AS mes_arquivo,
        CAST(ano_declaracao_movimentacao AS INTEGER)  AS ano_declaracao,
        CAST(mes_declaracao_movimentacao AS INTEGER)  AS mes_declaracao,
        TRIM(sigla_uf)                                AS sigla_uf,
        TRIM(id_municipio)                            AS id_municipio,
        UPPER(TRIM(cnae_2_secao))                     AS cnae_2_secao,
        TRIM(cnae_2_subclasse)                        AS cnae_2_subclasse,
        LPAD(TRIM(cbo_2002), 6, '0')                  AS cbo_2002,
        TRIM(tipo_movimentacao)                       AS tipo_movimentacao,
        CAST(saldo_movimentacao AS INTEGER)           AS saldo_original,
        CAST(-1 AS INTEGER)                           AS fator_ajuste,
        CAST(salario_mensal AS DOUBLE)                AS salario_mensal,
        CAST(indicador_fora_prazo AS INTEGER)         AS indicador_fora_prazo,
        CAST(indicador_exclusao AS INTEGER)           AS indicador_exclusao
    FROM read_parquet('{path_exc}', hive_partitioning=False)
)

SELECT
    u.origem_tabela,
    u.ano_competencia,
    u.mes_competencia,
    MAKE_DATE(u.ano_competencia, u.mes_competencia, 1) AS competencia,
    u.ano_arquivo,
    u.mes_arquivo,
    u.ano_declaracao,
    u.mes_declaracao,
    ((u.ano_arquivo * 12 + u.mes_arquivo) - (u.ano_competencia * 12 + u.mes_competencia)) <= 12
        AS dentro_janela_12m,

    -- Geografia (preserva explicitamente 'UF não identificada')
    COALESCE(u.sigla_uf, 'UF não identificada')        AS sigla_uf,
    COALESCE(uf.nome_uf, 'UF não identificada')        AS nome_uf,
    COALESCE(uf.regiao, 'Não identificada')            AS regiao,
    u.id_municipio,

    -- Atividade econômica (CNAE 2.0) e ocupação (CBO 2002 padronizado em 6 dígitos)
    u.cnae_2_secao,
    COALESCE(cs.descricao_cnae_secao, 'Não identificada') AS descricao_cnae_secao,
    COALESCE(cs.grande_setor, 'Não identificado')         AS grande_setor,
    u.cnae_2_subclasse,
    u.cbo_2002,

    -- Tipo de movimentação
    u.tipo_movimentacao,
    COALESCE(tm.descricao_tipo_movimentacao, 'Não identificado') AS descricao_tipo_movimentacao,

    -- Métricas de fluxo ajustado (soma de admissao_ajustada - soma de desligamento_ajustado = soma de saldo_ajustado)
    u.saldo_original,
    u.fator_ajuste,
    u.saldo_original * u.fator_ajuste AS saldo_ajustado,
    CASE
        WHEN u.saldo_original = 1 THEN u.fator_ajuste
        ELSE 0
    END AS admissao_ajustada,
    CASE
        WHEN u.saldo_original = -1 THEN u.fator_ajuste
        ELSE 0
    END AS desligamento_ajustado,

    -- Indicadores de controle da fonte
    u.indicador_fora_prazo,
    u.indicador_exclusao,

    -- Salário nominal e elegibilidade segundo faixa oficial do MTE (0,3 a 150 salários mínimos)
    u.salario_mensal,
    sm.salario_minimo AS salario_minimo_referencia,
    (
        u.origem_tabela IN ('movimentacao', 'fora_prazo')
        AND u.saldo_original = 1
        AND u.salario_mensal IS NOT NULL
        AND sm.salario_minimo IS NOT NULL
        AND u.salario_mensal >= (0.3 * sm.salario_minimo)
        AND u.salario_mensal <= (150.0 * sm.salario_minimo)
    ) AS salario_admissao_valido,
    CASE
        WHEN u.origem_tabela IN ('movimentacao', 'fora_prazo')
         AND u.saldo_original = 1
         AND u.salario_mensal IS NOT NULL
         AND sm.salario_minimo IS NOT NULL
         AND u.salario_mensal >= (0.3 * sm.salario_minimo)
         AND u.salario_mensal <= (150.0 * sm.salario_minimo)
        THEN u.salario_mensal
        ELSE NULL
    END AS salario_admissao_elegivel
FROM uniao_bronze AS u
LEFT JOIN salario_minimo_ref AS sm
    ON u.ano_competencia = sm.ano
   AND u.mes_competencia = sm.mes
LEFT JOIN dim_uf AS uf
    ON COALESCE(u.sigla_uf, 'UF não identificada') = uf.sigla_uf
LEFT JOIN dim_cnae_secao AS cs
    ON u.cnae_2_secao = cs.cnae_2_secao
LEFT JOIN dim_tipo_movimentacao AS tm
    ON u.tipo_movimentacao = tm.tipo_movimentacao;
