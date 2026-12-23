# Mercado de Trabalho Brasileiro — Arquitetura Medalhão (Novo CAGED 2022–2025)

Projeto de portfólio de Engenharia de Dados, Análise de Dados e Business Intelligence sobre o emprego formal brasileiro, da extração dos microdados públicos no BigQuery até um dashboard interativo publicado no Power BI.

**Status:** concluído (48 competências mensais: janeiro de 2022 a dezembro de 2025, 190,7 milhões de registros processados).

- **Dashboard interativo (Power BI Service):** [Abrir painel público](https://app.powerbi.com/view?r=eyJrIjoiZDE0NDAxZWItM2UyZS00NTI5LThlZjQtM2ZkODAxNThlODI1IiwidCI6IjdiZjAxYzZhLWU2ZmItNDIxYS1iYmIyLWI5MGMzZWE4NjhmNyJ9)
- **Fonte oficial:** [Base dos Dados — Novo CAGED (MTE)](https://basedosdados.org/dataset/562b56a3-0b01-4735-a049-eeac5681f056) e diretório oficial de ocupações CBO 2002 (`basedosdados.br_bd_diretorios_brasil.cbo_2002`).

---

## Perguntas de análise

1. Quais UFs apresentam maior saldo de empregos formais e como ele evolui ao longo do tempo?
2. Quais setores econômicos (CNAE / Grandes Setores) mais contribuem para a criação líquida de vagas?
3. Como evolui o salário médio nominal de admissão por UF e setor?
4. Quais ocupações (CBO 2002) concentram mais admissões e quais oferecem os maiores salários médios de admissão?

---

## Arquitetura do pipeline

```mermaid
flowchart LR
    A["Base dos Dados / BigQuery\n(MOV, FOR, EXC + CBO 2002)"] --> B["Bronze\n48 meses brutos em Parquet\n(ZSTD + metadados.json)"]
    B --> C["Silver (DuckDB)\n190,7M registros limpos,\najustados e traduzidos"]
    C --> D["Gold (DuckDB)\n5 tabelas agregadas\n(2,09 MB no total)"]
    D --> E["Power BI (PBIP / PBIX)\nModelo Estrela + DAX\n+ 4 páginas interativas"]
```

**Tecnologias utilizadas:** BigQuery · GoogleSQL · Python · DuckDB · PyArrow / Parquet (ZSTD) · Power BI (TMDL / PBIR / DAX) · Git / GitHub

---

## Principais resultados (2022–2025 — série ajustada 12m MTE)

### Evolução anual nacional

| Ano | Meses | Admissões | Desligamentos | Saldo | Salário médio nominal de admissão |
| --- | ---: | ---: | ---: | ---: | ---: |
| **2022** | 12 | 22.732.870 | 20.721.734 | **+2.011.136** | R$ 1.916,91 |
| **2023** | 12 | 23.304.507 | 21.851.595 | **+1.452.912** | R$ 2.022,08 |
| **2024** | 12 | 25.611.260 | 23.934.529 | **+1.676.731** | R$ 2.145,37 |
| **2025** | 12 | 26.634.228 | 25.361.092 | **+1.273.136** | R$ 2.274,07 |
| **Total (2022–2025)** | **48** | **98.282.865** | **91.868.950** | **+6.413.915** | **R$ 2.098,39** |

### Saldo acumulado por Grande Setor (2022–2025)

| Grande Setor | Admissões | Desligamentos | Saldo | Salário médio de admissão |
| --- | ---: | ---: | ---: | ---: |
| **Serviços** | 45.905.653 | 42.224.287 | **+3.681.366** | R$ 2.183,68 |
| **Comércio** | 23.074.449 | 21.860.140 | **+1.214.309** | R$ 1.844,82 |
| **Indústria** | 14.848.837 | 14.025.922 | **+822.915** | R$ 2.198,00 |
| **Construção** | 9.494.119 | 8.951.061 | **+543.058** | R$ 2.234,58 |
| **Agropecuária** | 4.959.261 | 4.807.121 | **+152.140** | R$ 1.901,49 |
| Não identificado (`Z`) | 546 | 419 | +127 | R$ 2.025,42 |

### Destaques regionais e ocupacionais (2022–2025)

- **Top 5 UFs por saldo acumulado:** São Paulo (`+1.705.569`), Rio de Janeiro (`+586.763`), Minas Gerais (`+532.330`), Paraná (`+412.940`) e Bahia (`+373.046`).
- **Top 5 ocupações (CBO 2002) por volume de admissões:** Vendedor de Comércio Varejista (`4.889.893`), Faxineiro (`4.841.391`), Alimentador de Linha de Produção (`4.684.822`), Auxiliar de Escritório (`3.399.737`) e Servente de Obras (`3.292.211`).
- **Sazonalidade consistente:** em todos os quatro anos, dezembro apresentou forte saldo negativo (`-455,7 mil` em dez/2022, `-452,0 mil` em dez/2023, `-555,4 mil` em dez/2024 e `-631,9 mil` em dez/2025), refletindo o encerramento de contratos temporários de fim de ano.

---

## Metodologia das camadas

### 1. Camada Bronze (`scripts/extrair_bronze.py` e `scripts/extrair_dim_cbo.py`)
- Extrai em lotes mensais (2022–2025) as três tabelas oficiais do Novo CAGED (`microdados_movimentacao`, `microdados_movimentacao_fora_prazo` e `microdados_movimentacao_excluida`) via SQL parametrizado em `sql/`, preservando tipos, nulos, códigos e registros idênticos da fonte.
- Aplica controle rígido de custos no BigQuery Sandbox (teto de 10 GiB por consulta, verificação de `billingEnabled=false` via Cloud Billing API quando há ocultação de estimativa por segurança em nível de linha), gravação atômica em Parquet ZSTD + `metadados.json`, retomada automática e validação de contagem/competência no DuckDB.
- Extrai o diretório oficial de ocupações CBO 2002 (`2.849` ocupações) em `bronze/dim_cbo_2002/dados.parquet`.

### 2. Camada Silver (`sql/silver_movimentacoes.sql` e `scripts/processar_silver.py`)
- Unifica as três origens de cada competência em `silver/movimentacoes/<ano>/<mes>/dados.parquet` sem deduplicação artificial (**190.767.179** registros totais nos 48 meses).
- **Regras oficiais de ajustes do MTE:** na Base dos Dados, `microdados_movimentacao_excluida` preserva o sinal original do evento excluído (`+1` admissão, `-1` desligamento). A Silver aplica `fator_ajuste = -1` nas exclusões (`MOV + FOR − EXC`) e marca `dentro_janela_12m` (ajustes declarados até 12 meses após a competência). No piloto de janeiro/2022, o saldo sem ajuste (`+155.178`) e o saldo ajustado 12m (`+167.269`) bateram exatamente na unidade com a publicação oficial do MTE.
- **Padronização e traduções:** preenche zeros à esquerda em `cbo_2002` (`LPAD` para 6 dígitos), traduz UFs/Regiões (preservando `UF não identificada`), seções CNAE (`A`–`U` e `Z` como `Não identificado`), 5 Grandes Setores do MTE e tipos de movimentação.
- **Elegibilidade salarial:** aplica a faixa oficial do MTE (`0,3` a `150` salários mínimos vigentes na competência, apenas admissões de `MOV` e `FOR`), removendo distorções grosseiras da fonte (como registros de até R$ 13,3 bilhões na Bronze) e mantendo `salario_mensal` original para auditoria.

### 3. Camada Gold (`sql/gold/*.sql`, `scripts/processar_gold.py` e `scripts/executar_pipeline.py`)
- Lê automaticamente todas as partições da Silver e gera **5 tabelas agregadas (2,09 MB no total)** usando a janela oficial de 12 meses do MTE:

| Tabela Gold | Grão | Linhas (2022–2025) | Tamanho |
| --- | --- | ---: | ---: |
| `resumo_mensal` | Competência (inclui auditoria sem ajuste, 12m e total) | 48 | 4,4 KB |
| `uf_mensal` | Competência × UF / Região (preserva `UF não identificada`) | 1.344 | 36,6 KB |
| `setor_mensal` | Competência × Grande Setor × Seção CNAE | 1.055 | 28,7 KB |
| `uf_setor_mensal` | Competência × UF × Grande Setor | 7.047 | 140,3 KB |
| `cbo_mensal` | Competência × CBO 2002 (com descrição traduzida) | 119.214 | 1,98 MB |

- Todas as tabelas preservam `soma_salario_admissao` e `admissoes_salario_valido` (numerador e denominador) para garantir **média salarial ponderada exata** em qualquer combinação de filtros no Power BI, e são reconciliadas automaticamente contra a Silver.

### 4. Dashboard Power BI (`dashboard/`)
- Modelo Estrela em TMDL (`DIM_CALENDARIO`, `DIM_UF`, `DIM_SETOR`, 9 relacionamentos 1:N e 20 medidas DAX organizadas em `_Medidas`) com tema customizado ([tema_caged.json](dashboard/tema_caged.json)) e 4 páginas:
  1. **Visão Geral:** KPIs principais, evolução mensal do saldo (verde/vermelho), saldo por Grande Setor, evolução do salário médio nominal e Top 10 UFs.
  2. **Estados e Setores:** saldo e salário médio por UF, Top 12 Seções CNAE e detalhamento cruzado UF × Grande Setor.
  3. **Ocupações (CBO):** Top 15 ocupações por admissões, Top 15 maiores salários médios (piso mínimo de 1.000 admissões no período) e tabela completa pesquisável.
  4. **Metodologia e Auditoria:** reconciliação visual e tabular entre saldo sem ajuste (`MOV`), série oficial ajustada de 12 meses (MTE) e acumulado total, além das notas técnicas do pipeline.

---

## Como reproduzir

### 1. Preparar Python e autenticação Google Cloud (CMD no Windows)

```bat
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
set "CLOUDSDK_CONFIG=%CD%\.gcloud-config"
set "GOOGLE_CLOUD_PROJECT=mercado-de-trabalho-brasileiro"
gcloud auth application-default login --project mercado-de-trabalho-brasileiro
```

### 2. Extrair diretório CBO e competências na Bronze

```bat
.\.venv\Scripts\python.exe scripts\extrair_dim_cbo.py
.\.venv\Scripts\python.exe scripts\extrair_bronze.py --ano-inicio 2022 --mes-inicio 1 --ano-fim 2025 --mes-fim 12 --max-bytes-billed 10737418240 --autorizar-sem-estimativa
```

### 3. Processar Silver e Gold em lote e validar reconciliação

```bat
.\.venv\Scripts\python.exe scripts\executar_pipeline.py
.\.venv\Scripts\python.exe scripts\executar_pipeline.py --validar
```

---

## Limitações conhecidas

- O Novo CAGED registra apenas **movimentações do emprego formal celetista (CLT)** — não mede informalidade, MEI, servidores estatutários nem taxa de desemprego.
- O saldo mensal representa **fluxo líquido de vagas**, não o estoque total de vínculos ativos.
- Os salários apresentados são **nominais** (não deflacionados pelo INPC).
- A projeção atual da Bronze não inclui `indicador_trabalho_intermitente`; o filtro salarial aplica a faixa oficial de 0,3 a 150 salários mínimos do MTE, mas não exclui vínculos intermitentes.
- A categoria `UF não identificada` (e `cnae_2_secao = 'Z'`) é preservada para manter a consistência dos totais nacionais.
- Microdados locais (`bronze/`, `silver/`, `gold/`), ambiente virtual e credenciais ADC permanecem fora do Git via `.gitignore`.
