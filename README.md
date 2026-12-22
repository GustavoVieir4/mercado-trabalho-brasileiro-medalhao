# Mercado de Trabalho Brasileiro — Arquitetura Medalhão

Projeto de portfólio de Engenharia de Dados, Análise de Dados e Business Intelligence sobre o emprego formal brasileiro.

**Status:** piloto completo da arquitetura Medalhão (Bronze, Silver e Gold) para janeiro de 2022 implementado, validado com DuckDB e reconciliado com o MTE.

## Objetivo

Construir um pipeline reproduzível, desde a extração de dados públicos até a disponibilização de indicadores para análise em Power BI.

## Perguntas de análise

- Quais UFs apresentam maior saldo de empregos formais?
- Quais setores econômicos mais contribuem para a criação líquida de vagas?
- Como evolui o salário médio nominal de admissão por UF e setor?

**Fonte:** [Base dos Dados](https://basedosdados.org/) — Novo CAGED (MTE).  
**Recorte proposto:** janeiro de 2022 a dezembro de 2025, sujeito à confirmação de cobertura e custo das consultas. Janeiro de 2022 é a única competência extraída e validada.

## Arquitetura

```mermaid
flowchart TD
    A[Base dos Dados / BigQuery] --> B[Bronze: dados brutos em Parquet]
    B --> C[Silver: tratamento e validação]
    C --> D[Gold: indicadores agregados]
    D --> E[Power BI]
```

- **Bronze:** preservar os campos extraídos, a competência e os metadados da fonte.
- **Silver:** aplicar as regras de ajustes e exclusões do Novo CAGED, padronizar tipos e validar os dados.
- **Gold:** consolidar admissões, desligamentos, saldo e salário médio de admissão por mês, UF e setor.

## Tecnologias previstas

BigQuery · SQL · Python · DuckDB · Parquet · Power BI · Git/GitHub

## Etapas

- [x] Definir tema, fonte e arquitetura.
- [x] Criar repositório e documentação inicial.
- [ ] Validar documentação, cobertura e configuração de acesso ao BigQuery.
- [x] Implementar a Bronze e validar o piloto de janeiro de 2022.
- [x] Implementar camada Silver e validar o piloto de janeiro de 2022.
- [x] Implementar camada Gold e reconciliar os indicadores do piloto de janeiro de 2022.
- [ ] Expandir Bronze/Silver/Gold para o período completo (2022–2025) após confirmar cobertura e cota.
- [ ] Automatizar e testar o pipeline.
- [ ] Construir e publicar o dashboard.

## Metodologia da Bronze

1. **Seleção da competência.** As consultas parametrizadas em `sql/` leem o Novo CAGED no BigQuery. `microdados_movimentacao` usa `ano` e `mes`. `microdados_movimentacao_fora_prazo` e `microdados_movimentacao_excluida` usam `ano_competencia_movimentacao` e `mes_competencia_movimentacao`. A consulta de excluídas também mantém o ano e o mês de declaração. [Catálogo do CAGED na Base dos Dados](https://basedosdados.org/dataset/562b56a3-0b01-4735-a049-eeac5681f056)
2. **Extração e gravação.** O script faz dry run das consultas pendentes e envia cada consulta de extração com um teto em bytes. O Python lê os resultados em páginas pela API e o PyArrow grava Parquet com compressão Zstandard, usando o esquema retornado pelo BigQuery. Os tipos, códigos, nulos e registros repetidos da fonte são preservados.
3. **Validação e publicação local.** O script confere o esquema do Parquet com o BigQuery e usa DuckDB para verificar a competência e a contagem de linhas. Cada tabela gera `bronze/<tabela>/2022/01/dados.parquet` e um `metadados.json` com origem, horário UTC, esquema, linhas, tamanho local, identificação do job e estatísticas disponíveis. A pasta definitiva só recebe os arquivos após a validação. A reexecução confere e reutiliza as partições concluídas.

## Executar a camada Bronze

### 1. Preparar Python e autenticação

No Prompt de Comando (CMD), a partir da pasta do repositório, crie o ambiente virtual com Python 3.14 de 64 bits e instale as dependências. Se `python` abrir a Microsoft Store, use o caminho do Python já instalado no lugar desse comando.

```bat
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Use a conta que tem acesso ao Sandbox do projeto `mercado-de-trabalho-brasileiro`. A biblioteca detecta as Application Default Credentials (ADC) do Google Cloud. Para manter as credenciais locais isoladas, defina `CLOUDSDK_CONFIG` neste terminal. Repita a definição da variável ao abrir outro terminal. Se ainda precisar instalar o CLI, siga a instalação oficial. [Google Cloud CLI](https://docs.cloud.google.com/sdk/docs/install-sdk) · [Configuração de ADC](https://docs.cloud.google.com/docs/authentication/set-up-adc-local-dev-environment)

```bat
set "CLOUDSDK_CONFIG=%CD%\.gcloud-config"
set "GOOGLE_CLOUD_PROJECT=mercado-de-trabalho-brasileiro"
gcloud auth application-default login --project mercado-de-trabalho-brasileiro
```

Na instalação portátil deste ambiente, substitua `gcloud` por `.\.gcloud-sdk\google-cloud-sdk\bin\gcloud.cmd`. O login abre o navegador. Se o CLI não associar automaticamente o projeto de cota, use `gcloud auth application-default set-quota-project mercado-de-trabalho-brasileiro`. Essa associação indica qual projeto fornece a cota. Execute o piloto com faturamento desativado no Sandbox. [Projeto de cota](https://docs.cloud.google.com/docs/quotas/set-quota-project) · [BigQuery Sandbox](https://docs.cloud.google.com/bigquery/docs/sandbox)

Para reproduzir o piloto em outro Sandbox, substitua o ID do projeto nos comandos e na constante `PROJECT` de `scripts/extrair_bronze.py`.

### 2. Estimar e extrair a competência

```bat
.\.venv\Scripts\python.exe scripts\extrair_bronze.py --ano 2022 --mes 1 --dry-run
.\.venv\Scripts\python.exe scripts\extrair_bronze.py --ano 2022 --mes 1
```

O primeiro comando valida as três consultas e mostra as estimativas disponíveis. O segundo extrai as partições pendentes após verificar o teto configurado. O padrão é de 10 GiB por consulta. No fluxo regular, use `--max-bytes-billed` para informar outro teto em bytes e considere a cota mensal compartilhada com as demais consultas do projeto. Se faltar uma estimativa utilizável ou se ela exceder o teto, o fluxo regular interrompe a extração. O BigQuery aplica `maximum_bytes_billed` ao job efetivo. Para especificar a região, use `--localizacao`. [Estimativas e limites do BigQuery](https://docs.cloud.google.com/bigquery/docs/best-practices-costs)

A execução abaixo foi usada no piloto. Ela exige autorização explícita e só aceita a ausência de estimativa quando o BigQuery confirma que aplicou segurança em nível de linha. Antes de extrair, o script verifica pela API do Cloud Billing que o faturamento do projeto está desativado. Essa exceção exige exatamente 10 GiB em cada consulta. Se o BigQuery rejeitar o limite ou exigir faturamento, a execução é interrompida. [Estatísticas de consultas com segurança por linha](https://docs.cloud.google.com/bigquery/docs/best-practices-row-level-security) · [Verificação de faturamento](https://docs.cloud.google.com/billing/docs/how-to/verify-billing-enabled)

```bat
.\.venv\Scripts\python.exe scripts\extrair_bronze.py --ano 2022 --mes 1 --max-bytes-billed 10737418240 --autorizar-sem-estimativa
```

### 3. Validar os Parquets

```bat
.\.venv\Scripts\python.exe scripts\extrair_bronze.py --validar
```

O comando valida os arquivos locais sem consultar o BigQuery. Em movimentações, conta admissões com `saldo_movimentacao = 1`, conta desligamentos com `saldo_movimentacao = -1` e calcula o saldo pela soma da coluna. Também compara registros, CBOs nulos e UFs distintas com a referência preliminar. `COUNT(DISTINCT sigla_uf)` conta valores não nulos, e os nulos de UF aparecem em uma contagem separada.

## Resultados dos testes

Piloto executado em 8 de dezembro de 2026 para a competência de janeiro de 2022. O DuckDB confirmou a contagem e a competência das três partições.

| Tabela | Registros | Tamanho do Parquet (bytes) |
| --- | ---: | ---: |
| Movimentações | 3.400.114 | 17.603.182 |
| Fora do prazo | 143.698 | 764.223 |
| Excluídas | 10.068 | 77.417 |
| **Total de linhas gravadas** | **3.553.880** | **18.444.822** |

Os seis valores de referência para a tabela de movimentações coincidiram com a validação local. Foram 3.400.114 registros, 1.777.646 admissões, 1.622.468 desligamentos, saldo de +155.178, zero CBOs nulos e 28 valores distintos de UF. O rótulo `UF não identificada` foi preservado em 21.417 registros. A coluna `sigla_uf` teve zero nulos.

A validação local separada retornou as mesmas contagens e a reexecução reutilizou os três Parquets existentes. Em testes com respostas simuladas, a extração foi interrompida quando faltou a autorização, quando o faturamento desativado não pôde ser confirmado ou quando o limite foi rejeitado. O parâmetro da exceção também rejeitou um teto diferente de 10 GiB.

## Limitações da Bronze

- O piloto cobre uma única competência e reflete os registros retornados pela fonte na data da extração, conforme as políticas de acesso aplicadas pelo BigQuery.
- Fora do prazo e exclusões permanecem em tabelas separadas. O total de linhas gravadas mede o volume da extração, e o saldo apresentado vem da tabela bruta de movimentações. A aplicação das regras de ajuste e a comparação com séries oficiais ajustadas pertencem à etapa Silver.
- O BigQuery ocultou a estimativa, os bytes processados e os bytes faturados para as três consultas. Esses campos aparecem como `null` nos metadados. Os tamanhos apresentados na tabela medem os Parquets locais. [Estatísticas de consultas com segurança por linha](https://docs.cloud.google.com/bigquery/docs/best-practices-row-level-security)
- O Novo CAGED descreve movimentações do emprego formal. Análises de poder de compra exigem deflacionar os salários nominais.

Os Parquets, os metadados de extração, o ambiente virtual e as credenciais ADC ficam no ambiente local. O Git versiona o código, as consultas, a documentação e as dependências declaradas.

## Metodologia da Silver

A camada Silver lê os três Parquets locais da Bronze (`movimentacao`, `fora_prazo` e `excluida`) via DuckDB ([sql/silver_movimentacoes.sql](sql/silver_movimentacoes.sql)) e gera uma tabela analítica unificada por competência em `silver/movimentacoes/<ano>/<mes>/dados.parquet` com `metadados.json`, preservando 100% dos registros brutos sem deduplicação artificial.

1. **Ajustes e exclusões do Novo CAGED.** Na Base dos Dados, `microdados_movimentacao_excluida` preserva o sinal original do evento excluído (`+1` admissão, `-1` desligamento). A Silver aplica `fator_ajuste = -1` nas exclusões e `+1` em movimentações no prazo e fora do prazo, criando `admissao_ajustada`, `desligamento_ajustado` e `saldo_ajustado` de modo que `SUM(admissao_ajustada) - SUM(desligamento_ajustado) = SUM(saldo_ajustado)`.
2. **Janela oficial de 12 meses.** A coluna booleana `dentro_janela_12m` separa ajustes declarados até 12 meses após a competência de movimentação (padrão de fechamento da série ajustada do MTE) das exclusões tardias registradas depois dessa janela.
3. **Padronização e tradução de domínios.** Códigos `cbo_2002` com 5 dígitos recebem preenchimento com zero à esquerda (`LPAD` para 6 dígitos). A consulta traduz `sigla_uf` (preservando `UF não identificada`), `cnae_2_secao` (incluindo os 5 Grandes Setores oficiais do MTE) e `tipo_movimentacao`.
4. **Elegibilidade do salário de admissão.** Para evitar distorções por erros de preenchimento (havia registros de até R$ 13,3 bilhões na Bronze), a Silver mantém `salario_mensal` original para auditoria e cria `salario_admissao_valido` e `salario_admissao_elegivel` aplicando a faixa oficial do MTE: apenas admissões (`movimentacao` e `fora_prazo`) entre `0,3` e `150` salários mínimos vigentes na competência.

### Executar e validar a camada Silver

```bat
.\.venv\Scripts\python.exe scripts\processar_silver.py --ano 2022 --mes 1
.\.venv\Scripts\python.exe scripts\processar_silver.py --ano 2022 --mes 1 --validar
```

### Resultados do piloto Silver (janeiro de 2022)

| Visão de reconciliação | Admissões | Desligamentos | Saldo |
| --- | ---: | ---: | ---: |
| Sem ajuste (somente `MOV`, divulgação original MTE) | 1.777.646 | 1.622.468 | +155.178 |
| **Ajustado 12 meses (`MOV + FOR - EXC` até 2023/01, ref. MTE)** | **1.851.906** | **1.684.637** | **+167.269** |
| Ajustado total (incluindo exclusões posteriores a 2023/01) | 1.850.587 | 1.683.157 | +167.430 |

- **Integridade:** 3.553.880 linhas gravadas em `silver/movimentacoes/2022/01/dados.parquet` (24.929.194 bytes, ZSTD), idêntico à soma das três tabelas da Bronze. Zero códigos CBO fora de 6 dígitos, zero seções CNAE ou tipos de movimentação sem tradução e `UF não identificada` preservada (22.111 registros nas três origens).
- **Salário médio de admissão elegível:** R$ 1.912,56 (mediana R$ 1.471,22 em 1.818.966 admissões válidas), corrigindo a distorção da média bruta sem filtro (R$ 4.560,19).

### Limitações conhecidas da Silver

- A projeção atual da Bronze não inclui `indicador_trabalho_intermitente`; por isso, o filtro salarial aplica a faixa oficial de 0,3 a 150 salários mínimos do MTE, mas ainda não exclui vínculos intermitentes.
- A tradução nominal das ocupações (`cbo_2002`) e municípios (`id_municipio`) será integrada como tabelas auxiliares de dimensão a partir dos diretórios da Base dos Dados.

## Metodologia da Gold

A camada Gold lê automaticamente todas as partições disponíveis em `silver/movimentacoes/*/*/dados.parquet` via DuckDB ([scripts/processar_gold.py](scripts/processar_gold.py) e `sql/gold/*.sql`) e gera cinco tabelas agregadas em `gold/<tabela>/dados.parquet` prontas para consumo no Power BI, usando a janela oficial de 12 meses do MTE (`dentro_janela_12m = TRUE`) como padrão:

| Tabela Gold | Grão | Linhas (piloto jan/2022) | Tamanho (bytes) |
| --- | --- | ---: | ---: |
| `resumo_mensal` | Competência (inclui auditoria sem ajuste, 12m e total) | 1 | 1.980 |
| `uf_mensal` | Competência × UF/Região (preserva `UF não identificada`) | 28 | 3.885 |
| `setor_mensal` | Competência × Grande Setor × Seção CNAE | 21 | 4.047 |
| `uf_setor_mensal` | Competência × UF × Grande Setor | 140 | 6.411 |
| `cbo_mensal` | Competência × CBO 2002 (6 dígitos) | 2.477 | 41.231 |

Todas as tabelas salvam `soma_salario_admissao` e `admissoes_salario_valido` (numerador e denominador) para garantir **média salarial ponderada exata** em qualquer filtro do Power BI (`DIVIDE(SUM(soma_salario_admissao), SUM(admissoes_salario_valido))`), evitando erro de média de médias. Na validação, cada tabela Gold é reconciliada contra a Silver em admissões, desligamentos, saldo, quantidade de salários válidos e soma salarial.

### Executar e validar a camada Gold

```bat
.\.venv\Scripts\python.exe scripts\processar_gold.py
.\.venv\Scripts\python.exe scripts\processar_gold.py --validar
```

## Escalar para mais competências (2022–2025) e tabela de nomes CBO

O script `scripts/extrair_bronze.py` suporta tanto um mês específico quanto intervalos entre janeiro de 2022 e dezembro de 2025, mantendo o teto de 10 GiB por consulta e a verificação de faturamento desativado no Sandbox:

```bat
.\.venv\Scripts\python.exe scripts\extrair_bronze.py --ano 2022 --mes-inicio 2 --mes-fim 12 --max-bytes-billed 10737418240 --autorizar-sem-estimativa
```

Para traduzir os códigos `cbo_2002` na tabela `gold/cbo_mensal`, baixe uma única vez o diretório oficial de ocupações (menos de 1 MiB):

```bat
.\.venv\Scripts\python.exe scripts\extrair_dim_cbo.py
```

Depois de baixar novas competências na Bronze, execute o orquestrador local para processar as partições pendentes da Silver e atualizar todas as tabelas Gold reconciliadas em uma única chamada:

```bat
.\.venv\Scripts\python.exe scripts\executar_pipeline.py
.\.venv\Scripts\python.exe scripts\executar_pipeline.py --validar
```
