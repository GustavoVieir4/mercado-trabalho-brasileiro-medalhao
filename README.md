# Mercado de Trabalho Brasileiro — Arquitetura Medalhão

Projeto de portfólio de Engenharia de Dados, Análise de Dados e Business Intelligence sobre o emprego formal brasileiro.

**Status:** planejamento e configuração inicial. Nenhum indicador foi calculado ainda.

## Objetivo

Construir um pipeline reproduzível, desde a extração de dados públicos até a disponibilização de indicadores para análise em Power BI.

## Perguntas de análise

- Quais UFs apresentam maior saldo de empregos formais?
- Quais setores econômicos mais contribuem para a criação líquida de vagas?
- Como evolui o salário médio nominal de admissão por UF e setor?

**Fonte:** [Base dos Dados](https://basedosdados.org/) — Novo CAGED (MTE).  
**Recorte proposto:** janeiro de 2022 a dezembro de 2025, sujeito à confirmação de cobertura e custo das consultas. A extração começará com um mês de teste.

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
- [ ] Implementar camada Bronze.
- [ ] Implementar camada Silver.
- [ ] Implementar camada Gold e reconciliar os indicadores.
- [ ] Automatizar e testar o pipeline.
- [ ] Construir e publicar o dashboard.

## Limitações e cuidados

O Novo CAGED mede movimentações do emprego formal, não desemprego ou o mercado de trabalho inteiro. O salário nominal não mede ganho real. Os resultados deverão respeitar as regras oficiais de ajustes e exclusões e ser comparados a publicações de referência da mesma versão.

Credenciais, bases volumosas e arquivos locais de dados não serão versionados. A execução e as instruções de reprodução serão documentadas à medida que as etapas forem implementadas.
