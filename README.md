# Plataforma de Dados AdventureWorks — Airflow, GCS e BigQuery

Projeto pessoal de engenharia de dados que constrói um pipeline de ponta a ponta a partir de uma base PostgreSQL (AdventureWorks), usando Apache Airflow para orquestração, Google Cloud Storage como data lake e BigQuery como data warehouse, com arquitetura em camadas (raw/bronze, silver e gold).

## Arquitetura

```mermaid
flowchart LR
    A[PostgreSQL<br/>AdventureWorks] -->|Apache Airflow| B[Google Cloud Storage<br/>CSV particionado por data]
    B --> C[BigQuery<br/>raw / bronze]
    C --> D[BigQuery<br/>silver: fatos e dimensões]
    D --> E[BigQuery<br/>gold: tabelas OBT]
```

## Como o pipeline funciona

1. **Ingestão:** 8 tabelas da base AdventureWorks são extraídas do PostgreSQL e gravadas em CSV no Google Cloud Storage, particionadas por data no padrão Hive (`ano=/mes=/dia=`).
2. **Raw/Bronze:** os arquivos são carregados no BigQuery com coluna de data de ingestão; a camada bronze deduplica os registros mantendo o mais recente por chave primária.
3. **Silver:** modelagem dimensional em SQL, com fatos de vendas, compras e produção e dimensões de cliente, produto e fornecedor.
4. **Gold:** tabelas analíticas consolidadas (one big table — OBT) de vendas, compras e produção, prontas para análise e BI.

As DAGs são disparadas manualmente (`schedule=None`), com retries e tags configurados.

## Tecnologias

- Python e Apache Airflow
- PostgreSQL e MySQL
- Google Cloud Storage e BigQuery (GCP)
- SQL e modelagem dimensional
- Docker e Docker Compose
- Arquitetura Medallion (raw/bronze, silver, gold)

## Estrutura do repositório

```text
airflow/
  dags/       DAGs de ingestão, silver e gold
  docker/     arquivos Docker Compose do ambiente
  plugins/
    gustavo_sdk/  SDK reutilizável em Python (clients, logging, SQL silver/gold)
```

## Como rodar

1. Copie `.env.example` para `.env` e preencha as variáveis do seu ambiente. Nunca commite o `.env` nem credenciais reais.
2. Configure a credencial de service account do GCP fora do repositório.
3. Suba o ambiente com Docker Compose.
4. Dispare manualmente as DAGs de ingestão, silver e gold, nessa ordem, pela UI do Airflow.

## Autor

Gustavo Marcelino — estudante de Análise e Desenvolvimento de Sistemas, com foco em Engenharia de Dados.
