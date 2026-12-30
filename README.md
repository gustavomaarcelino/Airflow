# Plataforma de Dados — Apache Airflow & Google Cloud

Plataforma de engenharia de dados para ingestão, processamento e modelagem
analítica de múltiplas fontes, orquestrada com **Apache Airflow** e construída
sobre **Google Cloud Storage** e **BigQuery**, seguindo a arquitetura
**Medallion** (RAW → Bronze → Silver → Gold).

A plataforma integra fontes relacionais e APIs REST em um fluxo padronizado de
ingestão, com deduplicação, modelagem dimensional e tabelas analíticas
desnormalizadas (OBT) prontas para consumo.

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.9-017CEE?logo=apacheairflow&logoColor=white)
![Google Cloud](https://img.shields.io/badge/Google%20Cloud-GCS%20%7C%20BigQuery-4285F4?logo=googlecloud&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)

---

## Destaques

- **2 fontes integradas** — banco relacional (PostgreSQL) e API REST pública
  (IBGE), no mesmo padrão de ingestão e modelagem
- **Arquitetura Medallion completa** — landing em Parquet particionado, RAW,
  Bronze com deduplicação, Silver dimensional e Gold analítica
- **6 DAGs** organizadas por pipeline e camada, com reprocessamento
  independente de cada etapa
- **Modelagem territorial validada** — 5.571 municípios na tabela Gold, sem
  duplicidades e sem estado nulo
- **SDK interno reutilizável** — clientes de integração, jobs e SQL versionado
  separados da orquestração

## Sumário

- [Visão geral](#visão-geral)
- [Arquitetura](#arquitetura)
- [Pipelines](#pipelines)
- [Modelagem territorial (IBGE)](#modelagem-territorial-ibge)
- [Qualidade e validação](#qualidade-e-validação)
- [Orquestração](#orquestração)
- [Estrutura do repositório](#estrutura-do-repositório)
- [Tecnologias](#tecnologias)
- [Como executar](#como-executar)
- [Decisões de engenharia](#decisões-de-engenharia)
- [Evoluções planejadas](#evoluções-planejadas)

## Visão geral

| Pipeline | Fonte | Tipo | Saída analítica |
|---|---|---|---|
| **AdventureWorks** | PostgreSQL | Banco relacional (8 tabelas) | Fatos, dimensões e OBTs de vendas, compras e produção |
| **IBGE Localidades** | API REST do IBGE | 7 endpoints territoriais | 7 dimensões territoriais e OBT de municípios |

Os dois pipelines compartilham a mesma infraestrutura de ingestão e as mesmas
convenções de camadas, particionamento e deduplicação — novas fontes entram
reutilizando os componentes existentes.

## Arquitetura

```mermaid
flowchart LR
    subgraph Fontes
        PG[(PostgreSQL<br/>AdventureWorks)]
        API[API IBGE<br/>Localidades]
        MY[(MySQL)]
    end

    AF[Apache Airflow<br/>orquestração]

    subgraph GCS[Google Cloud Storage]
        RAW_L[Landing<br/>Parquet particionado<br/>por data - Hive]
    end

    subgraph BQ[BigQuery]
        RAW[RAW<br/>external tables]
        BRONZE[BRONZE<br/>deduplicação<br/>registro mais recente]
        SILVER[SILVER<br/>modelagem<br/>dimensional]
        GOLD[GOLD<br/>OBTs analíticas]
    end

    PG --> AF
    API --> AF
    MY --> AF
    AF --> RAW_L
    RAW_L --> RAW --> BRONZE --> SILVER --> GOLD
    GOLD --> BI[Analytics & BI]
```

### Camadas

- **Landing (GCS)** — arquivos Parquet particionados por data no padrão Hive
  (`partition_year=/partition_month=/partition_day=`), preservando o dado como
  extraído da fonte.
- **RAW (BigQuery)** — external tables sobre os arquivos do GCS, com schema
  inferido do Parquet e evolução de schema tratada na criação da tabela.
- **BRONZE** — deduplicação por chave primária, mantendo o registro mais
  recente de cada chave, com colunas de auditoria de ingestão
  (arquivo de origem e timestamps).
- **SILVER** — modelagem dimensional: fatos e dimensões com chaves e
  relacionamentos explícitos, transformações em SQL versionado.
- **GOLD** — tabelas analíticas desnormalizadas (One Big Table), orientadas
  ao consumo direto por ferramentas de análise e BI, sem joins pesados para
  quem consome.

## Pipelines

### AdventureWorks (PostgreSQL → BigQuery)

Ingestão de 8 tabelas do AdventureWorks (clientes, produtos, pedidos de venda,
itens de venda, pedidos de compra, itens de compra, fornecedores e ordens de
produção), com processamento completo nas quatro camadas:

- **Silver:** `fato_vendas`, `fato_compras`, `fato_producao`,
  `dim_cliente`, `dim_produto`, `dim_fornecedor`
- **Gold:** `obt_vendas`, `obt_compras`, `obt_producao`

### IBGE Localidades (API REST → BigQuery)

Ingestão dos 7 endpoints da
[API de Localidades do IBGE](https://servicodados.ibge.gov.br/api/docs/localidades):
regiões, estados, municípios, mesorregiões, microrregiões, regiões imediatas e
regiões intermediárias.

- **Ingestão:** cliente HTTP dedicado com validação de resposta, timeout e
  normalização recursiva dos nomes de campos (incluindo objetos aninhados)
  para compatibilidade com o BigQuery; gravação em Parquet particionado.
- **Silver:** 7 dimensões territoriais (`dim_regiao`, `dim_estado`,
  `dim_mesorregiao`, `dim_microrregiao`, `dim_regiao_intermediaria`,
  `dim_regiao_imediata`, `dim_municipio`), com os relacionamentos hierárquicos
  extraídos dos objetos aninhados da API.
- **Gold:** `obt_municipios` — visão analítica desnormalizada de cada
  município com suas classificações territoriais. A modelagem reconcilia as
  duas divisões territoriais do IBGE (mesorregião/microrregião e a divisão de
  2017, regiões intermediárias/imediatas) em uma única linha por município.
- **Validação:** tabela Gold conferida com **5.571 registros**, correspondentes
  a **5.571 municípios distintos**, sem municípios com estado nulo.

## Modelagem territorial (IBGE)

A Silver organiza a hierarquia territorial brasileira em dimensões
relacionadas, extraindo as chaves dos objetos aninhados retornados pela API:

```mermaid
erDiagram
    DIM_REGIAO ||--o{ DIM_ESTADO : "contém"
    DIM_ESTADO ||--o{ DIM_MESORREGIAO : "contém"
    DIM_MESORREGIAO ||--o{ DIM_MICRORREGIAO : "contém"
    DIM_ESTADO ||--o{ DIM_REGIAO_INTERMEDIARIA : "contém"
    DIM_REGIAO_INTERMEDIARIA ||--o{ DIM_REGIAO_IMEDIATA : "contém"
    DIM_MICRORREGIAO ||--o{ DIM_MUNICIPIO : "contém"
    DIM_REGIAO_IMEDIATA ||--o{ DIM_MUNICIPIO : "contém"
```

A Gold (`obt_municipios`) consolida as duas divisões territoriais — a clássica
(mesorregião/microrregião) e a de 2017 (região intermediária/imediata) — em uma
única linha por município, com município, microrregião, mesorregião, estado,
região, região imediata e região intermediária lado a lado para consumo
analítico direto.

## Qualidade e validação

| Verificação | Resultado |
|---|---|
| Registros na Gold (`obt_municipios`) | 5.571 |
| Municípios distintos | 5.571 (sem duplicidade) |
| Municípios com estado nulo | 0 |
| Deduplicação na Bronze | Registro mais recente por chave primária |
| Validação de resposta da API | Tipo, estrutura e conteúdo conferidos antes da gravação |
| Reprocessamento | Idempotente (`CREATE OR REPLACE` nas camadas analíticas) |

## Orquestração

Cada pipeline é dividido em DAGs independentes por responsabilidade
(ingestão, Silver e Gold), permitindo reprocessar uma camada sem repetir as
anteriores:

| DAG | Responsabilidade |
|---|---|
| `adventureworks_ingestion` | Extração do PostgreSQL, landing, RAW e Bronze |
| `adventureworks_silver` | Fatos e dimensões do AdventureWorks |
| `adventureworks_gold` | OBTs de vendas, compras e produção |
| `ibge_ingestion` | 7 endpoints da API → landing, RAW e Bronze (TaskGroups por endpoint) |
| `ibge_silver` | 7 dimensões territoriais, com dependências hierárquicas entre tasks |
| `ibge_gold` | OBT de municípios |

As DAGs são executadas sob demanda (`schedule=None`, `catchup=False`),
modelo adequado a cargas completas de referência, e as transformações são
idempotentes (`CREATE OR REPLACE`), permitindo reexecução segura.

## Estrutura do repositório

```text
.
├── airflow/
│   ├── dags/                       # DAGs por pipeline e camada
│   ├── docker/                     # Docker Compose (Airflow, PostgreSQL, MySQL)
│   └── plugins/
│       └── gustavo_sdk/
│           ├── app/
│           │   ├── airflow_functions.py
│           │   └── jobs/           # Jobs de ingestão e pipelines por camada
│           ├── infrastructure/
│           │   ├── common/         # Configuração e utilitários
│           │   └── integration/    # Clientes: PostgreSQL, MySQL, GCP, IBGE
│           └── sql/
│               ├── pipelines/      # SQL de RAW e Bronze
│               ├── silver/         # Modelagem dimensional
│               └── gold/           # Tabelas analíticas (OBT)
├── .env.example
└── README.md
```

O código é organizado como um SDK interno reutilizável (`gustavo_sdk`), com
separação entre aplicação (jobs e DAGs), infraestrutura (clientes e
configuração) e transformações SQL versionadas por camada.

## Tecnologias

| Tecnologia | Aplicação |
|---|---|
| Python | Pipelines, clientes de integração e SDK interno |
| Apache Airflow 2.9 | Orquestração dos workflows |
| Google Cloud Storage | Landing zone em Parquet particionado |
| BigQuery | Processamento e modelagem analítica |
| SQL | Transformações Silver e Gold |
| PostgreSQL / MySQL | Fontes relacionais |
| Docker Compose | Ambiente local reproduzível |
| Parquet / PyArrow | Formato e schema dos arquivos de landing |

## Como executar

### Pré-requisitos

- Docker e Docker Compose
- Projeto no Google Cloud com BigQuery e um bucket no Cloud Storage
- Service account com acesso ao bucket e ao BigQuery

### Configuração

1. Copie `.env.example` para `.env` e preencha as variáveis do ambiente.
2. No Airflow, crie a conexão `gcp_default` com as credenciais da service
   account do Google Cloud. Credenciais nunca são versionadas no repositório
   (`.gitignore` cobre `.env`, `credentials/` e arquivos JSON de chave).

### Subir o ambiente

```bash
cd airflow/docker
docker compose up -d
```

Acesse a interface web do Airflow, ative as DAGs desejadas e execute na ordem:
ingestão → Silver → Gold.

## Decisões de engenharia

- **Parquet + particionamento Hive** na landing: formato colunar eficiente e
  leitura seletiva por data no BigQuery.
- **External tables na RAW**: o dado bruto permanece no GCS, sem custo de
  armazenamento duplicado, e o schema acompanha a evolução dos arquivos.
- **Deduplicação "most recent" na Bronze**: reingestões e reprocessamentos não
  duplicam registros; vale sempre a versão mais recente de cada chave.
- **SQL versionado por camada**: transformações revisáveis em pull request,
  separadas do código de orquestração.
- **SDK interno reutilizável**: clientes de banco, GCP e API isolados da
  lógica dos pipelines, com logging e tratamento de exceções padronizados.
- **Validação de entrada na borda**: o cliente da API valida tipo, estrutura e
  conteúdo da resposta antes de qualquer gravação.

## Evoluções planejadas

- Testes automatizados (unitários e de qualidade de dados) e CI
- Parametrização completa de projeto e datasets via variáveis de ambiente
- Agendamento recorrente e alertas de falha/freshness
- Camada de consumo em BI sobre as tabelas Gold

---

**Gustavo Marcelino** · [LinkedIn](https://www.linkedin.com/in/gustavo-marcelino-5a3a873a7) · [GitHub](https://github.com/gustavomaarcelino)

*Data Engineering · Python · SQL · Apache Airflow · Docker · Google Cloud Platform · BigQuery*
