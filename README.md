# Data Engineering | Apache Airflow & Google Cloud Platform

Plataforma de engenharia de dados desenvolvida com foco em ingestão, processamento, transformação e disponibilização de dados para análise, utilizando arquitetura Medallion.

## Visão geral

O projeto implementa pipelines de dados orquestrados pelo Apache Airflow, integrando diferentes fontes de dados e utilizando serviços do Google Cloud Platform para armazenamento e processamento.

A arquitetura é organizada em quatro camadas:

- **RAW:** armazenamento dos dados extraídos das fontes de origem.
- **BRONZE:** processamento inicial, padronização e tratamento técnico dos dados.
- **SILVER:** transformação, organização e modelagem dos dados.
- **GOLD:** disponibilização de dados estruturados para consumo analítico.

## Arquitetura

```text
Data Sources
     |
     v
Apache Airflow
     |
     v
    RAW
     |
     v
   BRONZE
     |
     v
   SILVER
     |
     v
    GOLD
     |
     v
Analytics & BI
```

## Tecnologias utilizadas

| Tecnologia | Aplicação |
|---|---|
| Python | Desenvolvimento dos pipelines |
| Apache Airflow | Orquestração dos workflows |
| Docker | Containerização do ambiente |
| Google Cloud Storage | Armazenamento dos dados |
| BigQuery | Processamento e consultas analíticas |
| SQL | Transformação e modelagem |
| PostgreSQL | Integração com bancos relacionais |
| MySQL | Integração com bancos relacionais |
| Git | Versionamento de código |

## Pipelines implementados

### 1. AdventureWorks

Pipeline de engenharia de dados utilizando PostgreSQL como fonte de dados, com processamento distribuído entre as camadas da arquitetura Medallion.

Principais etapas:
- Extração dos dados do PostgreSQL.
- Ingestão e armazenamento na camada RAW.
- Processamento e deduplicação na camada BRONZE.
- Transformação e modelagem dimensional na camada SILVER.
- Construção de estruturas analíticas na camada GOLD.

### 2. IBGE Localidades

Pipeline de ingestão e transformação de dados provenientes da API de Localidades do IBGE.

A ingestão contempla sete endpoints:

- Regiões
- Estados
- Municípios
- Mesorregiões
- Microrregiões
- Regiões Imediatas
- Regiões Intermediárias

**Camada RAW**

Recebe os dados disponibilizados pela API e os armazena no Google Cloud Storage.

**Camada BRONZE**

Realiza o processamento inicial dos dados, preparando-os para as transformações seguintes.

**Camada SILVER**

Organiza os dados em sete dimensões:

- DIM_REGIAO
- DIM_ESTADO
- DIM_MESORREGIAO
- DIM_MICRORREGIAO
- DIM_REGIAO_INTERMEDIARIA
- DIM_REGIAO_IMEDIATA
- DIM_MUNICIPIO

A modelagem considera as estruturas de divisão territorial do IBGE e seus respectivos relacionamentos.

**Camada GOLD**

Disponibiliza a tabela `obt_municipios`, uma tabela analítica desnormalizada que reúne informações dos municípios e suas respectivas classificações territoriais.

A tabela foi validada com **5.571 registros**, correspondentes a **5.571 municípios distintos**, sem municípios com estado nulo.

## Estrutura do repositório

```text
projeto-dados/
│
├── airflow/
│   ├── dags/
│   │   ├── adventureworks_ingestion.py
│   │   ├── adventureworks_silver.py
│   │   ├── adventureworks_gold.py
│   │   ├── ibge_ingestion.py
│   │   ├── ibge_silver.py
│   │   └── ibge_gold.py
│   │
│   ├── plugins/
│   │   └── gustavo_sdk/
│   │       ├── app/
│   │       ├── infrastructure/
│   │       └── sql/
│   │           ├── pipelines/
│   │           ├── silver/
│   │           └── gold/
│   │
│   └── credentials/
│
├── data/
├── debug/
├── docker/
├── .env.example
└── README.md
```

## Orquestração

Os pipelines são organizados em DAGs independentes no Apache Airflow, permitindo separar as responsabilidades de ingestão, transformação e disponibilização dos dados.

As tarefas são definidas com operadores Python e organizadas de acordo com as dependências de processamento.

## Configuração do ambiente

### Pré-requisitos

- Python
- Docker e Docker Compose
- Google Cloud Platform
- Projeto configurado no BigQuery
- Bucket no Google Cloud Storage
- Credenciais de acesso aos serviços utilizados

### Variáveis de ambiente

Configure as variáveis necessárias a partir do arquivo `.env.example`, respeitando as configurações do ambiente.

As credenciais de acesso não devem ser versionadas no repositório.

### Execução

Com o ambiente Docker configurado, inicialize os serviços do Airflow utilizando o Docker Compose:

```bash
docker compose up -d
```

Acesse a interface web do Airflow para visualizar e executar os pipelines.

## Boas práticas adotadas

- Separação de responsabilidades por camadas.
- Modularização de componentes Python.
- Reutilização de classes e funções.
- Parametrização de pipelines.
- Versionamento com Git.
- Organização das transformações SQL por camada.
- Tratamento de exceções e registro de logs.
- Separação entre ingestão e processamento analítico.

---

**Data Engineering | Python | SQL | Apache Airflow | Docker | Google Cloud Platform | BigQuery**