CREATE OR REPLACE TABLE
    `ecommercegustavo-data-500420.ibge_silver.dim_regiao` AS

SELECT
    id,
    sigla,
    nome

FROM
    `ecommercegustavo-data-500420.ibge_bronze.regioes`;