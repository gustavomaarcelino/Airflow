CREATE OR REPLACE TABLE
    `ecommercegustavo-data-500420.ibge_silver.DIM_REGIAO` AS

SELECT
    id,
    sigla,
    nome

FROM
    `ecommercegustavo-data-500420.ibge_bronze.regioes`;