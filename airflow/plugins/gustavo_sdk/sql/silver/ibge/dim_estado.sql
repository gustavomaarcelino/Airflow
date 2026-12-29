
CREATE OR REPLACE TABLE
    `ecommercegustavo-data-500420.ibge_silver.DIM_ESTADO` AS

SELECT
    id,
    sigla,
    nome,
    regiao.id AS regiao_id

FROM
    `ecommercegustavo-data-500420.ibge_bronze.estados`;
