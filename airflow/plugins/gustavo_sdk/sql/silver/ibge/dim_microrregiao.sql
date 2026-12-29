
CREATE OR REPLACE TABLE
    `ecommercegustavo-data-500420.ibge_silver.DIM_MICRORREGIAO` AS

SELECT
    id,
    nome,
    mesorregiao.id AS mesorregiao_id

FROM
    `ecommercegustavo-data-500420.ibge_bronze.microrregioes`;
