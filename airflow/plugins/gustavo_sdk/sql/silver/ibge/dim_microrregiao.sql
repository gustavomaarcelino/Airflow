
CREATE OR REPLACE TABLE
    `ecommercegustavo-data-500420.ibge_silver.dim_microrregiao` AS

SELECT
    id,
    nome,
    mesorregiao.id AS mesorregiao_id

FROM
    `ecommercegustavo-data-500420.ibge_bronze.microrregioes`;
