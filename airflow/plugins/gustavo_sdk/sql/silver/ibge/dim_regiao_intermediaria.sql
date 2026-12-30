
CREATE OR REPLACE TABLE
    `ecommercegustavo-data-500420.ibge_silver.dim_regiao_intermediaria` AS

SELECT
    id,
    nome,
    UF.id AS estado_id

FROM
    `ecommercegustavo-data-500420.ibge_bronze.regioes-intermediarias`;
