
CREATE OR REPLACE TABLE
    `ecommercegustavo-data-500420.ibge_silver.dim_regiao_imediata` AS

SELECT
    id,
    nome,
    regiao_intermediaria.id AS regiao_intermediaria_id

FROM
    `ecommercegustavo-data-500420.ibge_bronze.regioes-imediatas`;
