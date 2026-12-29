
CREATE OR REPLACE TABLE
    `ecommercegustavo-data-500420.ibge_silver.DIM_REGIAO_IMEDIATA` AS

SELECT
    id,
    nome,
    regiao_intermediaria.id AS regiao_intermediaria_id

FROM
    `ecommercegustavo-data-500420.ibge_bronze.regioes-imediatas`;
