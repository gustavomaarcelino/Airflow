
CREATE OR REPLACE TABLE
    `ecommercegustavo-data-500420.ibge_silver.DIM_MUNICIPIO` AS

SELECT
    id,
    nome,
    microrregiao.id AS microrregiao_id,
    regiao_imediata.id AS regiao_imediata_id

FROM
    `ecommercegustavo-data-500420.ibge_bronze.municipios`;
