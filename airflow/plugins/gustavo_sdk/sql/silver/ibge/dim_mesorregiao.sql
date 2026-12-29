
CREATE OR REPLACE TABLE
    `ecommercegustavo-data-500420.ibge_silver.DIM_MESORREGIAO` AS

SELECT
    id,
    nome,
    UF.id AS estado_id

FROM
    `ecommercegustavo-data-500420.ibge_bronze.mesorregioes`;
