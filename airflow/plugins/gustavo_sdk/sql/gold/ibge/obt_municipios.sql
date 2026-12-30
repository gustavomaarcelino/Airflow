
CREATE OR REPLACE TABLE
    `ecommercegustavo-data-500420.ibge_gold.obt_municipios` AS

SELECT
    municipio.id AS municipio_id,
    municipio.nome AS municipio_nome,

    microrregiao.id AS microrregiao_id,
    microrregiao.nome AS microrregiao_nome,

    mesorregiao.id AS mesorregiao_id,
    mesorregiao.nome AS mesorregiao_nome,

    estado.id AS estado_id,
    estado.sigla AS estado_sigla,
    estado.nome AS estado_nome,

    regiao.id AS regiao_id,
    regiao.sigla AS regiao_sigla,
    regiao.nome AS regiao_nome,

    regiao_imediata.id AS regiao_imediata_id,
    regiao_imediata.nome AS regiao_imediata_nome,

    regiao_intermediaria.id AS regiao_intermediaria_id,
    regiao_intermediaria.nome AS regiao_intermediaria_nome

FROM
    `ecommercegustavo-data-500420.ibge_silver.dim_municipio` AS municipio

LEFT JOIN
    `ecommercegustavo-data-500420.ibge_silver.dim_microrregiao` AS microrregiao
    ON municipio.microrregiao_id = microrregiao.id

LEFT JOIN
    `ecommercegustavo-data-500420.ibge_silver.dim_mesorregiao` AS mesorregiao
    ON microrregiao.mesorregiao_id = mesorregiao.id

LEFT JOIN
    `ecommercegustavo-data-500420.ibge_silver.dim_estado` AS estado_antigo
    ON mesorregiao.estado_id = estado_antigo.id

LEFT JOIN
    `ecommercegustavo-data-500420.ibge_silver.dim_regiao_imediata` AS regiao_imediata
    ON municipio.regiao_imediata_id = regiao_imediata.id

LEFT JOIN
    `ecommercegustavo-data-500420.ibge_silver.dim_regiao_intermediaria` AS regiao_intermediaria
    ON regiao_imediata.regiao_intermediaria_id = regiao_intermediaria.id

LEFT JOIN
    `ecommercegustavo-data-500420.ibge_silver.dim_estado` AS estado_2017
    ON regiao_intermediaria.estado_id = estado_2017.id

LEFT JOIN
    `ecommercegustavo-data-500420.ibge_silver.dim_estado` AS estado
    ON estado.id = COALESCE(
        estado_antigo.id,
        estado_2017.id
    )

LEFT JOIN
    `ecommercegustavo-data-500420.ibge_silver.dim_regiao` AS regiao
    ON estado.regiao_id = regiao.id;
