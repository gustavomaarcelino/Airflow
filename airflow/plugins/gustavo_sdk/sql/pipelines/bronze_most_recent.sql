
CREATE OR REPLACE TABLE `{project_id}.{system}_bronze.{table}` AS

WITH base AS (
    SELECT
        t.*,
        _FILE_NAME AS source_file,

        REGEXP_EXTRACT(
            _FILE_NAME,
            r'(\d{{8}}_\d{{6}}_\d+)\.parquet$'
        ) AS source_file_timestamp,

        CURRENT_DATE() AS ingestion_date_bronze,
        CURRENT_TIMESTAMP() AS ingestion_timestamp_bronze

    FROM `{project_id}.{system}_raw.{table}` AS t
),

dedup AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY {pk}
            ORDER BY
                source_file_timestamp DESC,
                source_file DESC
        ) AS rn
    FROM base
)

SELECT
    * EXCEPT(rn)
FROM dedup
WHERE rn = 1;
