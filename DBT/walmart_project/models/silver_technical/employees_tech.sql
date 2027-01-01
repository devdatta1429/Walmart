{{
    config(
        materialized = "incremental",
        unique_key = "employee_id"
    )
}}

SELECT
    *,
    current_timestamp() AS processed_at

FROM {{ source('walmart_databricks', 'employees') }}


    where updated_timestamp > (
        SELECT COALESCE(
        SELECT
            COALESCE(
                MAX(updated_timestamp),
                CAST('1900-01-01' AS TIMESTAMP)
            )ROM {{ this }}
    )

{% endif %}

