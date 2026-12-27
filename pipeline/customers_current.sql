CREATE OR REFRESH MATERIALIZED VIEW customers_current
COMMENT 'Silver: every customer that exists in Postgres now'
AS SELECT
    row_id AS customer_id,
    row_json:name::string AS name,
    row_json:email::string AS email,
    row_json:country::string AS country,
    row_json:created_at::timestamp AS created_at,
    row_json:updated_at::timestamp AS updated_at,
    kafka_offset -- the Bronze event this row comes from
FROM changes
WHERE source_table = 'customers' AND is_newest AND op <> 'd';
