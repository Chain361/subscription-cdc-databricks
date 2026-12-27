CREATE OR REFRESH MATERIALIZED VIEW plans_current
COMMENT 'Silver: every plan that exists in Postgres now'
AS SELECT
    row_id AS plan_id,
    row_json:name::string AS name,
    row_json:billing_period::string AS billing_period,
    row_json:price_cents::int AS price_cents,
    row_json:created_at::timestamp AS created_at,
    kafka_offset -- the Bronze event this row comes from
FROM changes
WHERE source_table = 'plans' AND is_newest AND op <> 'd';
