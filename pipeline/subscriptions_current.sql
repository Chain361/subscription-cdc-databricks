CREATE OR REFRESH MATERIALIZED VIEW subscriptions_current (
    -- Only that they are filled in. Gold's rules check that the customer and plan really exist.
    CONSTRAINT known_customer EXPECT (customer_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
    CONSTRAINT known_plan EXPECT (plan_id IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'Silver: every subscription that exists in Postgres now, with its plan and status'
AS SELECT
    row_id AS subscription_id,
    row_json:customer_id::int AS customer_id,
    row_json:plan_id::int AS plan_id,
    row_json:status::string AS status,
    row_json:created_at::timestamp AS created_at,
    row_json:updated_at::timestamp AS updated_at,
    kafka_offset -- the Bronze event this row comes from
FROM changes
WHERE source_table = 'subscriptions' AND is_newest AND op <> 'd';
