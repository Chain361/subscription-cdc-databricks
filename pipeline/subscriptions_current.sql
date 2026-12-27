CREATE OR REFRESH MATERIALIZED VIEW subscriptions_current (
    -- The joins below give NULL when the customer or plan does not exist.
    CONSTRAINT known_customer EXPECT (customer_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
    CONSTRAINT known_plan EXPECT (plan_id IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'Silver: every subscription that exists in Postgres now, with its plan and status'
-- Always calculate the whole table. With an incremental refresh, the rules above failed on good data:
-- a new subscription on a new plan was treated as one with an unknown plan.
REFRESH POLICY FULL
AS SELECT
    s.row_id AS subscription_id,
    c.customer_id,
    p.plan_id,
    s.row_json:status::string AS status,
    s.row_json:created_at::timestamp AS created_at,
    s.row_json:updated_at::timestamp AS updated_at,
    s.kafka_offset -- the Bronze event this row comes from
FROM changes s
LEFT JOIN customers_current c ON c.customer_id = s.row_json:customer_id::int
LEFT JOIN plans_current p ON p.plan_id = s.row_json:plan_id::int
WHERE s.source_table = 'subscriptions' AND s.is_newest AND s.op <> 'd';
