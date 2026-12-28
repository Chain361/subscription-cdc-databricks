-- Silver: the newest version of every subscription. A deleted one stays, marked, so an old event that arrives late cannot bring it back.
CREATE OR REFRESH STREAMING TABLE subscriptions
COMMENT 'Silver: every subscription that ever existed, also deleted ones';

CREATE TEMPORARY VIEW subscription_changes
AS
SELECT
    row_id AS subscription_id,
    row_json:customer_id::int AS customer_id,
    row_json:plan_id::int AS plan_id,
    row_json:status::string AS status,
    row_json:created_at::timestamp AS created_at,
    row_json:updated_at::timestamp AS updated_at,
    kafka_offset, -- the Bronze event this row comes from
    op = 'd' AS is_deleted,
    position
FROM STREAM(changes)
WHERE source_table = 'subscriptions' AND problem IS NULL;

CREATE FLOW subscriptions_flow AS AUTO CDC INTO subscriptions
FROM STREAM(subscription_changes)
KEYS (subscription_id)
SEQUENCE BY position
COLUMNS * EXCEPT (position)
STORED AS SCD TYPE 1;

CREATE VIEW subscriptions_current
COMMENT 'Silver: every subscription that exists in Postgres now'
AS
SELECT * EXCEPT (is_deleted) FROM subscriptions WHERE NOT is_deleted;
