-- Silver: the newest version of every plan. A deleted one stays, marked, so an old event that arrives late cannot bring it back.
CREATE OR REFRESH STREAMING TABLE plans
COMMENT 'Silver: every plan that ever existed, also deleted ones';

CREATE TEMPORARY VIEW plan_changes
AS
SELECT
    row_id AS plan_id,
    row_json:name::string AS name,
    row_json:billing_period::string AS billing_period,
    row_json:price_cents::int AS price_cents,
    row_json:created_at::timestamp AS created_at,
    kafka_offset, -- the Bronze event this row comes from
    op = 'd' AS is_deleted,
    position
FROM STREAM(changes)
WHERE source_table = 'plans' AND problem IS NULL;

CREATE FLOW plans_flow AS AUTO CDC INTO plans
FROM STREAM(plan_changes)
KEYS (plan_id)
SEQUENCE BY position
COLUMNS * EXCEPT (position)
STORED AS SCD TYPE 1;

CREATE VIEW plans_current
COMMENT 'Silver: every plan that exists in Postgres now'
AS
SELECT * EXCEPT (is_deleted) FROM plans WHERE NOT is_deleted;
