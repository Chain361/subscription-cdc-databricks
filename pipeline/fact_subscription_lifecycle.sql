-- Gold: one row per step in the life of a subscription, with what it did to MRR (monthly recurring revenue).
-- Only 'active' and 'past_due' count as paying. An annual plan counts for a twelfth of its price each month.
CREATE OR REFRESH MATERIALIZED VIEW fact_subscription_lifecycle (
    subscription_id INT,
    event_number INT COMMENT 'Counts the steps of one subscription: 1, 2, 3',
    customer_id INT,
    event_type STRING COMMENT 'opening_balance, trial_started, trial_expired, activated, upgraded, downgraded, canceled, reactivated, past_due or payment_recovered',
    changed_at TIMESTAMP COMMENT 'When Postgres saved the change, in UTC. For opening_balance, when the first copy was taken',
    from_status STRING,
    to_status STRING,
    from_plan_id INT,
    to_plan_id INT,
    mrr_delta DECIMAL(20, 10) COMMENT 'The change in MRR, in whole currency units, not cents',
    mrr DECIMAL(20, 10) COMMENT 'The MRR of this subscription after the step',
    -- The joins below give NULL when the customer, the plan or its price is missing.
    CONSTRAINT known_customer EXPECT (customer_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
    CONSTRAINT known_plan EXPECT (to_plan_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
    CONSTRAINT known_mrr EXPECT (mrr IS NOT NULL AND mrr_delta IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'Gold: one row per step in the life of a subscription, with what it did to MRR'
-- Always calculate the whole table. With an incremental refresh, rules on joined columns failed on good data:
-- a new subscription on a new plan was treated as one with an unknown plan.
REFRESH POLICY FULL
AS
WITH prices AS (
    -- Includes deleted plans: old subscriptions still need their price. A price never changes, so the newest row is enough.
    SELECT row_id AS plan_id,
        (row_json:price_cents::decimal(20, 10)
            / CASE row_json:billing_period::string WHEN 'monthly' THEN 100 WHEN 'annual' THEN 1200 END
        )::decimal(20, 10) AS monthly_price
    FROM changes
    WHERE source_table = 'plans' AND is_newest
),

customers AS (
    SELECT row_id AS customer_id FROM changes WHERE source_table = 'customers' AND is_newest -- also deleted ones
),

with_mrr AS (
    SELECT s.row_id AS subscription_id, s.lsn, s.op, s.changed_at, c.customer_id, p.plan_id,
        if(s.op = 'd', 'deleted', s.row_json:status::string) AS status,
        s.op <> 'd' AND s.row_json:status::string IN ('active', 'past_due') AS paying,
        if(paying, p.monthly_price, 0) AS mrr
    FROM changes s
    LEFT JOIN customers c ON c.customer_id = s.row_json:customer_id::int
    LEFT JOIN prices p ON p.plan_id = s.row_json:plan_id::int
    WHERE s.source_table = 'subscriptions'
),

with_previous AS (
    SELECT *,
        lag(status) OVER history AS from_status,
        lag(plan_id) OVER history AS from_plan_id,
        coalesce(lag(paying) OVER history, false) AS was_paying,
        coalesce(lag(mrr) OVER history, 0) AS from_mrr
    FROM with_mrr
    WINDOW history AS (PARTITION BY subscription_id ORDER BY lsn, if(op = 'r', 0, 1))
),

steps AS (
    -- A paying subscription moves to a plan with another monthly price.
    -- IS DISTINCT FROM keeps the row when the new price is unknown, so that known_mrr can stop it.
    SELECT subscription_id, customer_id, lsn, op, 1 AS step, changed_at,
        if(mrr > from_mrr, 'upgraded', 'downgraded') AS event_type,
        from_status, from_status AS to_status, from_plan_id, plan_id AS to_plan_id,
        mrr - from_mrr AS mrr_delta, mrr
    FROM with_previous
    WHERE paying AND was_paying AND mrr IS DISTINCT FROM from_mrr

    UNION ALL

    -- The status changes. If the price changed in the same update, the row above already holds the MRR change.
    SELECT subscription_id, customer_id, lsn, op, 2, changed_at,
        CASE
            WHEN from_status IS NULL AND op = 'r' THEN 'opening_balance'
            WHEN status = 'trial' THEN 'trial_started'
            WHEN status = 'expired' THEN 'trial_expired'
            WHEN status IN ('canceled', 'deleted') THEN 'canceled'
            WHEN was_paying THEN if(status = 'past_due', 'past_due', 'payment_recovered')
            WHEN from_status = 'canceled' THEN 'reactivated'
            ELSE 'activated'
        END,
        from_status, status, if(was_paying AND paying, plan_id, from_plan_id), plan_id,
        if(was_paying AND paying, 0, mrr - from_mrr), mrr
    FROM with_previous
    WHERE status IS DISTINCT FROM from_status
        -- Deleting a subscription that already ended is not a step in its life.
        AND NOT (status = 'deleted' AND coalesce(from_status, 'expired') IN ('expired', 'canceled'))
)

SELECT
    subscription_id,
    row_number() OVER (PARTITION BY subscription_id ORDER BY lsn, if(op = 'r', 0, 1), step) AS event_number,
    customer_id, event_type, changed_at, from_status, to_status, from_plan_id, to_plan_id,
    mrr_delta::decimal(20, 10) AS mrr_delta, mrr
FROM steps;
