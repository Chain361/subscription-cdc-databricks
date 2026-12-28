-- Gold: one row per step in the life of a subscription, with what it did to MRR (monthly recurring revenue).
--
-- lifecycle_steps is made from one event at a time: an event holds the row before and after the change, so no history is needed.
-- One event can be two steps: first the plan changes, then the status. The same event again has the same key, so it changes nothing.
CREATE OR REFRESH STREAMING TABLE lifecycle_steps
COMMENT 'Gold: every step in the life of a subscription, without prices. Use fact_subscription_lifecycle';

CREATE TEMPORARY VIEW lifecycle_step_changes
AS
WITH subscription_events AS (
    SELECT row_id AS subscription_id, lsn, op, changed_at, position,
        row_json:customer_id::int AS customer_id,
        old_json:status::string AS old_status,
        if(op = 'd', 'deleted', row_json:status::string) AS new_status,
        old_json:plan_id::int AS old_plan_id,
        row_json:plan_id::int AS new_plan_id,
        coalesce(old_status IN ('active', 'past_due'), false) AND new_status IN ('active', 'past_due') AS keeps_paying,
        explode(array(1, 2)) AS step
    FROM STREAM(changes)
    WHERE source_table = 'subscriptions' AND problem IS NULL
)

SELECT subscription_id, lsn, op = 'r' AS is_snapshot, step, customer_id, changed_at,
    CASE
        WHEN step = 1 THEN 'plan_changed' -- the prices decide if it is an upgrade, see the view below
        WHEN op = 'r' THEN 'opening_balance'
        WHEN new_status = 'trial' THEN 'trial_started'
        WHEN new_status = 'expired' THEN 'trial_expired'
        WHEN new_status IN ('canceled', 'deleted') THEN 'canceled'
        WHEN keeps_paying THEN if(new_status = 'past_due', 'past_due', 'payment_recovered')
        WHEN old_status = 'canceled' THEN 'reactivated'
        ELSE 'activated'
    END AS event_type,
    old_status AS from_status,
    if(step = 1, old_status, new_status) AS to_status,
    if(step = 2 AND keeps_paying, new_plan_id, old_plan_id) AS from_plan_id, -- step 1 already moved it to the new plan
    new_plan_id AS to_plan_id,
    position
FROM subscription_events
WHERE (step = 1 AND keeps_paying AND old_plan_id <> new_plan_id)
    OR (step = 2 AND new_status IS DISTINCT FROM old_status
        -- Deleting a subscription that already ended is not a step in its life.
        AND NOT (new_status = 'deleted' AND old_status IN ('expired', 'canceled')));

CREATE FLOW lifecycle_steps_flow AS AUTO CDC INTO lifecycle_steps
FROM STREAM(lifecycle_step_changes)
KEYS (subscription_id, lsn, is_snapshot, step)
SEQUENCE BY position
COLUMNS * EXCEPT (position)
STORED AS SCD TYPE 1;

-- Adds the MRR when someone asks. Only 'active' and 'past_due' count as paying. An annual plan counts for a twelfth of its price.
-- mrr and mrr_delta are NULL when the price is not there: sum() skips those, so count them too.
CREATE VIEW fact_subscription_lifecycle
COMMENT 'Gold: one row per step in the life of a subscription, with what it did to MRR. MRR is in whole currency units, not cents'
AS
WITH prices AS (
    -- Includes deleted plans: old subscriptions still need their price. A price never changes, so the newest row is enough.
    SELECT plan_id,
        (price_cents::decimal(20, 10) / CASE billing_period WHEN 'monthly' THEN 100 WHEN 'annual' THEN 1200 END
        )::decimal(20, 10) AS monthly_price
    FROM plans
),

steps AS (
    -- A snapshot of a subscription we already know (Debezium started again) is not a step.
    SELECT * FROM lifecycle_steps
    QUALIFY NOT is_snapshot OR row_number() OVER (PARTITION BY subscription_id ORDER BY lsn, if(is_snapshot, 0, 1), step) = 1
),

with_mrr AS (
    SELECT s.*,
        if(coalesce(s.from_status, '') IN ('active', 'past_due'), old.monthly_price, 0)::decimal(20, 10) AS from_mrr,
        if(s.to_status IN ('active', 'past_due'), new.monthly_price, 0)::decimal(20, 10) AS mrr
    FROM steps s
    LEFT JOIN prices old ON old.plan_id = s.from_plan_id
    LEFT JOIN prices new ON new.plan_id = s.to_plan_id
)

SELECT
    subscription_id,
    row_number() OVER (PARTITION BY subscription_id ORDER BY lsn, if(is_snapshot, 0, 1), step) AS event_number,
    customer_id,
    CASE WHEN event_type <> 'plan_changed' THEN event_type WHEN mrr > from_mrr THEN 'upgraded' WHEN mrr < from_mrr THEN 'downgraded'
        ELSE event_type END AS event_type,
    changed_at, from_status, to_status, from_plan_id, to_plan_id,
    (mrr - from_mrr)::decimal(20, 10) AS mrr_delta,
    mrr
FROM with_mrr
-- Moving to a plan with the same monthly price is not a step.
WHERE event_type <> 'plan_changed' OR mrr IS DISTINCT FROM from_mrr;
