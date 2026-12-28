-- Unpacks every event and says what is wrong with it, if anything. Not stored: each table below reads new events through this view.
--
-- "position" is the order of the changes of one row: the place in the Postgres log (LSN), because a replay puts old changes
-- at new Kafka offsets. The same row at the same LSN is either
--   * a snapshot copy ('r') and the first real change after it: the real change is newer, or
--   * the same change twice: the lowest offset wins, so a replay changes nothing.
CREATE TEMPORARY VIEW changes
AS
WITH events AS (
    SELECT
        event:source.table::string AS source_table,
        event:op::string AS op,
        event:source.lsn::bigint AS lsn,
        timestamp_millis(event:source.ts_ms::bigint) AS changed_at,
        event:before::string AS old_json,
        if(event:op::string = 'd', event:before, event:after)::string AS row_json, -- a delete has no "after"
        kafka_offset, event, file_name
    FROM STREAM raw_events WITH (SKIPCHANGECOMMITS) -- a bad event can be deleted from raw_events by hand
),

keyed AS (
    SELECT *,
        CASE source_table
            WHEN 'customers' THEN row_json:customer_id
            WHEN 'subscriptions' THEN row_json:subscription_id
            WHEN 'plans' THEN row_json:plan_id
        END::int AS row_id
    FROM events
)

SELECT *,
    struct(lsn, if(op = 'r', 0, 1) AS after_snapshot, -kafka_offset AS first_copy) AS position,
    CASE
        WHEN row_id IS NULL OR lsn IS NULL OR changed_at IS NULL OR coalesce(op, '') NOT IN ('r', 'c', 'u', 'd')
            OR (op = 'u' AND old_json IS NULL) THEN 'incomplete_event'
        WHEN source_table = 'subscriptions' AND (row_json:customer_id IS NULL OR row_json:plan_id IS NULL) THEN 'incomplete_event'
        -- The MRR rules only know these values. A new one needs a decision first: how does it count?
        WHEN source_table = 'subscriptions' AND coalesce(row_json:status::string, '')
            NOT IN ('trial', 'active', 'past_due', 'expired', 'canceled') THEN 'unknown_status'
        WHEN source_table = 'plans' AND (row_json:price_cents IS NULL
            OR coalesce(row_json:billing_period::string, '') NOT IN ('monthly', 'annual')) THEN 'unknown_price'
    END AS problem
FROM keyed;
