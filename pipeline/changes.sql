-- Every change of every row in the three Postgres tables, once. Silver and Gold both read this table,
-- so they use the same order and always show the same moment.
--
-- The order is the position in the Postgres log (LSN), because a replay puts old changes at new Kafka offsets.
-- The same row at the same LSN is either
--   * the same change twice: keep the lowest offset, so a replay changes nothing, or
--   * a snapshot copy ('r') and the first real change after it: the real change is newer.
CREATE OR REFRESH MATERIALIZED VIEW changes (
    -- One bad event stops Silver and Gold too, so they keep their last good version.
    CONSTRAINT complete_event EXPECT (row_id IS NOT NULL AND lsn IS NOT NULL AND changed_at IS NOT NULL
        AND op IS NOT NULL AND op IN ('r', 'c', 'u', 'd')) ON VIOLATION FAIL UPDATE,
    -- The MRR rules only know these statuses. A new one needs a decision first: does it count as paying?
    CONSTRAINT known_status EXPECT (source_table <> 'subscriptions' OR coalesce(row_json:status, '')
        IN ('trial', 'active', 'past_due', 'expired', 'canceled')) ON VIOLATION FAIL UPDATE
)
COMMENT 'Every change from Postgres once, without the repeats that raw_events can hold'
AS
WITH events AS (
    SELECT
        event:source.table::string AS source_table,
        event:op::string AS op,
        event:source.lsn::bigint AS lsn,
        timestamp_millis(event:source.ts_ms::bigint) AS changed_at,
        kafka_offset,
        if(event:op::string = 'd', event:before, event:after)::string AS row_json -- a delete has no "after"
    FROM raw_events
),

keyed AS (
    SELECT *,
        CASE source_table
            WHEN 'customers' THEN row_json:customer_id
            WHEN 'subscriptions' THEN row_json:subscription_id
            WHEN 'plans' THEN row_json:plan_id
        END::int AS row_id
    FROM events
),

once AS (
    SELECT * FROM keyed
    QUALIFY row_number() OVER (PARTITION BY source_table, row_id, lsn, op = 'r' ORDER BY kafka_offset) = 1
)

SELECT source_table, row_id, lsn, op, changed_at, row_json, kafka_offset,
    row_number() OVER (PARTITION BY source_table, row_id ORDER BY lsn DESC, if(op = 'r', 1, 0)) = 1 AS is_newest
FROM once;
