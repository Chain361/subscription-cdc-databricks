-- Events that Silver and Gold skip, because nobody knows yet how to count them. Until they are fixed, MRR can be incomplete.
CREATE OR REFRESH STREAMING TABLE bad_events
COMMENT 'Events that Silver and Gold skipped, and why'
AS
SELECT problem, source_table, row_id, lsn, changed_at, event, kafka_offset, file_name
FROM STREAM(changes)
WHERE problem IS NOT NULL;

-- Fails on purpose while there are bad events, so Databricks sends its failure email. The other tables are still updated.
-- Silent while live, because there a failure stops the whole pipeline. The normal update after a live run raises it.
CREATE OR REFRESH MATERIALIZED VIEW bad_events_alarm (
    CONSTRAINT no_bad_events EXPECT (bad_events = 0 OR is_live) ON VIOLATION FAIL UPDATE
)
COMMENT 'Fails the update while bad_events has rows'
AS
SELECT count(*) AS bad_events, :live = 'true' AS is_live FROM bad_events;
