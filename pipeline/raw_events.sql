-- Bronze: every event as Debezium wrote it, from each uploaded file once.
-- The same change can be here twice, because a crash can upload it again. The next table keeps one.
CREATE OR REFRESH STREAMING TABLE raw_events (
    -- An unreadable line becomes NULLs. Stop, so the file is read again next time instead of losing a change.
    CONSTRAINT readable_line EXPECT (kafka_offset IS NOT NULL AND event IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'Every change event from Postgres, exactly as Debezium wrote it'
AS SELECT kafka_offset, event, _metadata.file_name AS file_name
FROM STREAM read_files(:landing_folder, format => 'json', schema => 'kafka_offset BIGINT, event STRING');
