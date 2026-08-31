-- Athena validation queries for the streaming lakehouse.
-- Run these in the Athena console (database: streaming_lakehouse, workgroup:
-- streaming-lakehouse-workgroup) or via queries/run_validation.py, which
-- executes the same checks programmatically and asserts the results.

-- 1. No duplicate events: exactly-once landing in the bronze table.
--    Expect: 0
SELECT COUNT(*) - COUNT(DISTINCT event_id) AS duplicate_event_count
FROM raw_events;

-- 2. No unparseable event timestamps slipped through.
--    Expect: 0
SELECT COUNT(*) AS null_event_time_count
FROM raw_events
WHERE event_time IS NULL;

-- 3. Total event count matches what the producer actually sent. raw_events
--    is compared against Kafka's own topic high-watermark sum (total
--    messages ever produced) in run_validation.py, since that's a
--    timing-independent source of truth -- unlike a specific producer run's
--    summary file, it's correct regardless of how many runs have happened.
--    This query alone just gives the per-type breakdown for that comparison.
SELECT event_type, COUNT(*) AS event_count
FROM raw_events
GROUP BY event_type
ORDER BY event_type;

-- 4. Tumbling windows are exactly 60 seconds wide.
--    Expect: 0
SELECT COUNT(*) AS bad_window_width_count
FROM events_by_window
WHERE date_diff('second', window_start, window_end) != 60;

-- 5. Tumbling windows align to minute boundaries (start second = 0).
--    Expect: 0
SELECT COUNT(*) AS misaligned_window_count
FROM events_by_window
WHERE second(window_start) != 0;

-- 6. Sanity invariant: a windowed count can never exceed the number of raw
--    events of that type (would indicate double-counting in the aggregation).
--    Expect: windowed_count <= raw_count for every row.
SELECT
    w.event_type,
    w.windowed_count,
    r.raw_count,
    (w.windowed_count <= r.raw_count) AS within_bounds
FROM (
    SELECT event_type, SUM(event_count) AS windowed_count
    FROM events_by_window
    GROUP BY event_type
) w
JOIN (
    SELECT event_type, COUNT(*) AS raw_count
    FROM raw_events
    GROUP BY event_type
) r ON w.event_type = r.event_type;
