"""Unit tests for the Spark transformation logic in spark_jobs/.

These test the parsing, timestamp handling, and windowing logic directly
against local batch DataFrames -- no Kafka, no S3, no Delta -- so they run
fast in CI on every PR. Test data is built via SQL VALUES rather than
spark.createDataFrame(python_list, ...): the latter serializes local Python
objects through a worker process to build the initial RDD, which crashes
("Python worker exited unexpectedly") on some platform/Python combinations
(observed with Python 3.14 on Windows during this project's development).
Pure SQL never spawns that worker and runs identically everywhere.
"""

import os
import sys

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, session_window, to_timestamp, window
from pyspark.sql.functions import count as _count
from pyspark.sql.functions import sum as _sum

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "spark_jobs"))
from schemas import EVENT_SCHEMA


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.appName("test-transformations")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_event_schema_parses_valid_json(spark):
    raw = (
        '{"event_id": "e1", "event_type": "page_view", "user_id": "u1", '
        '"session_id": "s1", "product_id": "p1", "category": "electronics", '
        '"price": 9.99, "quantity": 1, "event_time": "2026-01-01T00:00:00+00:00", '
        '"produced_at": "2026-01-01T00:00:00+00:00", "is_late": false}'
    )
    df = spark.sql(f"SELECT '{raw}' AS value")
    parsed = df.select(from_json(col("value"), EVENT_SCHEMA).alias("e")).select("e.*")
    row = parsed.collect()[0]

    assert row.event_id == "e1"
    assert row.event_type == "page_view"
    assert row.product_id == "p1"
    assert row.price == 9.99
    assert row.quantity == 1
    assert row.is_late is False


def test_malformed_json_yields_nulls_not_a_crash(spark):
    # from_json's default PERMISSIVE mode returns nulls for bad input rather
    # than raising -- the streaming job relies on this to filter out
    # unparseable records instead of taking down the whole query.
    df = spark.sql("SELECT 'not valid json' AS value")
    parsed = df.select(from_json(col("value"), EVENT_SCHEMA).alias("e")).select("e.*")
    row = parsed.collect()[0]

    assert row.event_id is None
    assert row.event_type is None


def test_event_time_string_casts_to_timestamp(spark):
    # Matches the exact microsecond+offset format Python's datetime.isoformat()
    # produces, which is what the producer actually sends.
    df = spark.sql("SELECT '2026-03-15T12:30:45.123456+00:00' AS event_time_str")
    result = df.select(to_timestamp(col("event_time_str")).alias("event_time")).collect()[0]

    assert result.event_time is not None
    assert result.event_time.year == 2026
    assert result.event_time.month == 3
    assert result.event_time.day == 15


def test_tumbling_window_boundaries_are_exactly_one_minute(spark):
    # Three page_views: two land in one 1-minute window, one lands in the next.
    # Asserts on relative structure (order, width, adjacency) rather than
    # absolute wall-clock hour/minute: collecting a `window` struct to a
    # Python datetime goes through the JVM's OS-level default timezone (not
    # spark.sql.session.timeZone), which shifted results by several hours
    # when this machine's local timezone wasn't UTC -- environment-dependent
    # behavior a test shouldn't assert against.
    df = spark.sql(
        """
        SELECT * FROM VALUES
          (TIMESTAMP '2026-01-01 00:00:05', 'page_view'),
          (TIMESTAMP '2026-01-01 00:00:35', 'page_view'),
          (TIMESTAMP '2026-01-01 00:01:10', 'page_view')
        AS t(event_time, event_type)
        """
    )
    windowed = df.groupBy(window(col("event_time"), "1 minute"), col("event_type")).agg(
        _count("*").alias("event_count")
    )
    rows = sorted(windowed.collect(), key=lambda r: r["window"]["start"])

    assert len(rows) == 2
    assert rows[0]["event_count"] == 2
    assert rows[1]["event_count"] == 1
    # every window must be exactly 60 seconds wide
    for r in rows:
        assert (r["window"]["end"] - r["window"]["start"]).total_seconds() == 60
    # the two windows must be back-to-back (tumbling, no gap/overlap)
    assert rows[1]["window"]["start"] == rows[0]["window"]["end"]


def test_session_window_groups_purchases_within_gap(spark):
    # Two purchases 2 minutes apart fall within a 10-minute inactivity gap
    # (same session); a third purchase 23 minutes after the second starts a
    # new session.
    df = spark.sql(
        """
        SELECT * FROM VALUES
          (TIMESTAMP '2026-01-01 00:00:00', 'u1', CAST(10.0 AS DOUBLE), 1),
          (TIMESTAMP '2026-01-01 00:02:00', 'u1', CAST(20.0 AS DOUBLE), 1),
          (TIMESTAMP '2026-01-01 00:25:00', 'u1', CAST(5.0 AS DOUBLE), 1)
        AS t(event_time, user_id, price, quantity)
        """
    )
    sessions = df.groupBy(session_window(col("event_time"), "10 minutes"), col("user_id")).agg(
        _count("*").alias("purchase_count"),
        _sum(col("price") * col("quantity")).alias("purchase_total"),
    )
    counts = sorted(r["purchase_count"] for r in sessions.collect())

    assert counts == [1, 2]


def test_session_window_total_matches_input_purchase_total(spark):
    df = spark.sql(
        """
        SELECT * FROM VALUES
          (TIMESTAMP '2026-01-01 00:00:00', 'u1', CAST(10.0 AS DOUBLE), 2),
          (TIMESTAMP '2026-01-01 00:01:00', 'u1', CAST(5.0 AS DOUBLE), 1)
        AS t(event_time, user_id, price, quantity)
        """
    )
    sessions = df.groupBy(session_window(col("event_time"), "10 minutes"), col("user_id")).agg(
        _sum(col("price") * col("quantity")).alias("purchase_total"),
    )
    row = sessions.collect()[0]

    assert row["purchase_total"] == 25.0  # (10.0 * 2) + (5.0 * 1)
