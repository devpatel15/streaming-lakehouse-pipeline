"""Runs the Athena validation checks in athena_validation.sql programmatically
and asserts the results, rather than requiring someone to eyeball query
output in the console.

The event-count reconciliation check compares raw_events against Kafka's own
topic high-watermark sum (total messages ever produced across all
partitions), not against a specific producer run's summary file. raw_events
is cumulative across every run, so comparing against one run's summary would
only be correct immediately after a single clean produce+consume cycle;
comparing against Kafka's watermark is correct any time the streaming job
has fully drained the topic, regardless of how many runs came before.
"""

import argparse
import sys
import time

import boto3
from confluent_kafka import Consumer, TopicPartition


def parse_args():
    p = argparse.ArgumentParser(description="Validate the streaming lakehouse via Athena")
    p.add_argument("--database", default="streaming_lakehouse")
    p.add_argument("--workgroup", default="streaming-lakehouse-workgroup")
    p.add_argument("--aws-profile", default="streaming-lakehouse-dev")
    p.add_argument("--aws-region", default="us-east-2")
    p.add_argument("--bootstrap-servers", default="localhost:19092")
    p.add_argument("--topic", default="clickstream-events")
    p.add_argument("--partitions", type=int, default=3)
    return p.parse_args()


def run_query(athena, sql, database, workgroup):
    resp = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": database},
        WorkGroup=workgroup,
    )
    query_id = resp["QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]["Status"]
        state = status["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(2)
    if state != "SUCCEEDED":
        raise RuntimeError(f"Query failed ({state}): {status.get('StateChangeReason')}\nSQL: {sql}")
    rows = athena.get_query_results(QueryExecutionId=query_id)["ResultSet"]["Rows"]
    # First row is the header; unwrap each remaining row's column values.
    return [[c.get("VarCharValue") for c in row["Data"]] for row in rows[1:]]


def kafka_topic_total(bootstrap_servers, topic, num_partitions):
    consumer = Consumer({"bootstrap.servers": bootstrap_servers, "group.id": "lakehouse-validation-watermark-check"})
    total = 0
    for partition in range(num_partitions):
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10, cached=False)
        total += high - low  # high-water minus low-water accounts for any retention deletion
    consumer.close()
    return total


def main():
    args = parse_args()
    session = boto3.Session(profile_name=args.aws_profile, region_name=args.aws_region)
    athena = session.client("athena")

    def q(sql):
        return run_query(athena, sql, args.database, args.workgroup)

    checks = []

    # 1. No duplicate events
    dup_count = int(q("SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM raw_events")[0][0])
    checks.append(("No duplicate event_ids", dup_count == 0, f"duplicate_count={dup_count}"))

    # 2. No null event_time
    null_count = int(q("SELECT COUNT(*) FROM raw_events WHERE event_time IS NULL")[0][0])
    checks.append(("No null event_time", null_count == 0, f"null_count={null_count}"))

    # 3. Total count reconciliation against Kafka's own watermark
    by_type_rows = q("SELECT event_type, COUNT(*) FROM raw_events GROUP BY event_type")
    athena_total = sum(int(r[1]) for r in by_type_rows)
    kafka_total = kafka_topic_total(args.bootstrap_servers, args.topic, args.partitions)
    checks.append((
        "raw_events count matches Kafka topic total",
        athena_total == kafka_total,
        f"athena={athena_total} kafka={kafka_total} by_type={ {r[0]: r[1] for r in by_type_rows} }",
    ))

    # 4. Window width is exactly 60 seconds
    bad_width = int(q("SELECT COUNT(*) FROM events_by_window "
                       "WHERE date_diff('second', window_start, window_end) != 60")[0][0])
    checks.append(("Tumbling windows are exactly 60s wide", bad_width == 0, f"bad_window_count={bad_width}"))

    # 5. Windows align to minute boundaries
    misaligned = int(q("SELECT COUNT(*) FROM events_by_window WHERE second(window_start) != 0")[0][0])
    checks.append(("Windows align to minute boundaries", misaligned == 0, f"misaligned_count={misaligned}"))

    # 6. Windowed counts never exceed raw counts per event_type
    windowed_rows = q("SELECT event_type, SUM(event_count) FROM events_by_window GROUP BY event_type")
    raw_by_type = {r[0]: int(r[1]) for r in by_type_rows}
    overflow = [(t, int(c)) for t, c in windowed_rows if int(c) > raw_by_type.get(t, 0)]
    checks.append(("Windowed counts never exceed raw counts", len(overflow) == 0, f"overflow={overflow}"))

    print(f"{'PASS' if all(ok for _, ok, _ in checks) else 'FAIL'} -- {len(checks)} checks\n")
    for name, ok, detail in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}  ({detail})")

    if not all(ok for _, ok, _ in checks):
        sys.exit(1)


if __name__ == "__main__":
    main()
