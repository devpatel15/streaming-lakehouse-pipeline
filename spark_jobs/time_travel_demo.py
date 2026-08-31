"""Demonstrates Delta Lake's ACID/versioning support (the core thing that
makes a pile of Parquet files on S3 a "lakehouse" instead of just a data
lake), and how it recovers a table from a bad pipeline run.

Two parts:
  1. Read-only time travel against the real raw_events table: table history,
     and reading an old version side-by-side with the current one. Read-only
     on purpose -- this never mutates the tables Phase 2/3 already verified.
  2. A destructive RESTORE demo, run against a disposable scratch table
     instead of raw_events: write good data, simulate a bad overwrite,
     detect the problem, RESTORE back to the last good version, then clean
     up the scratch table's S3 objects afterward.
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import boto3
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

DEMO_PREFIX = "tables/_time_travel_demo"


def parse_args():
    p = argparse.ArgumentParser(description="Delta Lake time travel / recovery demo")
    p.add_argument("--s3-bucket", required=True)
    p.add_argument("--aws-profile", default="streaming-lakehouse-dev")
    p.add_argument("--aws-region", default="us-east-2")
    return p.parse_args()


def build_spark(aws_profile, aws_region):
    creds = boto3.Session(profile_name=aws_profile).get_credentials().get_frozen_credentials()
    builder = (
        SparkSession.builder.appName("time-travel-demo")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.access.key", creds.access_key)
        .config("spark.hadoop.fs.s3a.secret.key", creds.secret_key)
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.endpoint.region", aws_region)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    return configure_spark_with_delta_pip(
        builder, extra_packages=["org.apache.hadoop:hadoop-aws:3.4.2"]
    ).getOrCreate()


def demo_read_only_time_travel(spark, base_path):
    print("\n" + "=" * 70)
    print("PART 1: read-only time travel on the real raw_events table")
    print("=" * 70)

    table_path = f"{base_path}/tables/raw_events"
    dt = DeltaTable.forPath(spark, table_path)

    print("\nFull commit history:")
    dt.history().select("version", "timestamp", "operation", "operationParameters").show(truncate=False)

    earliest_version = 0
    current_count = spark.read.format("delta").load(table_path).count()
    earliest_count = (
        spark.read.format("delta").option("versionAsOf", earliest_version).load(table_path).count()
    )

    print(f"Row count at version {earliest_version} (first commit): {earliest_count}")
    print(f"Row count at current version: {current_count}")
    print(
        "Same physical table, two different points in time -- nothing was "
        "duplicated or moved to get this; Delta just replays the transaction "
        "log up to the requested version."
    )


def demo_recovery_from_bad_run(spark, base_path):
    print("\n" + "=" * 70)
    print("PART 2: recovering from a bad pipeline run (disposable scratch table)")
    print("=" * 70)

    demo_path = f"{base_path}/{DEMO_PREFIX}"

    # Built via SQL VALUES rather than spark.createDataFrame(python_list, ...):
    # the latter serializes local Python objects through a worker process to
    # build the initial RDD, which reliably crashes ("Python worker exited
    # unexpectedly") on this Python 3.14/Windows setup -- the same failure
    # mode noted during Phase 2 testing. Pure SQL never spawns that worker.
    good_data = spark.sql(
        "SELECT id, name, CAST(price AS DOUBLE) AS price FROM VALUES "
        "(1, 'widget', 9.99), (2, 'gadget', 19.99), (3, 'gizmo', 29.99) AS t(id, name, price)"
    )
    # overwriteSchema=true: this script may rerun against a leftover demo
    # table from a prior aborted run whose schema doesn't match, and each
    # run should be authoritative over the scratch table's shape regardless.
    good_data.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(demo_path)
    print(f"\nWrote 'good' data (version 0): {good_data.count()} rows")

    # Simulate a bad pipeline run: a bug that overwrites the table with
    # corrupted prices (e.g. a unit conversion bug, a bad join, etc.)
    # Explicit CAST to DOUBLE keeps this schema-identical to good_data --
    # SQL literal type inference otherwise gives 9.99 and -9.99/0.0 different
    # DECIMAL precisions, which Delta's overwrite then rejects as a schema
    # mismatch rather than silently coercing.
    bad_data = spark.sql(
        "SELECT id, name, CAST(price AS DOUBLE) AS price FROM VALUES "
        "(1, 'widget', -9.99), (2, 'gadget', 0.0) AS t(id, name, price)"
    )  # negative price, dropped a row, zeroed a price
    bad_data.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(demo_path)
    print(f"Simulated a bad run overwriting it (version 1): {bad_data.count()} rows, includes a negative price")

    current = spark.read.format("delta").load(demo_path)
    bad_rows = current.filter("price < 0").count()
    print(f"\nData quality check: found {bad_rows} row(s) with a negative price -- this run was bad.")

    dt = DeltaTable.forPath(spark, demo_path)
    print("\nHistory before recovery:")
    dt.history().select("version", "timestamp", "operation").show(truncate=False)

    print("Restoring table to version 0 (the last known-good state)...")
    spark.sql(f"RESTORE TABLE delta.`{demo_path}` TO VERSION AS OF 0")

    restored = spark.read.format("delta").load(demo_path)
    restored_count = restored.count()
    restored_bad_rows = restored.filter("price < 0").count()
    print(f"\nAfter RESTORE: {restored_count} rows, {restored_bad_rows} with a negative price")
    assert restored_count == 3 and restored_bad_rows == 0, "restore did not recover the good state"
    print("Recovered successfully -- this is the mechanism you'd reach for after a bad "
          "backfill or a bug that corrupted a production table: RESTORE is itself just "
          "another logged commit, so even the restore can be undone if needed.")

    return demo_path


def cleanup_demo_table(s3_client, bucket, prefix):
    paginator = s3_client.get_paginator("list_objects_v2")
    keys = [obj["Key"] for page in paginator.paginate(Bucket=bucket, Prefix=prefix)
            for obj in page.get("Contents", [])]
    if keys:
        s3_client.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in keys]})
    print(f"\nCleaned up {len(keys)} scratch object(s) under s3://{bucket}/{prefix}/ "
          "(disposable demo table, not one of the pipeline's real tables).")


def main():
    args = parse_args()
    spark = build_spark(args.aws_profile, args.aws_region)
    spark.sparkContext.setLogLevel("ERROR")

    base_path = f"s3a://{args.s3_bucket}"
    demo_read_only_time_travel(spark, base_path)
    demo_recovery_from_bad_run(spark, base_path)

    session = boto3.Session(profile_name=args.aws_profile, region_name=args.aws_region)
    cleanup_demo_table(session.client("s3"), args.s3_bucket, DEMO_PREFIX)

    spark.stop()


if __name__ == "__main__":
    main()
