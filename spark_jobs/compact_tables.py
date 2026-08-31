"""Delta table maintenance: compaction (OPTIMIZE) and cleanup (VACUUM).

Runs as a batch job against the Delta tables already on S3, not against
Kafka, so it works equally well run locally or submitted to EMR Serverless
(see submit_emr_job.py). Deliberately self-contained with no imports from
schemas.py or the rest of this package: EMR Serverless takes a single entry
point script, and this table maintenance logic has no reason to depend on
the streaming job's event schema anyway.

Streaming writes accumulate many small files, one or more per micro-batch
per partition; OPTIMIZE compacts those into fewer, larger files, which is
what actually makes Athena scans over the table cheaper and faster.
VACUUM removes files that are no longer referenced by the table's current
version once they're older than the retention window (Delta's default
safety check requires at least 7 days, which this job doesn't override, so
running this against a table not old enough to have stale files yet is a
no-op rather than a hazard to any time-travel demo relying on that window).
"""

import argparse

from pyspark.sql import SparkSession

TABLES = ["raw_events", "events_by_window", "purchases_by_session"]


def parse_args():
    p = argparse.ArgumentParser(description="Compact and vacuum the lakehouse's Delta tables")
    p.add_argument("--s3-bucket", required=True)
    return p.parse_args()


def build_spark():
    # No explicit S3 credentials config here: on EMR Serverless, the job's
    # execution role provides them automatically. Run locally, this would
    # need the same fs.s3a.* config streaming_job.py sets up, since there's
    # no execution role to fall back on -- local runs of this script are
    # for testing the logic, not the primary way it's meant to run.
    return (
        SparkSession.builder.appName("compact-delta-tables")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def file_count(spark, path):
    return spark.read.format("delta").load(path).inputFiles().__len__()


def compact_table(spark, table_path, table_name):
    # Plain SQL rather than the delta.tables.DeltaTable Python wrapper: that
    # wrapper lives in the delta-spark PyPI package, which isn't installed
    # in EMR Serverless's Python environment (--jars only puts the JVM
    # classes on the classpath, not Python packages). SQL only needs the
    # jar, so it works the same way locally and on EMR Serverless.
    before = file_count(spark, table_path)

    spark.sql(f"OPTIMIZE delta.`{table_path}`")
    spark.sql(f"VACUUM delta.`{table_path}`")  # default retention (168h); safety check not overridden

    after = file_count(spark, table_path)
    print(f"{table_name}: {before} files -> {after} files after OPTIMIZE + VACUUM")


def main():
    args = parse_args()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    base_path = f"s3a://{args.s3_bucket}/tables"
    for table in TABLES:
        compact_table(spark, f"{base_path}/{table}", table)

    spark.stop()


if __name__ == "__main__":
    main()
