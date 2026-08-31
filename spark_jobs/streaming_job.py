"""PySpark Structured Streaming job for the clickstream lakehouse.

Reads from the clickstream-events Kafka/Redpanda topic and maintains three
Delta Lake tables on S3:
  - raw_events:          bronze layer, append-only, one row per event
  - events_by_window:     1-minute tumbling window count of events by event_type
  - purchases_by_session:  session-windowed (10 min inactivity gap) purchase
                           totals per user

All three are watermarked on event_time so late-arriving events (simulated by
the producer) are still included as long as they land within the watermark.
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import boto3
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    collect_set,
    count,
    from_json,
    session_window,
    to_date,
    to_timestamp,
    window,
)
from pyspark.sql.functions import sum as _sum
from schemas import EVENT_SCHEMA

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1"
HADOOP_AWS_PACKAGE = "org.apache.hadoop:hadoop-aws:3.4.2"


def parse_args():
    p = argparse.ArgumentParser(description="Clickstream Structured Streaming job")
    p.add_argument("--bootstrap-servers", default="localhost:19092")
    p.add_argument("--topic", default="clickstream-events")
    p.add_argument("--s3-bucket", required=True)
    p.add_argument("--aws-profile", default="streaming-lakehouse-dev")
    p.add_argument("--aws-region", default="us-east-2")
    p.add_argument("--checkpoint-dir", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "checkpoints"))
    p.add_argument("--watermark", default="3 minutes", help="must exceed the producer's --max-lateness-sec")
    p.add_argument("--trigger-interval", default="30 seconds")
    p.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"])
    return p.parse_args()


def build_spark(aws_profile, aws_region):
    creds = boto3.Session(profile_name=aws_profile).get_credentials().get_frozen_credentials()

    builder = (
        SparkSession.builder.appName("clickstream-streaming-job")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.hadoop.fs.s3a.access.key", creds.access_key)
        .config("spark.hadoop.fs.s3a.secret.key", creds.secret_key)
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.endpoint.region", aws_region)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    return configure_spark_with_delta_pip(builder, extra_packages=[KAFKA_PACKAGE, HADOOP_AWS_PACKAGE]).getOrCreate()


def read_events(spark, bootstrap_servers, topic, starting_offsets):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed = raw.select(from_json(col("value").cast("string"), EVENT_SCHEMA).alias("e")).select("e.*")

    return (
        parsed.withColumn("event_time", to_timestamp(col("event_time")))
        .withColumn("produced_at", to_timestamp(col("produced_at")))
        # from_json/to_timestamp yield nulls for malformed records instead of
        # raising, so drop them here rather than crash the whole query.
        .filter(col("event_time").isNotNull())
    )


def main():
    args = parse_args()
    spark = build_spark(args.aws_profile, args.aws_region)
    spark.sparkContext.setLogLevel("WARN")

    events = read_events(spark, args.bootstrap_servers, args.topic, args.starting_offsets)
    watermarked = events.withWatermark("event_time", args.watermark)

    base_path = f"s3a://{args.s3_bucket}/tables"
    queries = []

    raw_events = watermarked.withColumn("event_date", to_date(col("event_time")))
    queries.append(
        raw_events.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{args.checkpoint_dir}/raw_events")
        .partitionBy("event_date")
        .trigger(processingTime=args.trigger_interval)
        .start(f"{base_path}/raw_events")
    )

    windowed_counts = (
        watermarked.groupBy(window(col("event_time"), "1 minute"), col("event_type"))
        .agg(count("*").alias("event_count"))
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("event_type"),
            col("event_count"),
            to_date(col("window.start")).alias("event_date"),
        )
    )
    queries.append(
        windowed_counts.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{args.checkpoint_dir}/events_by_window")
        .partitionBy("event_date")
        .trigger(processingTime=args.trigger_interval)
        .start(f"{base_path}/events_by_window")
    )

    purchases = watermarked.filter(col("event_type") == "purchase")
    session_purchases = (
        purchases.groupBy(session_window(col("event_time"), "10 minutes"), col("user_id"))
        .agg(
            count("*").alias("purchase_count"),
            _sum(col("price") * col("quantity")).alias("purchase_total"),
            collect_set(col("product_id")).alias("products_purchased"),
        )
        .select(
            col("session_window.start").alias("session_start"),
            col("session_window.end").alias("session_end"),
            col("user_id"),
            col("purchase_count"),
            col("purchase_total"),
            col("products_purchased"),
            to_date(col("session_window.start")).alias("event_date"),
        )
    )
    queries.append(
        session_purchases.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{args.checkpoint_dir}/purchases_by_session")
        .partitionBy("event_date")
        .trigger(processingTime=args.trigger_interval)
        .start(f"{base_path}/purchases_by_session")
    )

    print(f"Started {len(queries)} streaming queries writing to {base_path}. Ctrl+C to stop.")
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nStopping streaming queries...")
    finally:
        for q in queries:
            q.stop()
        spark.stop()


if __name__ == "__main__":
    main()
