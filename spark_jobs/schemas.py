"""Explicit schema for the clickstream-events Kafka topic.

Must stay in sync with the event shape produced by producer/event_generator.py.
"""

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("session_id", StringType(), False),
    StructField("product_id", StringType(), False),
    StructField("category", StringType(), False),
    StructField("price", DoubleType(), False),
    StructField("quantity", IntegerType(), False),
    # Parsed as strings and cast to timestamp explicitly in the job: from_json's
    # default timestamp parser is inconsistent across Spark versions for
    # Python's isoformat() microsecond+offset format (e.g. ...242151+00:00).
    StructField("event_time", StringType(), False),
    StructField("produced_at", StringType(), False),
    StructField("is_late", BooleanType(), True),
])
