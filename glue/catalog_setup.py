"""Registers the streaming lakehouse's Delta tables in the AWS Glue Data Catalog.

Registration goes through Athena's own `CREATE TABLE ... TBLPROPERTIES
('table_type'='DELTA')` DDL rather than a hand-built Glue API create_table
call. Both end up creating a Glue Catalog entry, but a directly-constructed
StorageDescriptor (SerDe/InputFormat/OutputFormat placeholders) was found
empirically to produce a table Athena's Delta connector could not read back
("Relation contains no accessible columns") even though Glue accepted it and
Athena recognized it as Delta-typed enough to block DROP TABLE on it.
Athena-generated DDL is guaranteed self-consistent with what Athena's own
query engine expects, so it's the reliable path here. No crawler is used,
since crawl-time compute isn't needed for a schema we already fully know.

Column lists are not declared: Athena (engine v3) discovers schema and
partitions for a Delta table itself from its _delta_log at query time.
"""

import argparse
import time

import boto3

TABLES = ["raw_events", "events_by_window", "purchases_by_session"]


def parse_args():
    p = argparse.ArgumentParser(description="Register Delta tables in Glue Data Catalog via Athena DDL")
    p.add_argument("--s3-bucket", required=True)
    p.add_argument("--database", default="streaming_lakehouse")
    p.add_argument("--workgroup", default="streaming-lakehouse-workgroup")
    p.add_argument("--aws-profile", default="streaming-lakehouse-dev")
    p.add_argument("--aws-region", default="us-east-2")
    return p.parse_args()


def run_query(athena, sql, database, workgroup, poll_seconds=2):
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
        time.sleep(poll_seconds)
    if state != "SUCCEEDED":
        raise RuntimeError(f"Query failed ({state}): {status.get('StateChangeReason')}\nSQL: {sql}")
    return athena.get_query_results(QueryExecutionId=query_id)


def main():
    args = parse_args()
    session = boto3.Session(profile_name=args.aws_profile, region_name=args.aws_region)
    glue = session.client("glue")
    athena = session.client("athena")

    for table in TABLES:
        location = f"s3://{args.s3_bucket}/tables/{table}/"

        # Athena DDL can't DROP a Delta table ("DROP TABLE not supported for
        # Delta Lake"), so remove any prior registration via Glue directly
        # before recreating it fresh through Athena.
        try:
            glue.delete_table(DatabaseName=args.database, Name=table)
        except glue.exceptions.EntityNotFoundException:
            pass

        run_query(
            athena,
            f"""CREATE EXTERNAL TABLE {table}
LOCATION '{location}'
TBLPROPERTIES ('table_type' = 'DELTA')""",
            args.database,
            args.workgroup,
        )
        print(f"Registered '{table}' -> {location}")

    print("\nVerifying registration (SELECT COUNT(*) per table):")
    for table in TABLES:
        result = run_query(athena, f"SELECT COUNT(*) FROM {table}", args.database, args.workgroup)
        count = result["ResultSet"]["Rows"][1]["Data"][0]["VarCharValue"]
        print(f"  {table}: {count} rows queryable via Athena")


if __name__ == "__main__":
    main()
