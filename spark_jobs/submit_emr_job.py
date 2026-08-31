"""Submits compact_tables.py to EMR Serverless and waits for it to finish.

Uploads the script to S3 first (EMR Serverless reads its entry point from
S3, not from a local path), then starts a job run and polls until it
reaches a terminal state.

Dependencies are pre-uploaded jars referenced via --jars, not --packages:
this application has no VPC/NAT configured (deliberately, to avoid the
ongoing cost of a NAT gateway), so the job has no internet egress at
runtime and --packages' live Maven Central resolution times out. Jars are
downloaded once, from a machine that does have internet access, and
uploaded to S3 instead. hadoop-aws isn't needed at all here (unlike the
local streaming job): EMR's own Hadoop distribution has S3 support built
in, unlike vanilla open-source Hadoop.
"""

import argparse
import os
import time

import boto3

# Delta 3.2.0 matches emr-7.13.0's bundled Spark 3.5.6 (Scala 2.12) -- a
# different pairing than the delta-spark 4.3.1 used locally, since EMR
# Serverless runs its own, older Spark runtime.
DELTA_JARS = ["delta-spark_2.12-3.2.0.jar", "delta-storage-3.2.0.jar"]


def parse_args():
    p = argparse.ArgumentParser(description="Submit the Delta compaction job to EMR Serverless")
    p.add_argument("--s3-bucket", required=True)
    p.add_argument("--application-id", required=True)
    p.add_argument("--execution-role-arn", required=True)
    p.add_argument("--aws-profile", default="streaming-lakehouse-dev")
    p.add_argument("--aws-region", default="us-east-2")
    p.add_argument("--poll-seconds", type=int, default=15)
    return p.parse_args()


def upload_script(s3, bucket, local_path, key):
    s3.upload_file(local_path, bucket, key)
    return f"s3://{bucket}/{key}"


def main():
    args = parse_args()
    session = boto3.Session(profile_name=args.aws_profile, region_name=args.aws_region)
    s3 = session.client("s3")
    emr = session.client("emr-serverless")

    local_script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "compact_tables.py")
    script_uri = upload_script(s3, args.s3_bucket, local_script, "jobs/compact_tables.py")
    print(f"Uploaded {local_script} -> {script_uri}")

    print(f"Starting application {args.application_id} (no-op if already started)...")
    emr.start_application(applicationId=args.application_id)
    while True:
        app = emr.get_application(applicationId=args.application_id)["application"]
        if app["state"] == "STARTED":
            break
        print(f"  application state: {app['state']}")
        time.sleep(args.poll_seconds)

    jar_uris = ",".join(f"s3://{args.s3_bucket}/jars/{jar}" for jar in DELTA_JARS)
    spark_submit_params = (
        f"--jars {jar_uris} "
        "--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
        "--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog "
        "--conf spark.executor.cores=1 --conf spark.executor.memory=2g "
        "--conf spark.driver.cores=1 --conf spark.driver.memory=2g"
    )

    resp = emr.start_job_run(
        applicationId=args.application_id,
        executionRoleArn=args.execution_role_arn,
        jobDriver={
            "sparkSubmit": {
                "entryPoint": script_uri,
                "entryPointArguments": ["--s3-bucket", args.s3_bucket],
                "sparkSubmitParameters": spark_submit_params,
            }
        },
        configurationOverrides={
            "monitoringConfiguration": {
                "cloudWatchLoggingConfiguration": {
                    "enabled": True,
                    "logGroupName": "/emr-serverless/streaming-lakehouse",
                }
            }
        },
    )
    job_run_id = resp["jobRunId"]
    print(f"Started job run {job_run_id}")

    while True:
        run = emr.get_job_run(applicationId=args.application_id, jobRunId=job_run_id)["jobRun"]
        state = run["state"]
        print(f"  job state: {state}")
        if state in ("SUCCESS", "FAILED", "CANCELLED"):
            break
        time.sleep(args.poll_seconds)

    if state != "SUCCESS":
        print(f"Job did not succeed: {run.get('stateDetails')}")
        raise SystemExit(1)

    print(f"Job succeeded. Logs: CloudWatch Logs group /emr-serverless/streaming-lakehouse, "
          f"stream prefix containing job run id {job_run_id}")


if __name__ == "__main__":
    main()
