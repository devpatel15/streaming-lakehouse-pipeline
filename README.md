# Streaming Lakehouse Pipeline

A real-time streaming data pipeline on AWS. A Python producer simulates an e-commerce clickstream and pushes it into Kafka (via Redpanda), a PySpark Structured Streaming job consumes it with windowed aggregations and watermarking for late-arriving data, and the results land as Delta Lake tables on S3. The tables are cataloged in AWS Glue and queried through Athena, with a Grafana dashboard on top for live metrics.

This is the streaming complement to my batch ELT/dbt project. Together they cover both of the core data engineering patterns, batch and streaming, plus the full skill set: Airflow, dbt, BigQuery, and Great Expectations on the batch side; Kafka, Spark Structured Streaming, Delta Lake, and native AWS services (S3, Glue, Athena) here.

## Status

- [x] Phase 0: AWS foundation (Terraform)
- [x] Phase 1: Kafka/Redpanda + event producer
- [x] Phase 2: Spark Structured Streaming job
- [x] Phase 3: Glue Catalog + Athena validation
- [x] Phase 4: Delta Lake time travel / ACID demo
- [x] Phase 5: Grafana dashboard on Athena
- [x] Phase 6: CI/CD via GitHub Actions
- [x] Phase 7 (stretch): EMR Serverless + CloudWatch monitoring

## Architecture

| Layer | Tool |
|---|---|
| Event stream | Apache Kafka via Redpanda, in Docker |
| Stream producer | Python (confluent-kafka) |
| Stream processing | Spark Structured Streaming (PySpark) |
| Table format | Delta Lake |
| Cloud storage | AWS S3 |
| Data catalog | AWS Glue Data Catalog |
| Query layer | AWS Athena |
| Dashboard | Grafana (Athena data source plugin) |
| IaC | Terraform |
| CI/CD | GitHub Actions |

Kafka runs locally in Docker rather than on MSK, since MSK has no meaningful free tier. S3, Glue, and Athena at this scale cost cents to a few dollars total, with a Terraform-managed AWS Budget alert at $5 as a safety net.

## Repo structure

```
streaming-lakehouse-pipeline/
├── docker-compose.yml            Redpanda, Redpanda Console, Grafana
├── producer/
│   └── event_generator.py        simulated clickstream producer
├── spark_jobs/
│   ├── schemas.py                explicit event schema
│   ├── streaming_job.py          the Structured Streaming job
│   ├── time_travel_demo.py       Delta time travel / recovery demo
│   ├── compact_tables.py         OPTIMIZE + VACUUM, runs locally or on EMR Serverless
│   └── submit_emr_job.py         submits compact_tables.py to EMR Serverless
├── glue/
│   └── catalog_setup.py          registers Delta tables in Glue Catalog
├── queries/
│   ├── athena_validation.sql     validation queries, documented
│   └── run_validation.py         runs and asserts the same checks
├── dashboards/
│   └── grafana_provisioning/     datasource + dashboard as code
├── terraform/
│   ├── main.tf
│   └── variables.tf
├── tests/
│   └── test_transformations.py   unit tests on the Spark logic
└── .github/workflows/
    ├── ci.yml
    └── cd.yml
```

## How to run

1. **Provision AWS infra**: `cd terraform && terraform init && terraform apply` (needs an AWS profile with sufficient permissions and a `budget_alert_email` variable set).
2. **Start Kafka and Grafana**: `docker compose up -d`
3. **Create a least-privilege IAM user and access key** for local scripts to use (the Terraform config creates the IAM user but deliberately does not generate its access key, so a secret never lands in Terraform state): `aws iam create-access-key --user-name streaming-lakehouse-dev`, then `aws configure --profile streaming-lakehouse-dev`.
4. **Run the producer**: `python producer/event_generator.py --rate 8`
5. **On Windows only**: Spark needs `winutils.exe` and `hadoop.dll` even for local filesystem operations, which aren't bundled with PySpark. Download a build matching the local Hadoop version from [cdarlint/winutils](https://github.com/cdarlint/winutils), point `HADOOP_HOME` at the folder containing its `bin/`, and add that `bin/` to `PATH`.
6. **Run the streaming job**: `python spark_jobs/streaming_job.py --s3-bucket <your-bucket>`
7. **Register the tables in Glue**: `python glue/catalog_setup.py --s3-bucket <your-bucket>`
8. **Validate**: `python queries/run_validation.py`
9. **View the dashboard**: `http://localhost:3001`

## What each phase actually verified

### Phase 0: AWS foundation

Terraform provisions an S3 bucket, a Glue database, a least-privilege IAM policy attached to both a local-dev IAM user and a service role (for Glue crawlers / EMR Serverless later), an Athena workgroup pinned to engine version 3, and a $5 monthly AWS Budget alert.

Deliberately did not enable S3 bucket versioning: Delta Lake already versions data through its own transaction log, and stacking S3 object versioning on top would keep every superseded file around a second time, burning through the free tier during active development.

Verified with `terraform plan` showing zero drift against the real AWS account, checked repeatedly throughout the build.

**Real constraint hit**: the AWS CLI's MSI installer needs Administrator privileges, which the working shell didn't have. Installed AWS CLI v1 and boto3 via `pip install --user` instead, which doesn't need elevation. Verified by confirming `aws sts get-caller-identity` returned the expected account.

### Phase 1: Kafka producer

The producer simulates concurrent user sessions following a realistic funnel (page_view, then a chance of add_to_cart, then a chance of purchase), with a configurable fraction of events carrying a deliberately-late `event_time` to exercise watermarking downstream. Each run writes a `run_summary.json` with counts by event type, used later for reconciliation.

Verified with a live test run and by consuming messages directly from the Redpanda topic to confirm the JSON shape, partition key (user_id), and topic config (3 partitions, 7 day retention) were all correct.

### Phase 2: Spark Structured Streaming job

Reads from Kafka, parses against an explicit schema, and maintains three watermarked Delta tables on S3: a bronze `raw_events` table (append only), a 1-minute tumbling window count of events by type, and a 10-minute session-windowed purchase total per user.

Verified end to end with real data: 2,139 events produced, and after the job caught up, Athena's row count for `raw_events` matched Kafka's own topic high-watermark sum exactly, with zero duplicate event IDs and zero unparseable timestamps.

**Real constraints hit**:
- Spark on Windows needs `winutils.exe` even for local filesystem operations; it isn't documented anywhere near the actual error message (`HADOOP_HOME and hadoop.home.dir are unset`).
- `spark.createDataFrame()` from a local Python list crashes with "Python worker exited unexpectedly" on this machine's Python 3.14/Windows combination. Every test and demo script in this repo builds data via SQL `VALUES` instead, which never spawns that worker.
- Sending SIGINT through a wrapped shell `timeout` command doesn't reliably reach a native Windows Java process. Ended up stopping long-running jobs with a direct process kill instead, which is safe here because Delta commits durably per micro-batch: killing the process mid-run never lost or corrupted anything already written, confirmed by rechecking the table state afterward.
- This machine's disk kept running critically low (down to under 1GB free more than once) while Spark and Docker were both active, which caused a `SparkContext` initialization failure outright on one run. No corruption resulted, since the failure was at startup, not mid-write; solved by clearing Docker's build cache and the pip download cache, which recovered a few gigabytes without touching anything load-bearing.

### Phase 3: Glue Catalog + Athena

Registers all three Delta tables in the Glue Data Catalog and validates them with a script that runs six checks against live Athena: no duplicate event IDs, no null timestamps, exact row-count reconciliation against Kafka's topic total, tumbling windows exactly 60 seconds wide, windows aligned to minute boundaries, and windowed counts never exceeding raw counts.

**Real constraint hit**: registering a Delta table directly through the Glue API (`create_table` with a hand-built `StorageDescriptor` and a `table_type=DELTA` parameter) produced a table Glue accepted, and one Athena even recognized as Delta-typed enough to refuse a `DROP TABLE` on it, but Athena still couldn't read a single column from it ("Relation contains no accessible columns"). Switched to registering the table through Athena's own `CREATE TABLE ... TBLPROPERTIES ('table_type'='DELTA')` DDL instead, since that's guaranteed to produce a definition Athena's own query engine can read. Verified by querying the table immediately after registration and getting real rows back.

### Phase 4: Delta time travel

Reads the real `raw_events` table's full commit history and compares row counts across versions to show ACID/versioning support. Separately, on a disposable scratch table (never the real pipeline tables), simulates a bad pipeline run corrupting data, catches it with a data quality check, and runs an actual `RESTORE TABLE ... TO VERSION AS OF` to recover, then cleans up the scratch table afterward.

Verified with a real run: version 0 of `raw_events` had 1,676 rows against 2,139 at the current version; the restore demo wrote 3 good rows, simulated a bad overwrite with a negative price, detected it, restored, and confirmed the table was back to the clean 3-row state with zero bad rows.

**Real constraints hit**: the same local-Python-list `createDataFrame` crash from Phase 2 showed up again here and got the same SQL `VALUES` fix. Separately, writing two DataFrames built from different literal values to the same Delta path failed with a schema merge error, because SQL's literal type inference gave the `price` column different DECIMAL precisions depending on the actual values (`9.99` versus `-9.99` and `0.0`). Fixed with an explicit `CAST(price AS DOUBLE)` on both, plus `overwriteSchema=true` so reruns against a leftover table from an earlier attempt don't hit the same conflict.

### Phase 5: Grafana dashboard

Grafana runs in Docker with the Athena datasource plugin, provisioned entirely as code (datasource config, dashboard layout, and all three panels are files in this repo, not manual UI clicks). Panels: events per minute by type, purchase conversion rate, and top products purchased in the last hour.

Verified by querying each panel's exact SQL directly against the running datasource through Grafana's own query API and confirming real results came back: a 12.12% conversion rate and real per-product purchase counts and revenue.

**Real constraint hit**: the Athena plugin's query format field needs the literal string `timeseries`, not `time_series` as most other Grafana SQL datasources use; found by testing the query API directly rather than guessing from the dashboard JSON schema.

### Phase 6: CI/CD

A CI workflow lints and runs unit tests on every pull request. A CD workflow applies Terraform and packages/uploads the Spark job to S3 on merge to main.

The unit tests exercise the actual transformation logic (schema parsing, malformed-JSON handling, timestamp casting, tumbling window boundaries, session grouping) against local batch DataFrames, no Kafka or S3 needed, so they run fast in CI.

Verified locally: all 6 unit tests pass, `ruff check .` is clean across the repo, and the job-packaging and `terraform output` commands the CD workflow depends on both work correctly when run by hand.

**Real constraints hit**:
- One test asserted on the exact wall-clock hour/minute of a window boundary after collecting it to a Python `datetime`. That conversion goes through the JVM's OS-level default timezone, not Spark's session timezone setting, and shifted results by several hours on this machine. Rewrote the assertion to check relative structure (window width, adjacency, ordering) instead of absolute wall-clock values, which is correct regardless of the environment's local timezone.
- Terraform's AWS provider was hardcoded to a local named profile, which doesn't exist on a GitHub Actions runner (only environment-variable credentials do there). Made the profile conditional so it's still used locally by default but the CD workflow can override it to an empty string and fall through to the standard credential chain.

### Phase 7: EMR Serverless table maintenance

Runs a batch Spark job on real AWS compute, EMR Serverless, that compacts small files (`OPTIMIZE`) and cleans up stale ones (`VACUUM`) on all three Delta tables. Deliberately scoped as a batch job against the tables already on S3 rather than a live streaming job: EMR Serverless runs on AWS and Kafka runs locally in Docker, so a live connection between them would mean exposing that Kafka broker, which has no authentication configured, to the public internet. Batch maintenance against S3 needs no such exposure.

The execution role and job-submission IAM policy were provisioned back in Phase 0's Terraform, which already anticipated EMR Serverless as a trust principal on the service role, so Phase 7 only needed to add the EMR Serverless application itself, a CloudWatch log group for job output, and permissions to write to it and submit jobs.

Verified with a real job run against the live tables: `raw_events` went from 18 files to 2, `events_by_window` from 13 to 2, and `purchases_by_session` from 4 to 1, all through actual AWS compute, not a local simulation. `VACUUM` correctly deleted 0 files, since nothing was older than its default 7-day retention window yet, so no data was lost, only consolidated. Reran the full Athena validation suite afterward and all 6 checks still passed, confirming the compaction didn't corrupt anything.

**Real constraints hit**:
- The EMR Serverless application has no VPC/NAT gateway configured, a deliberate choice to avoid that gateway's ongoing cost, which means the job has no internet access at runtime. The first attempt used `--packages` to resolve Delta and hadoop-aws from Maven Central live, which timed out completely after several minutes of retries. Fixed by downloading the needed jars once from a machine that does have internet access and uploading them to S3, then referencing them via `--jars` instead, which is closer to production practice anyway (pinned, pre-vetted dependencies rather than live resolution at every job start). `hadoop-aws` turned out to be unnecessary entirely: EMR's own Hadoop distribution has S3 support built in, unlike the vanilla open-source Hadoop used locally.
- After fixing the jar distribution, the job failed again with `ModuleNotFoundError: No module named 'delta'`. The `--jars` flag puts JVM classes on the classpath but does not install the `delta-spark` Python package, so the `delta.tables.DeltaTable` wrapper the script originally used wasn't available. Rewrote the compaction logic as plain SQL (`OPTIMIZE delta.\`path\``, `VACUUM delta.\`path\``) instead, which only needs the jar, not the Python package, and works identically whether run locally or on EMR Serverless.
- A permissions gap surfaced on the first submission: the execution role could write log streams but not call `logs:DescribeLogGroups`, which EMR Serverless's logging setup checks on startup. That action is account-wide by nature (it lists log groups, it doesn't act on one specific resource), so it can't be scoped down to a single log group ARN the way the other logs permissions were.

## Disk space, a running theme

This machine's C: drive is a single ~237GB volume that ran critically low, at times under 1GB free, repeatedly throughout this build. Docker Desktop's WSL2 virtual disk grows but does not shrink automatically even after data inside it is deleted, and attempting to compact it with `diskpart`'s `compact vdisk` hung indefinitely and had to be aborted by detaching the disk instead (no data was lost; the compact itself never actually progressed). What actually worked: clearing old installers and duplicate files, Windows Temp, the Recycle Bin (files sitting in the Recycle Bin do not free space until it's emptied, which cost some time to figure out), and periodically running `docker system prune` and `pip cache purge`, which together freed multiple gigabytes without touching any running container's data or volumes.

## Metrics

- Producer sustained rate in testing: roughly 8 to 10 events/sec, configurable
- Late-arriving events: roughly 5% by design, correctly included by the watermark
- End-to-end reconciliation: 2,139 events produced, 2,139 landed in Delta and queryable via Athena, zero duplicates, zero data loss
- Delta table versions demonstrated: 5 commits on the real `raw_events` table over the course of testing, plus a full write, corrupt, detect, and restore cycle on a scratch table
- Small-file compaction on EMR Serverless: `raw_events` 18 files to 2, `events_by_window` 13 to 2, `purchases_by_session` 4 to 1

## Stretch goals

Done: EMR Serverless (batch table maintenance job on real AWS compute), small-file compaction and measurement.

Not yet attempted: CloudWatch alarms on job failures (job logs do reach CloudWatch Logs now, but no alarm is configured on top of them), a dead-letter topic for malformed events, and an Apache Iceberg comparison.
