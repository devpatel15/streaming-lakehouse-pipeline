terraform {
  required_version = ">= 1.5"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }

  # Local state is intentional for this portfolio-scope project (single operator,
  # no team to coordinate locking with). A production setup would use an S3 backend
  # with DynamoDB locking instead. terraform.tfstate is gitignored either way since
  # it contains resource IDs/ARNs that don't belong in version control.
}

provider "aws" {
  region = var.aws_region
  # Empty string (the CD workflow's default) falls through to the standard
  # credential chain -- env vars set by aws-actions/configure-aws-credentials
  # on a GitHub runner, which has no local named profile to reference.
  profile = var.aws_profile != "" ? var.aws_profile : null

  default_tags {
    tags = {
      Project     = var.project_name
      Environment = var.environment
      ManagedBy   = "terraform"
    }
  }
}

# S3 bucket names are globally unique across all AWS accounts, so we suffix with
# a random hex string rather than requiring the operator to hand-pick a free name.
resource "random_id" "bucket_suffix" {
  byte_length = 4
}

# ---------------------------------------------------------------------------
# S3 - lakehouse storage
# ---------------------------------------------------------------------------

resource "aws_s3_bucket" "lakehouse" {
  bucket = "${var.project_name}-${random_id.bucket_suffix.hex}"
}

resource "aws_s3_bucket_public_access_block" "lakehouse" {
  bucket = aws_s3_bucket.lakehouse.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lakehouse" {
  bucket = aws_s3_bucket.lakehouse.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Deliberately NOT enabling S3 bucket versioning: Delta Lake already versions
# data via its own transaction log (_delta_log), and VACUUM manages retention
# there. Stacking S3 object versioning on top would keep every superseded file
# around a second time and burn through the 5GB free tier during active
# streaming development. See README "Storage headroom" notes.
resource "aws_s3_bucket_lifecycle_configuration" "lakehouse" {
  bucket = aws_s3_bucket.lakehouse.id

  rule {
    id     = "abort-incomplete-multipart-uploads"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }

  rule {
    id     = "expire-athena-query-results"
    status = "Enabled"

    filter {
      prefix = "athena-results/"
    }

    expiration {
      days = 7
    }
  }
}

# ---------------------------------------------------------------------------
# Glue Data Catalog
# ---------------------------------------------------------------------------

resource "aws_glue_catalog_database" "lakehouse" {
  name        = replace(var.project_name, "-", "_")
  description = "Catalog database for the streaming lakehouse Delta tables"
}

# ---------------------------------------------------------------------------
# IAM - least-privilege access to S3 / Glue / Athena
#
# Two principals share one policy:
#   - pipeline_dev (IAM user): used by the Spark job and Python scripts running
#     locally on a laptop, where there's no AWS compute to attach an instance
#     role to. Access keys are NOT created by Terraform (see outputs.tf) so a
#     secret never lands in tfstate.
#   - lakehouse_service_role (IAM role): assumable by AWS-native services
#     (Glue crawler, EMR Serverless) added in later phases, which use roles
#     instead of long-lived keys.
# ---------------------------------------------------------------------------

data "aws_caller_identity" "current" {}

resource "aws_iam_policy" "lakehouse_least_privilege" {
  name        = "${var.project_name}-least-privilege"
  description = "S3 + Glue + Athena access scoped to this project's bucket and database"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "S3BucketList"
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation"]
        Resource = [aws_s3_bucket.lakehouse.arn]
      },
      {
        Sid    = "S3ObjectReadWrite"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
        ]
        Resource = ["${aws_s3_bucket.lakehouse.arn}/*"]
      },
      {
        Sid    = "GlueCatalogAccess"
        Effect = "Allow"
        Action = [
          "glue:GetDatabase",
          "glue:GetDatabases",
          "glue:CreateTable",
          "glue:UpdateTable",
          "glue:DeleteTable",
          "glue:GetTable",
          "glue:GetTables",
          "glue:GetPartition",
          "glue:GetPartitions",
          "glue:BatchCreatePartition",
          "glue:CreatePartition",
          "glue:BatchGetPartition",
          "glue:StartCrawler",
          "glue:GetCrawler",
        ]
        Resource = [
          "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:catalog",
          aws_glue_catalog_database.lakehouse.arn,
          "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/${aws_glue_catalog_database.lakehouse.name}/*",
        ]
      },
      {
        Sid    = "AthenaQuery"
        Effect = "Allow"
        Action = [
          "athena:StartQueryExecution",
          "athena:GetQueryExecution",
          "athena:GetQueryResults",
          "athena:StopQueryExecution",
          "athena:GetWorkGroup",
        ]
        Resource = "*"
      },
    ]
  })
}

resource "aws_iam_user" "pipeline_dev" {
  name = "${var.project_name}-dev"
}

resource "aws_iam_user_policy_attachment" "pipeline_dev" {
  user       = aws_iam_user.pipeline_dev.name
  policy_arn = aws_iam_policy.lakehouse_least_privilege.arn
}

resource "aws_iam_role" "lakehouse_service_role" {
  name = "${var.project_name}-service-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          Service = [
            "glue.amazonaws.com",
            "emr-serverless.amazonaws.com",
          ]
        }
        Action = "sts:AssumeRole"
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "lakehouse_service_role" {
  role       = aws_iam_role.lakehouse_service_role.name
  policy_arn = aws_iam_policy.lakehouse_least_privilege.arn
}

# ---------------------------------------------------------------------------
# EMR Serverless - runs a batch Delta table maintenance job (OPTIMIZE +
# VACUUM) against the tables already on S3. Deliberately not a live
# streaming job: EMR Serverless runs on AWS, and the Kafka broker is local
# to this laptop, so a live connection would require exposing that broker
# to the public internet. Batch maintenance against S3 needs no such
# exposure.
# ---------------------------------------------------------------------------

resource "aws_emrserverless_application" "lakehouse" {
  name          = "${var.project_name}-compaction"
  release_label = "emr-7.13.0" # bundles Spark 3.5.6 / Hadoop 3.4.2
  type          = "SPARK"

  # No initial_capacity block: workers start cold on each job submission
  # rather than staying pre-warmed, which would bill continuously even
  # while idle. A short compaction job over this project's data volume
  # costs a small fraction of a cent in practice.
  maximum_capacity {
    cpu    = "4 vCPU"
    memory = "16 GB"
  }

  auto_stop_configuration {
    enabled          = true
    idle_timeout_minutes = 5
  }
}

resource "aws_cloudwatch_log_group" "emr_job_logs" {
  name              = "/emr-serverless/${var.project_name}"
  retention_in_days = 7 # job logs are diagnostic, not data -- short retention keeps cost near zero
}

resource "aws_iam_policy" "emr_job_logging" {
  name        = "${var.project_name}-emr-job-logging"
  description = "Lets the EMR Serverless execution role write job logs to CloudWatch"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "WriteJobLogs"
        Effect = "Allow"
        Action = [
          "logs:CreateLogStream",
          "logs:PutLogEvents",
          "logs:DescribeLogStreams",
        ]
        Resource = ["${aws_cloudwatch_log_group.emr_job_logs.arn}:*"]
      },
      {
        # DescribeLogGroups is an account-wide listing action; AWS does not
        # support scoping it to a single log group ARN.
        Sid      = "ListLogGroups"
        Effect   = "Allow"
        Action   = ["logs:DescribeLogGroups"]
        Resource = "*"
      },
    ]
  })
}

resource "aws_iam_role_policy_attachment" "lakehouse_service_role_logging" {
  role       = aws_iam_role.lakehouse_service_role.name
  policy_arn = aws_iam_policy.emr_job_logging.arn
}

resource "aws_iam_policy" "emr_job_submission" {
  name        = "${var.project_name}-emr-job-submission"
  description = "Lets the local-dev IAM user submit and monitor EMR Serverless job runs, but not create/delete the application itself"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "SubmitAndMonitorJobs"
        Effect = "Allow"
        Action = [
          "emr-serverless:StartJobRun",
          "emr-serverless:GetJobRun",
          "emr-serverless:ListJobRuns",
          "emr-serverless:GetApplication",
          "emr-serverless:StartApplication",
        ]
        Resource = [
          aws_emrserverless_application.lakehouse.arn,
          "${aws_emrserverless_application.lakehouse.arn}/jobruns/*",
        ]
      },
      {
        Sid      = "PassExecutionRole"
        Effect   = "Allow"
        Action   = "iam:PassRole"
        Resource = aws_iam_role.lakehouse_service_role.arn
        Condition = {
          StringEquals = {
            "iam:PassedToService" = "emr-serverless.amazonaws.com"
          }
        }
      },
    ]
  })
}

resource "aws_iam_user_policy_attachment" "pipeline_dev_emr" {
  user       = aws_iam_user.pipeline_dev.name
  policy_arn = aws_iam_policy.emr_job_submission.arn
}

# ---------------------------------------------------------------------------
# Cost safety net
# ---------------------------------------------------------------------------

resource "aws_budgets_budget" "monthly_cap" {
  name         = "${var.project_name}-monthly-cap"
  budget_type  = "COST"
  limit_amount = tostring(var.budget_limit_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.budget_alert_email]
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.budget_alert_email]
  }
}

# ---------------------------------------------------------------------------
# Athena - dedicated workgroup so query behavior doesn't depend on whatever
# the account's "primary" workgroup happens to be configured with. Engine
# version 3 is required for native Delta Lake table support.
# ---------------------------------------------------------------------------

resource "aws_athena_workgroup" "lakehouse" {
  name  = "${var.project_name}-workgroup"
  state = "ENABLED"

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = false

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location = "s3://${aws_s3_bucket.lakehouse.id}/athena-results/"
    }
  }
}
