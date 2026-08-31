output "bucket_name" {
  description = "S3 bucket holding the Delta Lake tables"
  value       = aws_s3_bucket.lakehouse.id
}

output "glue_database_name" {
  description = "Glue Data Catalog database name"
  value       = aws_glue_catalog_database.lakehouse.name
}

output "pipeline_dev_iam_user" {
  description = "IAM user for local Spark job / Python script access"
  value       = aws_iam_user.pipeline_dev.name
}

output "lakehouse_service_role_arn" {
  description = "IAM role ARN assumable by Glue crawler / EMR Serverless"
  value       = aws_iam_role.lakehouse_service_role.arn
}

output "emr_application_id" {
  description = "EMR Serverless application ID for submitting the compaction job"
  value       = aws_emrserverless_application.lakehouse.id
}

output "emr_job_log_group" {
  description = "CloudWatch Logs group EMR Serverless job runs write to"
  value       = aws_cloudwatch_log_group.emr_job_logs.name
}

output "next_steps" {
  description = "What to run after apply to get usable credentials"
  value       = <<-EOT
    Terraform does not create an access key for ${aws_iam_user.pipeline_dev.name}
    (a secret access key in tfstate is a bad practice). Create one yourself:

      aws iam create-access-key --user-name ${aws_iam_user.pipeline_dev.name}

    Then configure a named profile:

      aws configure --profile ${var.project_name}
  EOT
}
