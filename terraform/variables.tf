variable "project_name" {
  description = "Short name used as a prefix for all resources"
  type        = string
  default     = "streaming-lakehouse"
}

variable "aws_region" {
  description = "AWS region for all resources"
  type        = string
  default     = "us-east-2"
}

variable "aws_profile" {
  description = "Named AWS CLI profile Terraform should authenticate with"
  type        = string
  default     = "streaming-lakehouse"
}

variable "environment" {
  description = "Environment tag applied to all resources"
  type        = string
  default     = "dev"
}

variable "budget_alert_email" {
  description = "Email address to notify when AWS spend crosses budget thresholds"
  type        = string
}

variable "budget_limit_usd" {
  description = "Monthly cost budget in USD; alerts fire at 80% actual and 100% forecasted spend"
  type        = number
  default     = 5
}
