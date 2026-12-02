variable "region" {
  description = "AWS region."
  type        = string
  default     = "eu-west-3" # Paris
}

variable "project" {
  type    = string
  default = "agrosense"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,20}$", var.project))
    error_message = "project must be lowercase alphanumeric (S3 and ECR naming rules)."
  }
}

variable "environment" {
  type    = string
  default = "dev"
}

variable "create_instance" {
  description = "false = storage, registry, monitoring and budget only (no compute cost)."
  type        = bool
  default     = true
}

variable "instance_type" {
  type    = string
  default = "t3.large"
}

variable "monthly_budget_usd" {
  type    = number
  default = 80
}

variable "alert_emails" {
  description = "Recipients of CloudWatch alarms and budget notifications."
  type        = list(string)
  default     = []
}

variable "force_destroy" {
  description = "Let terraform destroy delete non-empty buckets and repositories (dev only)."
  type        = bool
  default     = true
}
