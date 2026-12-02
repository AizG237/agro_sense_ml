variable "name" {
  description = "Name prefix for every resource."
  type        = string
}

variable "region" {
  description = "AWS region (docker awslogs driver)."
  type        = string
}

variable "instance_type" {
  description = "8 GiB RAM is the measured minimum for the full stack (t3.large)."
  type        = string
  default     = "t3.large"
}

variable "root_volume_gb" {
  description = "Root gp3 volume size (images + docker volumes)."
  type        = number
  default     = 40

  validation {
    condition     = var.root_volume_gb >= 30
    error_message = "The images alone need about 15 GB: use at least 30 GB."
  }
}

variable "compose_version" {
  description = "Docker compose plugin version installed by user data."
  type        = string
  default     = "2.29.7"
}

variable "subnet_id" {
  type = string
}

variable "security_group_id" {
  type = string
}

variable "bucket_arns" {
  description = "S3 buckets the host may read and write."
  type        = list(string)
}

variable "ecr_repository_arns" {
  description = "ECR repositories the host may pull from."
  type        = list(string)
}

variable "log_group_name" {
  type = string
}

variable "log_group_arn" {
  type = string
}
