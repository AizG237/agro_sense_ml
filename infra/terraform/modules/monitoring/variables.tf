variable "name" {
  type = string
}

variable "region" {
  type = string
}

variable "instance_id" {
  description = "Host to watch (null = log group and topic only)."
  type        = string
  default     = null
}

variable "log_retention_days" {
  type    = number
  default = 14
}

variable "alert_emails" {
  description = "Email addresses subscribed to the alert topic (each must confirm)."
  type        = list(string)
  default     = []
}
