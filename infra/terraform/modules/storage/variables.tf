variable "name" {
  description = "Name prefix for the buckets."
  type        = string
}

variable "suffix" {
  description = "Globally unique suffix (bucket names are global), e.g. the account id."
  type        = string
}

variable "bronze_retention_days" {
  description = "Days before bronze objects are deleted (must exceed the 30-day IA transition)."
  type        = number
  default     = 180

  validation {
    condition     = var.bronze_retention_days > 30
    error_message = "bronze_retention_days must be greater than 30."
  }
}

variable "force_destroy" {
  description = "Allow terraform destroy to delete non-empty buckets (dev only)."
  type        = bool
  default     = false
}
