variable "name" {
  type = string
}

variable "project_tag" {
  description = "Value of the Project cost-allocation tag (activate it in Billing first)."
  type        = string
}

variable "monthly_limit_usd" {
  type    = number
  default = 80

  validation {
    condition     = var.monthly_limit_usd > 0
    error_message = "monthly_limit_usd must be positive."
  }
}

variable "emails" {
  description = "Recipients of the budget notifications."
  type        = list(string)
  default     = []
}
