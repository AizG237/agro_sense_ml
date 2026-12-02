variable "name" {
  description = "Repository namespace (repositories are <name>/<service>)."
  type        = string
}

variable "repositories" {
  description = "Service images to host."
  type        = list(string)
}

variable "keep_images" {
  description = "Number of images kept per repository."
  type        = number
  default     = 10
}

variable "force_delete" {
  description = "Allow terraform destroy to delete repositories that still hold images (dev only)."
  type        = bool
  default     = false
}
