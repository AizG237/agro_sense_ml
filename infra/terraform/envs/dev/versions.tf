terraform {
  required_version = ">= 1.6"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.80"
    }
  }

  # Local state by default. For a shared state, create the bucket and table
  # once, then uncomment and run `terraform init -migrate-state`.
  # backend "s3" {
  #   bucket         = "agrosense-tfstate-<account-id>"
  #   key            = "dev/terraform.tfstate"
  #   region         = "eu-west-3"
  #   dynamodb_table = "agrosense-tflock"
  #   encrypt        = true
  # }
}

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      Project     = var.project
      Environment = var.environment
      ManagedBy   = "terraform"
    }
  }
}
