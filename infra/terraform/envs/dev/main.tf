data "aws_caller_identity" "current" {}

locals {
  name = "${var.project}-${var.environment}"
  # Images built by CI (services/*/Dockerfile).
  services = ["spark-base", "streaming", "simulator", "training", "mlflow", "api"]
}

module "network" {
  source = "../../modules/network"
  name   = local.name
  region = var.region
}

module "storage" {
  source        = "../../modules/storage"
  name          = local.name
  suffix        = data.aws_caller_identity.current.account_id
  force_destroy = var.force_destroy
}

module "ecr" {
  source       = "../../modules/ecr"
  name         = var.project
  repositories = local.services
  force_delete = var.force_destroy
}

module "monitoring" {
  source       = "../../modules/monitoring"
  name         = local.name
  region       = var.region
  instance_id  = var.create_instance ? module.compute[0].instance_id : null
  alert_emails = var.alert_emails
}

module "compute" {
  count               = var.create_instance ? 1 : 0
  source              = "../../modules/compute"
  name                = local.name
  region              = var.region
  instance_type       = var.instance_type
  subnet_id           = module.network.subnet_id
  security_group_id   = module.network.instance_security_group_id
  bucket_arns         = values(module.storage.bucket_arns)
  ecr_repository_arns = module.ecr.repository_arns
  log_group_name      = module.monitoring.log_group_name
  log_group_arn       = module.monitoring.log_group_arn
}

module "budget" {
  source            = "../../modules/budget"
  name              = local.name
  project_tag       = var.project
  monthly_limit_usd = var.monthly_budget_usd
  emails            = var.alert_emails
}
