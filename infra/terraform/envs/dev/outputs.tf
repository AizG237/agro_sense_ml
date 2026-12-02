output "instance_id" {
  value = var.create_instance ? module.compute[0].instance_id : null
}

output "ssm_shell" {
  description = "Open a shell on the host (no SSH, no open port)."
  value       = var.create_instance ? "aws ssm start-session --region ${var.region} --target ${module.compute[0].instance_id}" : null
}

output "grafana_tunnel" {
  description = "Forward Grafana to http://localhost:3000."
  value = var.create_instance ? join(" ", [
    "aws ssm start-session --region ${var.region} --target ${module.compute[0].instance_id}",
    "--document-name AWS-StartPortForwardingSession",
    "--parameters portNumber=3000,localPortNumber=3000",
  ]) : null
}

output "buckets" {
  value = module.storage.bucket_names
}

output "ecr_repositories" {
  value = module.ecr.repository_urls
}

output "alerts_topic_arn" {
  value = module.monitoring.sns_topic_arn
}
