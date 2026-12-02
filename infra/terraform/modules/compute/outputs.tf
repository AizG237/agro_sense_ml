output "instance_id" {
  value = aws_instance.host.id
}

output "role_name" {
  value = aws_iam_role.instance.name
}
