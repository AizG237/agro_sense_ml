# AWS-side safety net. Application metrics stay in Prometheus/Grafana on the
# host; CloudWatch covers what Prometheus cannot see when the host is down.

resource "aws_cloudwatch_log_group" "containers" {
  name              = "/${var.name}/containers"
  retention_in_days = var.log_retention_days
}

resource "aws_sns_topic" "alerts" {
  name              = "${var.name}-alerts"
  kms_master_key_id = "alias/aws/sns"
}

resource "aws_sns_topic_subscription" "email" {
  for_each  = toset(var.alert_emails)
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = each.value
}

# Count Python tracebacks in container logs.
resource "aws_cloudwatch_log_metric_filter" "tracebacks" {
  name           = "${var.name}-tracebacks"
  log_group_name = aws_cloudwatch_log_group.containers.name
  pattern        = "\"Traceback (most recent call last)\""

  metric_transformation {
    name          = "Tracebacks"
    namespace     = "AgroSense"
    value         = "1"
    default_value = "0"
  }
}

resource "aws_cloudwatch_metric_alarm" "tracebacks" {
  alarm_name          = "${var.name}-tracebacks"
  alarm_description   = "Python exceptions in container logs (see docs/runbook.md)."
  namespace           = "AgroSense"
  metric_name         = "Tracebacks"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 5
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

resource "aws_cloudwatch_metric_alarm" "status_check" {
  count               = var.instance_id == null ? 0 : 1
  alarm_name          = "${var.name}-host-status-check"
  alarm_description   = "EC2 system status check failed: the instance is recovered automatically."
  namespace           = "AWS/EC2"
  metric_name         = "StatusCheckFailed_System"
  dimensions          = { InstanceId = var.instance_id }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 2
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = ["arn:aws:automate:${var.region}:ec2:recover", aws_sns_topic.alerts.arn]
}

resource "aws_cloudwatch_metric_alarm" "cpu" {
  count               = var.instance_id == null ? 0 : 1
  alarm_name          = "${var.name}-host-cpu"
  alarm_description   = "Host CPU above 85 % for 15 minutes (t3 credits are being burnt)."
  namespace           = "AWS/EC2"
  metric_name         = "CPUUtilization"
  dimensions          = { InstanceId = var.instance_id }
  statistic           = "Average"
  period              = 300
  evaluation_periods  = 3
  threshold           = 85
  comparison_operator = "GreaterThanThreshold"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  ok_actions          = [aws_sns_topic.alerts.arn]
}

resource "aws_cloudwatch_metric_alarm" "cpu_credits" {
  count               = var.instance_id == null ? 0 : 1
  alarm_name          = "${var.name}-host-cpu-credits"
  alarm_description   = "Burstable CPU credits almost exhausted: performance will drop to baseline."
  namespace           = "AWS/EC2"
  metric_name         = "CPUCreditBalance"
  dimensions          = { InstanceId = var.instance_id }
  statistic           = "Minimum"
  period              = 300
  evaluation_periods  = 2
  threshold           = 20
  comparison_operator = "LessThanThreshold"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}
