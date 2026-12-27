# EMR Serverless, not a classic EMR cluster.
#
# Classic EMR: 10-15 min provisioning, billed for the whole cluster lifetime
# including idle time. EMR Serverless: sub-minute start, billed per second of
# actual vCPU/memory used. Same Spark, same EMR runtime, far cheaper for
# bursty work like this.
resource "aws_emrserverless_application" "spark" {
  name          = "${local.name_prefix}-spark"
  release_label = var.emr_release_label
  type          = "spark"

  # THE cost guardrail. Without this, Spark autoscaling will happily request
  # far more capacity than this workload needs and bill you for it.
  maximum_capacity {
    cpu    = var.emr_max_cpu
    memory = var.emr_max_memory
  }

  # Start on job submit, stop when idle. Prevents the classic mistake of
  # leaving capacity warm overnight.
  auto_start_configuration {
    enabled = true
  }

  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = var.emr_idle_timeout_minutes
  }
}
