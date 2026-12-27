# Dedicated workgroup rather than the shared "primary" one, so the query
# result location and the cost cutoff are declared in code.
resource "aws_athena_workgroup" "main" {
  name          = "${local.name_prefix}-wg"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true

    # Athena charges per TB scanned. This kills any query that would scan
    # more than the configured limit, which is the guard against a careless
    # SELECT * on an unpartitioned table.
    bytes_scanned_cutoff_per_query = var.athena_bytes_scanned_cutoff

    result_configuration {
      output_location = "s3://${aws_s3_bucket.artifacts.bucket}/athena-results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}
