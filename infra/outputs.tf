output "data_bucket" {
  description = "Raw and processed data live here."
  value       = aws_s3_bucket.data.bucket
}

output "artifacts_bucket" {
  description = "Spark scripts, EMR logs, Athena query results."
  value       = aws_s3_bucket.artifacts.bucket
}

output "glue_database" {
  value = aws_glue_catalog_database.main.name
}

output "raw_crawler_name" {
  value = aws_glue_crawler.raw.name
}

output "processed_crawler_name" {
  value = aws_glue_crawler.processed.name
}

output "curated_crawler_name" {
  value = aws_glue_crawler.curated.name
}

output "emr_application_id" {
  value = aws_emrserverless_application.spark.id
}

output "emr_job_role_arn" {
  value = aws_iam_role.emr_job.arn
}

output "athena_workgroup" {
  value = aws_athena_workgroup.main.name
}

# Convenience block: everything the shell scripts need, in one place.
output "env_exports" {
  description = "Run: terraform output -raw env_exports > ../.env && source ../.env"
  value       = <<-EOT
    export DATA_BUCKET=${aws_s3_bucket.data.bucket}
    export ARTIFACTS_BUCKET=${aws_s3_bucket.artifacts.bucket}
    export GLUE_DB=${aws_glue_catalog_database.main.name}
    export RAW_CRAWLER=${aws_glue_crawler.raw.name}
    export PROCESSED_CRAWLER=${aws_glue_crawler.processed.name}
    export CURATED_CRAWLER=${aws_glue_crawler.curated.name}
    export EMR_APP_ID=${aws_emrserverless_application.spark.id}
    export EMR_ROLE_ARN=${aws_iam_role.emr_job.arn}
    export ATHENA_WG=${aws_athena_workgroup.main.name}
    export SAGEMAKER_ROLE_ARN=${aws_iam_role.sagemaker_processing.arn}
    export AWS_PROFILE=${var.aws_profile}
    export AWS_REGION=${var.region}
  EOT
}
