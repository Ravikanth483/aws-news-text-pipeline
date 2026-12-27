# S3 bucket names are globally unique across all AWS accounts, so we suffix
# with a random value rather than hoping "newsdata-data" is free.
resource "random_id" "suffix" {
  byte_length = 4
}

locals {
  name_prefix   = "${var.project_name}-${random_id.suffix.hex}"
  data_bucket   = "${local.name_prefix}-data"
  artifact_name = "${local.name_prefix}-artifacts"
}

# Data bucket: raw/ -> processed/ -> curated/ zones as prefixes.
# One bucket with prefixes rather than three buckets: fewer moving parts,
# one lifecycle policy, and zone separation is still explicit in the paths.
resource "aws_s3_bucket" "data" {
  bucket        = local.data_bucket
  force_destroy = true # portfolio project: we want `terraform destroy` to actually work
}

# Artifacts bucket: Spark scripts, EMR logs, Athena query results.
# Separated from data so a `destroy` of data never takes your job logs with it.
resource "aws_s3_bucket" "artifacts" {
  bucket        = local.artifact_name
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket                  = aws_s3_bucket.data.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "artifacts" {
  bucket                  = aws_s3_bucket.artifacts.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data" {
  bucket = aws_s3_bucket.data.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "artifacts" {
  bucket = aws_s3_bucket.artifacts.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Expire EMR logs and Athena results so forgotten junk stops costing money.
resource "aws_s3_bucket_lifecycle_configuration" "artifacts" {
  bucket = aws_s3_bucket.artifacts.id

  rule {
    id     = "expire-logs-and-query-results"
    status = "Enabled"

    filter {
      prefix = "logs/"
    }

    expiration {
      days = 7
    }
  }

  rule {
    id     = "expire-athena-results"
    status = "Enabled"

    filter {
      prefix = "athena-results/"
    }

    expiration {
      days = 7
    }
  }
}
