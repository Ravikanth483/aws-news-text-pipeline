resource "aws_glue_catalog_database" "main" {
  name        = replace("${local.name_prefix}_catalog", "-", "_")
  description = "Catalog for raw and processed newspaper text."
}

# Crawler over the raw zone. This is the "automated schema detection" step:
# it reads a sample of the files and writes the inferred schema into the
# Glue Data Catalog so Athena and Spark can both query it by table name.
resource "aws_glue_crawler" "raw" {
  name          = "${local.name_prefix}-raw-crawler"
  role          = aws_iam_role.glue_crawler.arn
  database_name = aws_glue_catalog_database.main.name

  s3_target {
    path = "s3://${aws_s3_bucket.data.bucket}/raw/"
  }

  # Keep manual schema fixes when re-crawling, but pick up new partitions.
  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "LOG"
  }

  configuration = jsonencode({
    Version = 1.0
    Grouping = {
      TableGroupingPolicy = "CombineCompatibleSchemas"
    }
    CrawlerOutput = {
      Partitions = { AddOrUpdateBehavior = "InheritFromTable" }
    }
  })
}

# Second crawler over the processed zone so the Parquet output is queryable too.
resource "aws_glue_crawler" "processed" {
  name          = "${local.name_prefix}-processed-crawler"
  role          = aws_iam_role.glue_crawler.arn
  database_name = aws_glue_catalog_database.main.name

  s3_target {
    path = "s3://${aws_s3_bucket.data.bucket}/processed/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }
}

# Crawler over the curated zone (embeddings), so the vectors are queryable
# through the same catalog as the rest of the lake.
resource "aws_glue_crawler" "curated" {
  name          = "${local.name_prefix}-curated-crawler"
  role          = aws_iam_role.glue_crawler.arn
  database_name = aws_glue_catalog_database.main.name

  # Point at the dataset root, not the zone root. Crawling curated/ makes
  # Glue treat each year=/ directory as its own dataset and emit one table
  # per year instead of a single partitioned table.
  s3_target {
    path = "s3://${aws_s3_bucket.data.bucket}/curated/embeddings/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  configuration = jsonencode({
    Version = 1.0
    Grouping = {
      TableGroupingPolicy = "CombineCompatibleSchemas"
    }
    CrawlerOutput = {
      Partitions = { AddOrUpdateBehavior = "InheritFromTable" }
    }
  })
}
