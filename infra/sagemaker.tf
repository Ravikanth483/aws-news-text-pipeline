# Execution role for SageMaker Processing jobs.
#
# Why SageMaker Processing rather than a custom EMR Serverless image:
#   sentence-transformers needs torch, which is far too large for --py-files
#   or a venv archive, so EMR would require building and pushing a custom
#   container image. SageMaker maintains prebuilt PyTorch containers, so the
#   same dependency problem is solved with a requirements.txt. Both run on
#   AWS and both are orchestratable from Step Functions; this one costs an
#   afternoon less. See docker/Dockerfile.embeddings for the path not taken.
data "aws_iam_policy_document" "sagemaker_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["sagemaker.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "sagemaker_processing" {
  name               = "${local.name_prefix}-sagemaker-processing"
  assume_role_policy = data.aws_iam_policy_document.sagemaker_assume.json
}

data "aws_iam_policy_document" "sagemaker_processing" {
  statement {
    actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = [
      "${aws_s3_bucket.data.arn}/*",
      "${aws_s3_bucket.artifacts.arn}/*",
    ]
  }
  statement {
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.data.arn, aws_s3_bucket.artifacts.arn]
  }
  statement {
    actions = [
      "logs:CreateLogGroup", "logs:CreateLogStream",
      "logs:PutLogEvents", "logs:DescribeLogStreams",
    ]
    resources = ["arn:aws:logs:*:*:*"]
  }
  # Pull the managed PyTorch container from the AWS Deep Learning Containers
  # registry. Read-only: we are consuming AWS's image, not publishing one.
  statement {
    actions = [
      "ecr:GetAuthorizationToken",
      "ecr:BatchCheckLayerAvailability",
      "ecr:GetDownloadUrlForLayer",
      "ecr:BatchGetImage",
    ]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "sagemaker_processing" {
  name   = "processing-access"
  role   = aws_iam_role.sagemaker_processing.id
  policy = data.aws_iam_policy_document.sagemaker_processing.json
}

output "sagemaker_role_arn" {
  value = aws_iam_role.sagemaker_processing.arn
}
