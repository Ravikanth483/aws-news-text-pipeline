terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }
}

provider "aws" {
  region = var.region

  # Empty profile falls back to the standard credential chain (env vars,
  # instance role, default profile). `aws login` writes session credentials
  # that the provider does not resolve by profile name, so we export them to
  # the environment instead. See README "Credentials".
  profile = var.aws_profile != "" ? var.aws_profile : null

  default_tags {
    tags = {
      Project     = var.project_name
      ManagedBy   = "terraform"
      CostCenter  = "personal-portfolio"
    }
  }
}
