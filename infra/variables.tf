variable "region" {
  description = "AWS region. Pinned to us-east-2: this account is region-locked to that home region and denies services elsewhere."
  type        = string
  default     = "us-east-2"
}

variable "aws_profile" {
  description = "Named AWS CLI profile. Leave empty to use the standard credential chain (required when using `aws login` session credentials)."
  type        = string
  default     = ""
}

variable "project_name" {
  description = "Prefix for all resource names."
  type        = string
  default     = "newsdata"
}

# Cost guardrails -------------------------------------------------------------

variable "emr_max_cpu" {
  description = "Hard ceiling on EMR Serverless vCPU. Without this, autoscaling can spend your whole budget on one bad job."
  type        = string
  default     = "8 vCPU"
}

variable "emr_max_memory" {
  description = "Hard ceiling on EMR Serverless memory."
  type        = string
  default     = "32 GB"
}

variable "emr_idle_timeout_minutes" {
  description = "Auto-stop the EMR app after this many idle minutes. The single most important cost setting here."
  type        = number
  default     = 5
}

variable "athena_bytes_scanned_cutoff" {
  description = "Kill any Athena query scanning more than this. 1 GB. Athena bills per TB scanned; a runaway SELECT * is how people get surprised."
  type        = number
  default     = 1073741824
}

variable "emr_release_label" {
  description = "EMR release. Bump if Terraform reports this version is unavailable in your region."
  type        = string
  default     = "emr-7.2.0"
}
