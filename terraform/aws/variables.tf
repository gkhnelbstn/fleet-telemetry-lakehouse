variable "region" {
  type    = string
  default = "eu-north-1" # Stockholm: closest AWS region to the Helsinki data
}

variable "name_prefix" {
  type    = string
  default = "fleet-lakehouse"
}

variable "noncurrent_version_days" {
  type    = number
  default = 30
}

variable "bronze_ia_after_days" {
  type    = number
  default = 30
}

variable "job_principals" {
  description = "AWS services allowed to assume the jobs role."
  type        = list(string)
  default     = ["ec2.amazonaws.com", "elasticmapreduce.amazonaws.com"]
}
