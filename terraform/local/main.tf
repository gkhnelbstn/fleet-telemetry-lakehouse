# Local infrastructure for docker compose, managed the same way as the cloud version:
# the S3 bucket on SeaweedFS (S3-compatible) and the Kafka topic for raw HFP messages.
# `docker compose up` runs this once in the `terraform` service before anything else starts.

terraform {
  required_version = ">= 1.9"
  backend "local" {} # path set at init: compose keeps the state in a volume
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
    kafka = {
      source  = "Mongey/kafka"
      version = "~> 0.13"
    }
  }
}

variable "s3_endpoint" {
  type    = string
  default = "http://seaweedfs:8333"
}

variable "kafka_bootstrap_servers" {
  type    = list(string)
  default = ["kafka:9092"]
}

variable "bucket" {
  type    = string
  default = "lakehouse"
}

variable "hfp_retention_hours" {
  description = "How long Kafka keeps raw HFP. Bronze is the long-term copy; this is replay room."
  type        = number
  default     = 48
}

provider "aws" {
  region                      = "us-east-1"
  access_key                  = "lakehouse"
  secret_key                  = "lakehouse-secret"
  s3_use_path_style           = true
  skip_credentials_validation = true
  skip_requesting_account_id  = true
  skip_metadata_api_check     = true
  skip_region_validation      = true
  endpoints {
    s3 = var.s3_endpoint
  }
}

provider "kafka" {
  bootstrap_servers = var.kafka_bootstrap_servers
  tls_enabled       = false
}

resource "aws_s3_bucket" "lakehouse" {
  bucket        = var.bucket
  force_destroy = true
}

resource "kafka_topic" "hfp_raw" {
  name               = "hfp.raw"
  partitions         = 6 # keyed by vehicle, so one vehicle's messages stay in order
  replication_factor = 1 # single local broker
  config = {
    "retention.ms"     = tostring(var.hfp_retention_hours * 3600 * 1000)
    "compression.type" = "zstd"
    "cleanup.policy"   = "delete"
  }
}

output "lakehouse_root" {
  value = "s3a://${aws_s3_bucket.lakehouse.bucket}"
}
