output "lakehouse_root" {
  description = "Set LAKEHOUSE_ROOT to this."
  value       = "s3a://${aws_s3_bucket.lakehouse.bucket}"
}

output "jobs_role_arn" {
  value = aws_iam_role.lakehouse_jobs.arn
}
