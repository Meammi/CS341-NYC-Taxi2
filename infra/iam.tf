resource "aws_iam_role_policy" "lambda" {
  name = "taxi-processing"
  role = aws_iam_role.execution["lambda"].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"]
        Resource = [local.lake.arn, local.results.arn]
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
        Resource = "${local.lake.arn}/*"
      },
      {
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "${local.results.arn}/queries/*"
      },
      {
        Effect   = "Allow"
        Action   = "athena:GetQueryResults"
        Resource = aws_athena_workgroup.taxi.arn
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "${aws_cloudwatch_log_group.task.arn}:*"
      }
    ]
  })
}

resource "aws_iam_role_policy" "states" {
  name = "taxi-orchestration"
  role = aws_iam_role.execution["states"].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = "lambda:InvokeFunction"
        Resource = aws_lambda_function.task.arn
      },
      {
        Effect   = "Allow"
        Action   = ["athena:StartQueryExecution", "athena:GetQueryExecution", "athena:StopQueryExecution", "athena:GetWorkGroup"]
        Resource = aws_athena_workgroup.taxi.arn
      },
      {
        Effect = "Allow"
        Action = ["glue:GetDatabase", "glue:GetTable", "glue:GetPartitions"]
        Resource = [
          "${split("database/", aws_glue_catalog_database.taxi.arn)[0]}catalog",
          aws_glue_catalog_database.taxi.arn,
          aws_glue_catalog_table.trips["trusted"].arn,
          aws_glue_catalog_table.trips["transformed"].arn
        ]
      },
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"]
        Resource = [local.lake.arn, local.results.arn]
      },
      {
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "${local.lake.arn}/transformed/*"
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
        Resource = ["${local.lake.arn}/trusted/*/data/*", "${local.results.arn}/queries/*"]
      }
    ]
  })
}
