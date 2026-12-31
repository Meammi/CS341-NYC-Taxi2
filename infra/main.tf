variable "region" {
  type    = string
  default = "ap-southeast-1"
}

provider "aws" {
  region = var.region
}

resource "aws_s3_bucket" "store" {
  for_each      = toset(["lake", "results"])
  bucket_prefix = "bigdata-taxi-${each.key}-"
  force_destroy = true
}

locals {
  lake    = aws_s3_bucket.store["lake"]
  results = aws_s3_bucket.store["results"]
  name    = local.lake.bucket
  columns = {
    taxi_type           = "string"
    pickup_datetime     = "timestamp"
    dropoff_datetime    = "timestamp"
    pickup_location_id  = "bigint"
    dropoff_location_id = "bigint"
  }
}

resource "aws_athena_workgroup" "taxi" {
  name          = local.name
  force_destroy = true
  configuration {
    enforce_workgroup_configuration = true
    result_configuration {
      output_location = "s3://${local.results.bucket}/queries/"
    }
  }
}

resource "aws_glue_catalog_database" "taxi" {
  name = replace(local.name, "-", "_")
}

resource "aws_glue_catalog_table" "trips" {
  for_each      = toset(["trusted", "transformed"])
  name          = each.key
  database_name = aws_glue_catalog_database.taxi.name
  table_type    = "EXTERNAL_TABLE"
  parameters = merge({
    "classification"            = "parquet"
    "projection.enabled"        = "true"
    "projection.batch.type"     = "injected"
    "storage.location.template" = "s3://${local.name}/${each.key}/$${batch}/${each.key == "trusted" ? "" : "$${source_type}/"}data/"
    }, each.key == "trusted" ? {} : {
    "projection.source_type.type"   = "enum"
    "projection.source_type.values" = "yellow,green,fhv,fhvhv"
  })
  partition_keys {
    name = "batch"
    type = "string"
  }
  dynamic "partition_keys" {
    for_each = each.key == "trusted" ? [] : ["source_type"]
    content {
      name = partition_keys.value
      type = "string"
    }
  }
  storage_descriptor {
    location      = "s3://${local.name}/${each.key}/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }
    dynamic "columns" {
      for_each = local.columns
      content {
        name = columns.key
        type = columns.value
      }
    }
  }
}

resource "aws_iam_role" "execution" {
  for_each = { lambda = "bigdata-lambda-role", states = "bigdata-stepfunctions-role" }
  name     = each.value
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "${each.key}.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_cloudwatch_log_group" "task" {
  name              = "/aws/lambda/${local.name}"
  retention_in_days = 7
}

resource "aws_s3_object" "package" {
  bucket      = local.results.bucket
  key         = "deploy/package.zip"
  source      = "${path.module}/package.zip"
  source_hash = filebase64sha256("${path.module}/package.zip")
}

resource "aws_lambda_function" "task" {
  function_name = local.name
  role          = aws_iam_role.execution["lambda"].arn
  handler       = "pipeline.handler"
  runtime       = "python3.12"
  memory_size   = 3008
  timeout       = 900
  ephemeral_storage {
    size = 4096
  }
  environment {
    variables = { LAKE = local.name }
  }
  s3_bucket        = aws_s3_object.package.bucket
  s3_key           = aws_s3_object.package.key
  source_code_hash = aws_s3_object.package.source_hash
}

output "pipeline" {
  value = {
    arn      = aws_sfn_state_machine.monthly.arn
    region   = var.region
    lake     = local.name
    database = aws_glue_catalog_database.taxi.name
    group    = aws_athena_workgroup.taxi.name
  }
}
