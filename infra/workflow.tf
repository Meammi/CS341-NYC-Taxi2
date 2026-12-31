locals {
  # Keep original month in the input of every state that may need to release the lock.
  fail        = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.error", Next = "ReleaseFailed" }]
  source_fail = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.failure", Next = "SourceFailed" }]
  task = {
    Type     = "Task"
    Resource = aws_lambda_function.task.arn
  }
  athena = {
    Type     = "Task"
    Resource = "arn:aws:states:::athena:startQueryExecution.sync"
    Catch    = local.fail
  }
  query = {
    WorkGroup             = aws_athena_workgroup.taxi.name
    QueryExecutionContext = { Database = aws_glue_catalog_database.taxi.name }
  }
}

resource "aws_sfn_state_machine" "monthly" {
  name       = local.name
  role_arn   = aws_iam_role.execution["states"].arn
  depends_on = [aws_iam_role_policy.lambda, aws_iam_role_policy.states]
  definition = jsonencode({
    StartAt = "Lock"
    States = {
      Lock = merge(local.task, {
        Parameters = { action = "Lock", "job.$" = "$", "execution.$" = "$$.Execution.Id" }
        Next       = "CheckBatch"
      })
      CheckBatch = merge(local.task, {
        Parameters = { action = "CheckBatch", "job.$" = "$" }
        Catch      = local.fail
        Next       = "AlreadyDone"
      })
      AlreadyDone = {
        Type    = "Choice"
        Choices = [{ Variable = "$.skip", BooleanEquals = true, Next = "Release" }]
        Default = "Sources"
      }
      Sources = {
        Type           = "Map"
        ItemsPath      = "$.sources"
        MaxConcurrency = 4
        ResultPath     = "$.outcomes"
        Catch          = local.fail
        Next           = "Prepare"
        ItemProcessor = {
          ProcessorConfig = { Mode = "INLINE" }
          StartAt         = "Ingest"
          States = {
            SourceFailed = {
              Type       = "Pass"
              Parameters = { "kind.$" = "$.kind", "error.$" = "$.failure.Error" }
              End        = true
            }
            Ingest = merge(local.task, {
              Catch      = local.source_fail
              Parameters = { action = "Ingest", "job.$" = "$" }
              Retry      = [{ ErrorEquals = ["URLError", "TimeoutError", "Lambda.ServiceException", "Lambda.TooManyRequestsException"], IntervalSeconds = 3, MaxAttempts = 2, BackoffRate = 2 }]
              Next       = "Reuse"
            })
            Reuse = {
              Type    = "Choice"
              Choices = [{ Variable = "$.reuse", BooleanEquals = true, Next = "Reused" }]
              Default = "Validate"
            }
            Reused = { Type = "Succeed" }
            Validate = merge(local.task, {
              Catch      = local.source_fail
              Parameters = { action = "Validate", "job.$" = "$" }
              Next       = "Transform"
            })
            Transform = merge(local.task, {
              Catch      = local.source_fail
              Parameters = { action = "Transform", "job.$" = "$" }
              End        = true
            })
          }
        }
      }
      Prepare = merge(local.task, {
        Parameters = { action = "Prepare", "job.$" = "$" }
        ResultPath = "$.sql"
        Catch      = local.fail
        Next       = "Integrate"
      })
      Integrate = merge(local.athena, {
        Parameters = merge(local.query, { "QueryString.$" = "$.sql.merge" })
        ResultPath = null
        Next       = "Verify"
      })
      Verify = merge(local.athena, {
        Parameters = merge(local.query, { "QueryString.$" = "$.sql.verify" })
        ResultPath = "$.verification"
        Next       = "Publish"
      })
      Publish = merge(local.task, {
        Parameters = { action = "Publish", "job.$" = "$" }
        ResultPath = "$.summary"
        Catch      = local.fail
        Next       = "Release"
      })
      Release = merge(local.task, {
        Parameters = { action = "Release", "job.$" = "$" }
        End        = true
      })
      ReleaseFailed = merge(local.task, {
        Parameters = { action = "Release", "job.$" = "$" }
        Next       = "Failed"
      })
      Failed = { Type = "Fail", ErrorPath = "$.error.Error", CausePath = "$.error.Cause" }
    }
  })
}
