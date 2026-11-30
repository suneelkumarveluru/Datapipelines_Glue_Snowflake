#!/usr/bin/env bash
set -euo pipefail

# Run from the repo root; AWS credentials and default region must be configured.
: "${STACK_NAME:?Set STACK_NAME}"
: "${BUCKET_NAME:?Set BUCKET_NAME to a globally unique S3 bucket name}"
: "${SECRET_ARN:?Set SECRET_ARN to the Snowflake Secrets Manager secret ARN}"

params=("BucketName=$BUCKET_NAME" "SnowflakeSecretArn=$SECRET_ARN")
if [[ -n "${SNOWFLAKE_IAM_USER_ARN:-}" || -n "${SNOWFLAKE_EXTERNAL_ID:-}" ]]; then
  : "${SNOWFLAKE_IAM_USER_ARN:?Supply both Snowflake trust parameters}"
  : "${SNOWFLAKE_EXTERNAL_ID:?Supply both Snowflake trust parameters}"
  params+=("SnowflakeIamUserArn=$SNOWFLAKE_IAM_USER_ARN" "SnowflakeExternalId=$SNOWFLAKE_EXTERNAL_ID")
fi
aws cloudformation deploy --template-file infrastructure/pipeline.yaml \
  --stack-name "$STACK_NAME" --capabilities CAPABILITY_IAM \
  --parameter-overrides "${params[@]}" --no-fail-on-empty-changes
aws s3 cp src/glue_orders_job.py "s3://$BUCKET_NAME/artifacts/glue_orders_job.py"
aws cloudformation describe-stacks --stack-name "$STACK_NAME" \
  --query 'Stacks[0].Outputs' --output table
