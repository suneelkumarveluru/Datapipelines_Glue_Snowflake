#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
: "${STACK_NAME:?Set STACK_NAME}"
: "${BUCKET_NAME:?Set BUCKET_NAME}"
: "${SECRET_ARN:?Set SECRET_ARN}"
params=("BucketName=$BUCKET_NAME" "SecretArn=$SECRET_ARN")
if [[ -n "${AUTO_TRIGGER:-}" ]]; then params+=("AutoTrigger=$AUTO_TRIGGER"); fi
if [[ -n "${SNOWFLAKE_IAM_USER_ARN:-}" || -n "${SNOWFLAKE_EXTERNAL_ID:-}" ]]; then
  : "${SNOWFLAKE_IAM_USER_ARN:?Supply both trust parameters}"
  : "${SNOWFLAKE_EXTERNAL_ID:?Supply both trust parameters}"
  params+=("SnowflakeIamUserArn=$SNOWFLAKE_IAM_USER_ARN" "SnowflakeExternalId=$SNOWFLAKE_EXTERNAL_ID")
fi
aws cloudformation deploy --template-file enterprise/infrastructure/retail.yaml \
  --stack-name "$STACK_NAME" --capabilities CAPABILITY_IAM --parameter-overrides "${params[@]}" \
  --no-fail-on-empty-changes
python enterprise/scripts/package_artifacts.py --output build/retail_pipeline.zip
aws s3 cp build/retail_pipeline.zip "s3://$BUCKET_NAME/artifacts/retail_pipeline.zip"
aws s3 cp enterprise/src/retail_cdc_job.py "s3://$BUCKET_NAME/artifacts/retail_cdc_job.py"
aws cloudformation describe-stacks --stack-name "$STACK_NAME" --query 'Stacks[0].Outputs' --output table
