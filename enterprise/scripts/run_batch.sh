#!/usr/bin/env bash
set -euo pipefail
: "${STACK_NAME:?Set STACK_NAME}"
batch=${1:?Usage: bash enterprise/scripts/run_batch.sh batch-id}
[[ "$batch" =~ ^[A-Za-z0-9_-]{1,64}$ ]] || { echo 'Invalid batch ID' >&2; exit 1; }
arn=$(aws cloudformation describe-stacks --stack-name "$STACK_NAME" \
  --query "Stacks[0].Outputs[?OutputKey=='WorkflowArn'].OutputValue | [0]" --output text)
aws stepfunctions start-execution --state-machine-arn "$arn" --input "{\"batch_id\":\"$batch\"}"
