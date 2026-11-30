#!/usr/bin/env bash
set -euo pipefail
: "${STACK_NAME:?Set STACK_NAME}"
batch=${1:?Usage: bash scripts/run_batch.sh YYYY-MM-DD}
[[ "$batch" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || { echo 'Invalid batch date' >&2; exit 1; }
arn=$(aws cloudformation describe-stacks --stack-name "$STACK_NAME" \
  --query "Stacks[0].Outputs[?OutputKey=='StateMachineArn'].OutputValue | [0]" --output text)
aws stepfunctions start-execution --state-machine-arn "$arn" \
  --input "{\"batch_date\":\"$batch\"}"
