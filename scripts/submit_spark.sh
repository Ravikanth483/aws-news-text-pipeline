#!/usr/bin/env bash
# Upload the Spark job to S3 and run it on EMR Serverless, then block until done.
#
# EMR Serverless is asynchronous: start-job-run returns an id immediately and
# the job starts the application if it is stopped. This polls to completion and
# prints the driver logs location on failure.
set -euo pipefail

if [ -z "${EMR_APP_ID:-}" ]; then
  echo "Run 'source .env' first." >&2
  exit 1
fi

JOB_SCRIPT="src/spark/clean_tokenize.py"
S3_SCRIPT="s3://$ARTIFACTS_BUCKET/scripts/clean_tokenize.py"

echo "uploading job script..."
aws s3 cp "$JOB_SCRIPT" "$S3_SCRIPT" --region "$AWS_REGION"

echo "submitting job run..."
RUN_ID=$(aws emr-serverless start-job-run \
  --application-id "$EMR_APP_ID" \
  --execution-role-arn "$EMR_ROLE_ARN" \
  --region "$AWS_REGION" \
  --name "clean-tokenize-$(date +%Y%m%d-%H%M%S)" \
  --job-driver "{
    \"sparkSubmit\": {
      \"entryPoint\": \"$S3_SCRIPT\",
      \"entryPointArguments\": [
        \"--input-path\", \"s3://$DATA_BUCKET/raw/\",
        \"--output-path\", \"s3://$DATA_BUCKET/processed/\",
        \"--quality-report-path\", \"s3://$ARTIFACTS_BUCKET/quality/clean_tokenize/\"
      ],
      \"sparkSubmitParameters\": \"--conf spark.executor.cores=2 --conf spark.executor.memory=4g --conf spark.driver.cores=1 --conf spark.driver.memory=4g --conf spark.executor.instances=2\"
    }
  }" \
  --configuration-overrides "{
    \"monitoringConfiguration\": {
      \"s3MonitoringConfiguration\": {
        \"logUri\": \"s3://$ARTIFACTS_BUCKET/logs/\"
      }
    }
  }" \
  --query 'jobRunId' --output text)

echo "job run id: $RUN_ID"
echo

while true; do
  STATE=$(aws emr-serverless get-job-run \
    --application-id "$EMR_APP_ID" --job-run-id "$RUN_ID" \
    --region "$AWS_REGION" --query 'jobRun.state' --output text)
  echo "$(date +%T)  $STATE"
  case "$STATE" in
    SUCCESS) break ;;
    FAILED|CANCELLED)
      echo >&2
      aws emr-serverless get-job-run --application-id "$EMR_APP_ID" --job-run-id "$RUN_ID" \
        --region "$AWS_REGION" --query 'jobRun.stateDetails' --output text >&2
      echo >&2
      echo "driver logs:" >&2
      echo "  aws s3 ls s3://$ARTIFACTS_BUCKET/logs/applications/$EMR_APP_ID/jobs/$RUN_ID/SPARK_DRIVER/ --region $AWS_REGION" >&2
      exit 1 ;;
  esac
  sleep 20
done

echo
echo "billed resource utilization:"
aws emr-serverless get-job-run --application-id "$EMR_APP_ID" --job-run-id "$RUN_ID" \
  --region "$AWS_REGION" --query 'jobRun.billedResourceUtilization'

echo
echo "quality report:"
aws s3 cp "s3://$ARTIFACTS_BUCKET/quality/clean_tokenize/" - --recursive --exclude "*" --include "*.json" --region "$AWS_REGION" 2>/dev/null || true
