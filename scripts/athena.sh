#!/usr/bin/env bash
# Run an Athena query and print the results.
#
# Athena's CLI is asynchronous: you submit a query, poll for completion,
# then fetch results. This wraps that into one blocking call.
#
# Usage:  ./scripts/athena.sh "SELECT * FROM raw_raw LIMIT 5"
set -euo pipefail

if [ -z "${GLUE_DB:-}" ]; then
  echo "Run 'source .env' first." >&2
  exit 1
fi

QUERY="$1"

QID=$(aws athena start-query-execution \
  --query-string "$QUERY" \
  --query-execution-context "Database=$GLUE_DB" \
  --work-group "$ATHENA_WG" \
  --region "$AWS_REGION" \
  --query 'QueryExecutionId' --output text)

echo "query id: $QID" >&2

while true; do
  read -r STATE REASON <<< "$(aws athena get-query-execution \
    --query-execution-id "$QID" --region "$AWS_REGION" \
    --query 'QueryExecution.Status.[State,StateChangeReason]' --output text)"
  case "$STATE" in
    SUCCEEDED) break ;;
    FAILED|CANCELLED)
      echo "QUERY $STATE: $REASON" >&2
      exit 1 ;;
    *) sleep 2 ;;
  esac
done

# Report what it cost to scan - this is the number that matters for Athena bills.
SCANNED=$(aws athena get-query-execution --query-execution-id "$QID" --region "$AWS_REGION" \
  --query 'QueryExecution.Statistics.DataScannedInBytes' --output text)
echo "scanned: $(( SCANNED / 1024 / 1024 )) MB" >&2

aws athena get-query-results --query-execution-id "$QID" --region "$AWS_REGION" \
  --query 'ResultSet.Rows[].Data[].VarCharValue' --output text
