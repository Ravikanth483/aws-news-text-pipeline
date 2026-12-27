#!/usr/bin/env bash
# Remove Hadoop's zero-byte "_$folder$" directory markers from a prefix.
#
# EMR's S3 client writes these when Spark creates directories. Glue and Athena
# ignore them, but any reader that treats every object as a data file (pyarrow,
# for one) will choke trying to parse a 0-byte file as Parquet.
set -euo pipefail

if [ -z "${DATA_BUCKET:-}" ]; then
  echo "Run 'source .env' first." >&2
  exit 1
fi

PREFIX="${1:-processed/}"

echo "scanning s3://$DATA_BUCKET/$PREFIX for directory markers..."
KEYS=$(aws s3api list-objects-v2 \
  --bucket "$DATA_BUCKET" \
  --prefix "$PREFIX" \
  --region "$AWS_REGION" \
  --query 'Contents[?Size==`0`].Key' \
  --output text | tr '\t' '\n' | grep -F '_$folder$' || true)

if [ -z "$KEYS" ]; then
  echo "none found"
  exit 0
fi

echo "$KEYS" | while IFS= read -r key; do
  [ -z "$key" ] && continue
  echo "  removing $key"
  aws s3api delete-object --bucket "$DATA_BUCKET" --key "$key" --region "$AWS_REGION" >/dev/null
done

echo "done"
