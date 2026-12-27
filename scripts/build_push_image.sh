#!/usr/bin/env bash
# Build the custom EMR Serverless image and push it to ECR.
set -euo pipefail

if [ -z "${AWS_REGION:-}" ]; then
  echo "Run 'source .env' first." >&2
  exit 1
fi

ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
REPO_NAME="${ECR_REPO_NAME:-newsdata-emr-embeddings}"
IMAGE_URI="${ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com/${REPO_NAME}:latest"

echo "target: $IMAGE_URI"
echo

# The EMR Serverless base image lives in the ECR *public* gallery, which is a
# separate registry from your private ECR and needs its own login. Public ECR
# auth is always us-east-1 regardless of the region you deploy to.
echo "==> authenticating to public ECR (for the base image)"
aws ecr-public get-login-password --region us-east-1 \
  | docker login --username AWS --password-stdin public.ecr.aws

echo "==> authenticating to private ECR (for the push)"
aws ecr get-login-password --region "$AWS_REGION" \
  | docker login --username AWS --password-stdin "${ACCOUNT_ID}.dkr.ecr.${AWS_REGION}.amazonaws.com"

echo "==> building (linux/amd64 - this runs under emulation on Apple Silicon)"
time docker build \
  --platform linux/amd64 \
  -f docker/Dockerfile.embeddings \
  -t "$IMAGE_URI" \
  .

echo "==> pushing"
time docker push "$IMAGE_URI"

echo
echo "image pushed: $IMAGE_URI"
echo "add to .env:  export EMR_IMAGE_URI=$IMAGE_URI"
