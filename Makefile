# Operational shortcuts for the pipeline.
#
# Every target assumes `source .env` has been run, except `infra-up`, which
# creates the infrastructure that generates .env in the first place.

SHELL := /bin/bash
.DEFAULT_GOAL := help

help:  ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

# --- Infrastructure --------------------------------------------------------

infra-init:  ## terraform init
	terraform -chdir=infra init

infra-plan:  ## Preview infrastructure changes
	terraform -chdir=infra plan

infra-up:  ## Create infrastructure and write .env
	terraform -chdir=infra apply -auto-approve
	terraform -chdir=infra output -raw env_exports > .env
	@echo "Set AWS_PROFILE in .env, then: source .env"

infra-down:  ## Destroy all infrastructure
	terraform -chdir=infra destroy

infra-fmt:  ## Format Terraform
	terraform -chdir=infra fmt -recursive

# --- Pipeline --------------------------------------------------------------

data:  ## Download the source corpus from Kaggle
	mkdir -p data
	kaggle datasets download -d davidmckinley/all-the-news-dataset -p data/

ingest:  ## Sample the corpus and upload the raw zone to S3
	python3 src/ingest/sample_and_upload.py
	aws s3 sync data/raw/ s3://$$DATA_BUCKET/raw/ --region $$AWS_REGION
	aws glue start-crawler --name $$RAW_CRAWLER --region $$AWS_REGION

process:  ## Run the Spark clean/tokenize job on EMR Serverless
	./scripts/submit_spark.sh
	./scripts/clean_s3_markers.sh processed/
	aws glue start-crawler --name $$PROCESSED_CRAWLER --region $$AWS_REGION

embed:  ## Generate embeddings via SageMaker Processing
	python3 scripts/run_embeddings.py
	./scripts/clean_s3_markers.sh curated/
	aws glue start-crawler --name $$CURATED_CRAWLER --region $$AWS_REGION

embed-local:  ## Generate embeddings on this machine instead (fallback)
	python3 src/embeddings/embed_local.py
	aws glue start-crawler --name $$CURATED_CRAWLER --region $$AWS_REGION

# --- Verification ----------------------------------------------------------

tables:  ## List catalogued tables
	aws glue get-tables --database-name $$GLUE_DB --region $$AWS_REGION \
		--query 'TableList[].Name'

validate:  ## Run the validation queries
	./scripts/athena.sh "SELECT COUNT(*) AS raw_rows FROM raw"
	./scripts/athena.sh "SELECT COUNT(*) AS processed_rows FROM processed"
	./scripts/athena.sh "SELECT COUNT(*) AS embedded_rows FROM embeddings"

search:  ## Run the semantic nearest-neighbour demo
	./scripts/athena.sh "$$(grep -v '^--' sql/nearest_neighbours.sql | tr '\n' ' ' | sed 's/;//')"

cost:  ## Show month-to-date spend
	aws ce get-cost-and-usage \
		--time-period Start=$$(date -u +%Y-%m-01),End=$$(date -u +%Y-%m-%d) \
		--granularity MONTHLY --metrics UnblendedCost \
		--region us-east-1 --query 'ResultsByTime[0].Total.UnblendedCost'

.PHONY: help infra-init infra-plan infra-up infra-down infra-fmt \
        data ingest process embed embed-local tables validate search cost
