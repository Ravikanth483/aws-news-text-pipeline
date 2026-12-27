# AI Text-Ready Data Pipeline

An end-to-end AWS pipeline that turns a raw news corpus into LLM-ready datasets:
ingestion to S3 with automated schema detection, distributed text processing on
Spark, and semantic embeddings for search and retrieval.

> Originally built for Big Data Fundamentals, UMass Dartmouth (Fall 2025).
> Rebuilt and extended December 2026 — the original source was lost, and this
> version adds infrastructure-as-code, data quality gates and cost controls that
> the coursework version did not have.

---

## Architecture

```mermaid
flowchart LR
    K["Kaggle<br/>All the News 2<br/>2.7M articles · 8.8 GB"]
    I["sample_and_upload.py<br/>systematic sample"]
    RAW[("S3 raw/<br/>JSONL · 154 MB<br/>year=/month=")]
    SPARK["EMR Serverless · Spark<br/>clean · normalize · tokenize"]
    PROC[("S3 processed/<br/>Parquet · 92 MB<br/>year=/month=")]
    SM["SageMaker Processing<br/>MiniLM-L6-v2"]
    CUR[("S3 curated/<br/>44,816 × 384-dim vectors")]
    GC[("Glue Data Catalog")]
    A["Athena"]

    K --> I --> RAW --> SPARK --> PROC --> SM --> CUR
    RAW -. crawler .-> GC
    PROC -. crawler .-> GC
    CUR -. crawler .-> GC
    GC --> A
```

| Stage | Service | Why |
|---|---|---|
| Ingest + sample | Python / boto3 | Source is a single 8.8 GB CSV; sampling is a local concern |
| Schema detection | AWS Glue Crawler | Infers schema and partitions without hand-written DDL |
| Text processing | EMR Serverless (Spark) | Distributed cleaning over partitioned data |
| Embeddings | SageMaker Processing | Managed PyTorch container; no custom image to build |
| Query | Athena | Serverless SQL over the catalog |
| Infrastructure | Terraform | Every resource in version control |

---

## Results

### Sampling

The source corpus is 2,688,878 articles. This pipeline processes a
**systematic sample of 46,863** — a fixed fraction drawn from every chunk of the
file rather than the first N rows.

That distinction matters. The source CSV is ordered, so `head(50000)` would have
yielded one or two publications across a few weeks. The systematic sample spans
**2016-01-01 to 2020-03-31 across 51 monthly partitions and 15+ publications**,
which is what makes the partitioning strategy meaningful rather than decorative.

| Publication | Articles |
|---|---|
| Reuters | 14,666 |
| The New York Times | 4,561 |
| CNBC | 4,030 |
| The Hill | 3,895 |
| People | 2,559 |
| *(10 more)* | |

### Data quality

Counts are emitted at every stage and written to S3 as JSON run reports rather
than left in driver logs.

| Stage | In | Out | Dropped | Reason |
|---|---|---|---|---|
| Ingest | 2,688,879 scanned | 46,863 | 1,964 | null article/date/publication |
| | | | 1,019 | article under 200 characters |
| | | | 167 | duplicate title (syndicated reprints) |
| Spark clean | 46,863 | 44,844 | 2,019 | under 50 tokens after cleaning |
| Embeddings | 44,844 | 44,816 | 28 | duplicate document id |

44,816 vectors of 384 dimensions, L2-normalized.

**95.7% retention** through the cleaning stage. The Spark job fails the run
outright if zero rows survive, and warns if retention falls below 80% — a silent
empty output is worse than a loud failure.

### Do the embeddings actually work?

A fair question for any pipeline that ends in vectors. Because the embeddings
are L2-normalized, cosine similarity is a dot product, which Athena can compute
directly — no vector database required to sanity-check the output.

Nearest neighbours for *"Braving dangerous waters, Iranians seek a better life
in Britain"* (Reuters, 2019):

| Similarity | Article |
|---|---|
| 1.0000 | *(the target itself)* |
| 0.5667 | Stena Bulk says it spoke to seized tanker's crew, all safe and well |
| 0.5360 | Iran oil tanker breaks down in Red Sea off Saudi coast |
| 0.5158 | Migrant rescue boat docks at Italy's Lampedusa port |
| 0.5156 | UK concerned by Iran actions, calls for de-escalation |

The model recovered both semantic axes of the target independently — *Iran* and
*migration by sea* — and returned matches for each. The Lampedusa story shares
almost no vocabulary with the query article: no "Iran", no "Britain", no
"braving". Keyword search would not surface it.

The query is in `sql/` and runs in a few seconds.

### Storage and query cost

Partitioning and columnar storage compound:

| Query | Storage | Scanned |
|---|---|---|
| All publications, all years | JSONL | 153 MB |
| One year | JSONL, partitioned | 39 MB |
| One year, selected columns | Parquet, partitioned | < 1 MB |

At Athena's $5/TB, the third query is effectively free.

The processed zone was initially **233 MB — larger than the 154 MB raw zone**,
because the Spark job persisted the article text three times: cased, lowercased,
and as a token array. Dropping the two derived columns (both cheap to recompute,
expensive to store) brought it to **92 MB, 60% of raw**. Recomputation beats
storage here.

### Cost

| Component | Measured |
|---|---|
| EMR Serverless clean/tokenize | 0.168 vCPU-hr + 0.513 GB-hr = **$0.012** per run |
| SageMaker embeddings | 43 min on ml.t3.xlarge = **$0.12** |
| Glue Crawler | ~$0.07 per run |
| S3 + Athena | < $0.05 |
| **Total** | **under $3 including every failed re-run** |

### A note on the embedding instance

The job ran at **17.4 documents/second**, taking 43 minutes for 44,816 articles.
That is roughly ten times slower than expected, and the cause is instance choice
rather than code: this account's SageMaker quota for `ml.m5.xlarge` is zero
instances, so the job ran on `ml.t3.xlarge`. T3 instances are burstable — they
sustain full CPU only until their credit balance is spent, then throttle to a
fraction of baseline. A CPU-saturated 40-minute job is close to the worst
possible fit for that instance family.

On an `ml.m5.xlarge` the same work should take 4–6 minutes. The quota increase
has been requested. Left as-is because the output is identical and the cost
difference is twelve cents — but it is a real example of why instance family
matters for sustained compute, not just vCPU count.

Guardrails that keep it there, all in Terraform:

- EMR Serverless `auto_stop_configuration` at 5 idle minutes
- EMR `maximum_capacity` capped at 8 vCPU / 32 GB
- Athena `bytes_scanned_cutoff_per_query` at 1 GB
- S3 lifecycle rules expiring logs and query results after 7 days

---

## Design decisions

**JSONL for raw, Parquet for processed.** Article bodies contain embedded
newlines and quote characters; CSV survives that only with disciplined quoting
and breaks the moment anything downstream splits on newlines. JSONL is one
self-contained record per line. The processed zone is columnar because every
downstream reader selects a handful of columns from a wide table.

**Partition keys are not stored inside the files.** `year` and `month` live in
the S3 path only. Writing them in both places makes the Glue table descriptor
contain duplicate columns, and Athena rejects it with `HIVE_INVALID_METADATA`.

**EMR Serverless, not a classic EMR cluster.** Classic EMR takes 10–15 minutes
to provision and bills for the full cluster lifetime including idle. Serverless
starts in under a minute and bills per second. Same Spark, same runtime.

**SageMaker Processing for embeddings, not a custom EMR image.**
`sentence-transformers` needs `torch`, which is too large for `--py-files` or a
venv archive, so EMR would require building and pushing a custom container.
SageMaker's managed PyTorch containers solve the same problem with a
`requirements.txt`. The EMR custom-image path is in `docker/Dockerfile.embeddings`
if you want to see the road not taken.

**Deterministic document ids.** The corpus has no primary key, so ids are
SHA-256 of `publication|date|title`. Re-running the pipeline produces identical
ids, so downstream joins stay valid.

**Normalized embeddings.** Vectors are unit length, making cosine similarity a
plain dot product — faster at query time and what most vector stores expect.

---

## Known gaps

Written down rather than hidden, because they're the first things a reviewer
should ask about.

- **Long articles are truncated.** MiniLM-L6-v2 has a 256-token context window
  and these articles average 500+ tokens. A production version would chunk long
  documents into overlapping windows and embed each. As built, roughly the first
  half of a typical article is represented.
- **Document ids are generated in the embedding step**, not in Spark. They
  belong in the processed zone so every downstream consumer shares them.
- **No orchestration yet.** Stages run via scripts. Step Functions would chain
  crawler → Spark → quality gate → embeddings into one state machine.
- **Sampled, not full corpus.** The pipeline is correct at 2.7M articles but was
  run at 47k to keep costs near zero. Scaling means raising the EMR capacity cap
  and sharding the embedding job across instances.
- **No vector index.** Embeddings are Parquet in S3. Serving search would need
  OpenSearch k-NN, pgvector, or similar.
- **Backfill is all-or-nothing.** The Spark job overwrites the processed zone
  rather than processing only new partitions.

---

## Running it

```bash
# Credentials
aws configure --profile newsdata-iam     # IAM user with the needed permissions
export AWS_PROFILE=newsdata-iam

# Infrastructure
terraform -chdir=infra init
terraform -chdir=infra apply
terraform -chdir=infra output -raw env_exports > .env
source .env

# Data
kaggle datasets download -d davidmckinley/all-the-news-dataset -p data/
python3 src/ingest/sample_and_upload.py
aws s3 sync data/raw/ s3://$DATA_BUCKET/raw/
aws glue start-crawler --name $RAW_CRAWLER

# Process
./scripts/submit_spark.sh
./scripts/clean_s3_markers.sh processed/
aws glue start-crawler --name $PROCESSED_CRAWLER

# Embed
python3 -m venv .venv-sm && source .venv-sm/bin/activate
pip install "sagemaker<3"
python3 scripts/run_embeddings.py

# Query
./scripts/athena.sh "SELECT publication, COUNT(*) FROM processed GROUP BY publication"

# Tear down
terraform -chdir=infra destroy
```

### Notes on the AWS account

This was built on an account created under AWS's newer sign-up experience, which
applies unmodifiable service control policies. Three things had to be worked
around, and they're worth knowing if you hit the same:

1. EMR Serverless and Glue were denied until **advanced features** were
   activated, which converts the account into an AWS Organization.
2. The region is pinned to **us-east-2** — the account's region policy denies
   non-global services everywhere else.
3. `aws login` issues session credentials with a scoped-down session policy that
   silently blocks Glue and Lake Formation. An **IAM user with access keys** is
   required for Terraform to work.

---

## Repository layout

```
infra/                      Terraform: S3, IAM, Glue, EMR Serverless, Athena, SageMaker
├── storage.tf              Buckets, encryption, lifecycle rules
├── iam.tf                  Scoped roles for Glue and EMR
├── glue.tf                 Catalog database + three crawlers
├── emr.tf                  EMR Serverless app with capacity caps
├── sagemaker.tf            Processing execution role
├── athena.tf               Workgroup with per-query scan limit
└── variables.tf            All cost guardrails as named variables

src/
├── ingest/                 Systematic sampling from the source corpus
├── spark/                  PySpark cleaning, normalization, tokenization
└── embeddings/             SageMaker job + local fallback + pinned deps

scripts/
├── submit_spark.sh         Upload and run the EMR job, poll to completion
├── run_embeddings.py       Launch the SageMaker Processing job
├── athena.sh               Run a query, report bytes scanned
├── clean_s3_markers.sh     Remove Hadoop's zero-byte directory markers
└── build_push_image.sh     Build the custom EMR image (unused - see decisions)

sql/                        Validation and nearest-neighbour queries
docker/                     Custom EMR image (built, not used)
.github/workflows/          CI: terraform validate, ruff, shellcheck
Makefile                    make ingest / process / embed / validate / infra-down
```

## Stack

Terraform · Amazon S3 · AWS Glue (Catalog + Crawlers) · Amazon EMR Serverless ·
Apache Spark (PySpark) · Amazon SageMaker Processing · Amazon Athena ·
sentence-transformers (all-MiniLM-L6-v2) · Python, pandas, PyArrow
