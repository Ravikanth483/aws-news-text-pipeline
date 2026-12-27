"""
SageMaker Processing job: cleaned articles -> MiniLM sentence embeddings.

Runs inside an AWS-managed PyTorch container. SageMaker stages the input from
S3 onto local disk before the script starts and copies the output back when it
finishes, so this script only deals with local paths.

Input   /opt/ml/processing/input/data   Parquet, partitioned year=/month=
Output  /opt/ml/processing/output   Parquet, one row per article + 384-dim vector
"""

import argparse
import hashlib
import os
import sys
import time

import pandas as pd
import pyarrow.dataset as ds
import pyarrow as pa
import pyarrow.parquet as pq
from sentence_transformers import SentenceTransformer

# NOT /opt/ml/processing/input - SageMaker mounts the job's own source code at
# /opt/ml/processing/input/code/, so scanning the parent for Parquet files picks
# up embed.py itself and pyarrow fails trying to parse it.
INPUT_DIR = "/opt/ml/processing/input/data"
OUTPUT_DIR = "/opt/ml/processing/output"

MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"
EMBEDDING_DIM = 384


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--batch-size", type=int, default=256)
    p.add_argument("--max-seq-length", type=int, default=256,
                   help="MiniLM's trained context. Longer inputs are truncated.")
    return p.parse_args()


def doc_id(row) -> str:
    """
    Stable identifier for an article.

    The source corpus has no primary key, so we derive one from the fields that
    together identify a story: publication, timestamp and headline. SHA-256 of
    those is deterministic, so re-running the pipeline produces the same ids and
    downstream joins stay valid.

    This ideally belongs upstream in the Spark job so the id exists from the
    processed zone onward - see README, "known gaps".
    """
    key = f"{row['publication']}|{row['date']}|{row['title']}"
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]


def main():
    args = parse_args()

    print(f"loading {MODEL_NAME}")
    model = SentenceTransformer(MODEL_NAME)
    model.max_seq_length = args.max_seq_length
    print(f"max_seq_length={model.max_seq_length}  dim={model.get_sentence_embedding_dimension()}")

    # Read the whole partitioned dataset. 92 MB of Parquet fits comfortably in
    # an ml.m5.xlarge's 16 GB, so there is no need to stream.
    # exclude_invalid_files guards against Hadoop's zero-byte directory markers
    # (year=2016_$folder$), which EMR's S3 client writes alongside real data.
    # Glue and Athena ignore them; pyarrow tries to parse them as Parquet and
    # fails. They are also deleted from S3 by scripts/clean_s3_markers.sh - this
    # is the belt to that braces.
    dataset = ds.dataset(
        INPUT_DIR,
        format="parquet",
        partitioning="hive",
        exclude_invalid_files=True,
    )
    df = dataset.to_table().to_pandas()
    print(f"rows in: {len(df):,}")

    if df.empty:
        print("FATAL: no input rows", file=sys.stderr)
        sys.exit(1)

    df["doc_id"] = df.apply(doc_id, axis=1)

    # Guard against the hash colliding or the source containing exact dupes.
    dupes = df["doc_id"].duplicated().sum()
    if dupes:
        print(f"WARNING: {dupes} duplicate doc_ids, keeping first occurrence")
        df = df.drop_duplicates(subset="doc_id", keep="first")

    texts = df["article_clean"].fillna("").tolist()

    print(f"encoding {len(texts):,} documents, batch_size={args.batch_size}")
    start = time.time()
    vectors = model.encode(
        texts,
        batch_size=args.batch_size,
        show_progress_bar=False,
        convert_to_numpy=True,
        normalize_embeddings=True,  # unit vectors: cosine similarity becomes a dot product
    )
    elapsed = time.time() - start
    print(f"encoded in {elapsed:.1f}s  ({len(texts)/elapsed:.1f} docs/sec)")

    assert vectors.shape == (len(df), EMBEDDING_DIM), vectors.shape

    out = pd.DataFrame({
        "doc_id": df["doc_id"].values,
        "date": df["date"].values,
        "publication": df["publication"].values,
        "title": df["title"].values,
        "token_count": df["token_count"].values,
        "embedding": [v.tolist() for v in vectors],
        "year": df["year"].values,
        "month": df["month"].values,
    })

    os.makedirs(OUTPUT_DIR, exist_ok=True)

    # Partition the output the same way as the rest of the lake so the crawler
    # and Athena see a consistent layout across all three zones.
    pq.write_to_dataset(
        pa.Table.from_pandas(out, preserve_index=False),
        root_path=OUTPUT_DIR,
        partition_cols=["year", "month"],
        compression="snappy",
    )

    # Run report, written alongside the data rather than left in CloudWatch.
    report = pd.DataFrame([{
        "rows_in": len(df),
        "rows_out": len(out),
        "embedding_dim": EMBEDDING_DIM,
        "model": MODEL_NAME,
        "max_seq_length": args.max_seq_length,
        "encode_seconds": round(elapsed, 1),
        "docs_per_second": round(len(texts) / elapsed, 1),
    }])
    # Written OUTSIDE the Parquet directory. A JSON file sitting among
    # Parquet files makes the Glue crawler see mixed formats under one prefix
    # and split the dataset into multiple tables.
    report_dir = os.path.join(os.path.dirname(OUTPUT_DIR.rstrip("/")), "reports")
    os.makedirs(report_dir, exist_ok=True)
    report.to_json(os.path.join(report_dir, "embeddings_quality_report.json"),
                   orient="records", lines=True)

    print(f"[done] wrote {len(out):,} embeddings")


if __name__ == "__main__":
    main()
