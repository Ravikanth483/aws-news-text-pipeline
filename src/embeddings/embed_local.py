"""
Local fallback for the embedding step.

Same model, same output layout, same S3 destination as the SageMaker job in
embed.py - but runs on this machine. Used when SageMaker capacity is
unavailable or a managed run would be slower than doing it here.

On Apple Silicon this uses the MPS backend, which is substantially faster than
the 4 burstable vCPUs of an ml.t3.xlarge.

Usage:  source .env && python3 src/embeddings/embed_local.py
"""

import hashlib
import os
import sys
import time
from pathlib import Path

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
from sentence_transformers import SentenceTransformer

MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"
EMBEDDING_DIM = 384
LOCAL_INPUT = Path("data/processed")
LOCAL_OUTPUT = Path("data/curated/embeddings")


def env(name):
    v = os.environ.get(name)
    if not v:
        sys.exit(f"{name} not set - run 'source .env' first")
    return v


def doc_id(row) -> str:
    """Identical to embed.py so ids match whichever path produced them."""
    key = f"{row['publication']}|{row['date']}|{row['title']}"
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]


def pick_device():
    import torch
    if torch.backends.mps.is_available():
        return "mps"
    if torch.cuda.is_available():
        return "cuda"
    return "cpu"


def main():
    region = env("AWS_REGION")
    data_bucket = env("DATA_BUCKET")

    # Pull the processed zone down if it is not already local.
    if not LOCAL_INPUT.exists() or not any(LOCAL_INPUT.rglob("*.parquet")):
        print(f"downloading s3://{data_bucket}/processed/ ...")
        os.system(
            f"aws s3 sync s3://{data_bucket}/processed/ {LOCAL_INPUT}/ "
            f"--region {region} --exclude '*_$folder$' --quiet"
        )

    device = pick_device()
    print(f"device: {device}")

    model = SentenceTransformer(MODEL_NAME, device=device)
    model.max_seq_length = 256
    print(f"max_seq_length={model.max_seq_length}  dim={model.get_sentence_embedding_dimension()}")

    dataset = ds.dataset(str(LOCAL_INPUT), format="parquet",
                         partitioning="hive", exclude_invalid_files=True)
    df = dataset.to_table().to_pandas()
    print(f"rows in: {len(df):,}")

    df["doc_id"] = df.apply(doc_id, axis=1)
    dupes = df["doc_id"].duplicated().sum()
    if dupes:
        print(f"WARNING: {dupes} duplicate doc_ids, keeping first occurrence")
        df = df.drop_duplicates(subset="doc_id", keep="first")

    texts = df["article_clean"].fillna("").tolist()
    print(f"encoding {len(texts):,} documents")

    start = time.time()
    vectors = model.encode(
        texts,
        batch_size=128,
        show_progress_bar=True,     # unlike the managed job, we want to watch this
        convert_to_numpy=True,
        normalize_embeddings=True,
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

    if LOCAL_OUTPUT.exists():
        os.system(f"rm -rf {LOCAL_OUTPUT}")
    LOCAL_OUTPUT.mkdir(parents=True, exist_ok=True)

    pq.write_to_dataset(
        pa.Table.from_pandas(out, preserve_index=False),
        root_path=str(LOCAL_OUTPUT),
        partition_cols=["year", "month"],
        compression="snappy",
    )

    report = pd.DataFrame([{
        "rows_in": len(df),
        "rows_out": len(out),
        "embedding_dim": EMBEDDING_DIM,
        "model": MODEL_NAME,
        "device": device,
        "encode_seconds": round(elapsed, 1),
        "docs_per_second": round(len(texts) / elapsed, 1),
    }])
    # Outside the Parquet tree - see note in embed.py.
    report_dir = LOCAL_OUTPUT.parent / "reports"
    report_dir.mkdir(parents=True, exist_ok=True)
    report.to_json(report_dir / "embeddings_quality_report.json",
                   orient="records", lines=True)

    print(f"uploading to s3://{data_bucket}/curated/embeddings/ ...")
    os.system(
        f"aws s3 sync {LOCAL_OUTPUT}/ s3://{data_bucket}/curated/embeddings/ "
        f"--region {region} --delete"
    )

    print(f"[done] {len(out):,} embeddings")


if __name__ == "__main__":
    main()
