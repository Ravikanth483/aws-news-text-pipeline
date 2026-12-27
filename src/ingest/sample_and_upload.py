"""
Sample the All the News corpus and stage it as the pipeline's raw zone.

Design decisions worth defending in an interview:

1. Read straight from the .zip. The CSV is 8.8 GB uncompressed; pandas can
   read the compressed file in chunks, so we never materialise it on disk.

2. Systematic sampling, not head(n). The file is ordered, so the first
   50k rows would be one or two publications over a narrow date range.
   Taking a fixed fraction from every chunk preserves the publication and
   date distribution across the whole corpus.

3. JSON Lines for the raw zone, not CSV. Article bodies contain embedded
   newlines and quotes. CSV survives that only with careful quoting and
   breaks the moment anything downstream splits on newlines. JSONL is one
   self-contained record per line, and the Glue crawler reads it natively.

4. Partitioned by year/month on write. Partition pruning is what keeps the
   Athena scan cost near zero later, and it gives the crawler real
   partitions to detect rather than one flat directory.
"""

import argparse
import json
import os
import sys
from pathlib import Path

import pandas as pd

# Columns we keep. The two "Unnamed" columns are pandas index artefacts from
# whoever built the CSV - they carry no information.
USECOLS = ["date", "year", "month", "author", "title", "article", "section", "publication"]

TOTAL_ROWS_ESTIMATE = 2_688_878  # stated size of All the News 2


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--zip-path", default="data/all-the-news-dataset.zip")
    p.add_argument("--out-dir", default="data/raw")
    p.add_argument("--target-rows", type=int, default=50_000)
    p.add_argument("--chunksize", type=int, default=100_000)
    p.add_argument("--min-article-chars", type=int, default=200,
                   help="Drop stubs. Very short 'articles' are usually photo captions or errors.")
    return p.parse_args()


def main():
    args = parse_args()

    zip_path = Path(args.zip_path)
    if not zip_path.exists():
        sys.exit(f"Not found: {zip_path}")

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    # Fraction to take from each chunk so the total lands near target_rows.
    frac = args.target_rows / TOTAL_ROWS_ESTIMATE
    print(f"Sampling fraction: {frac:.5f}  (~{args.target_rows:,} of ~{TOTAL_ROWS_ESTIMATE:,})")

    # Accumulate per-partition so we write each year/month once.
    buffers = {}
    stats = {"read": 0, "sampled": 0, "dropped_short": 0, "dropped_nulls": 0, "dropped_dupes": 0}
    seen_titles = set()

    reader = pd.read_csv(
        zip_path,
        usecols=USECOLS,
        chunksize=args.chunksize,
        low_memory=False,
    )

    for i, chunk in enumerate(reader):
        stats["read"] += len(chunk)

        # Fixed fraction from this chunk, deterministic seed so reruns match.
        sample = chunk.sample(frac=frac, random_state=42)

        before = len(sample)
        sample = sample.dropna(subset=["article", "date", "publication"])
        stats["dropped_nulls"] += before - len(sample)

        before = len(sample)
        sample = sample[sample["article"].str.len() >= args.min_article_chars]
        stats["dropped_short"] += before - len(sample)

        # Cheap dedupe on title. The corpus contains syndicated reprints.
        before = len(sample)
        sample = sample[~sample["title"].isin(seen_titles)]
        seen_titles.update(sample["title"].dropna().tolist())
        stats["dropped_dupes"] += before - len(sample)

        stats["sampled"] += len(sample)

        for _, row in sample.iterrows():
            try:
                year = int(row["year"])
                month = int(row["month"])
            except (ValueError, TypeError):
                continue
            key = (year, f"{month:02d}")
            # year/month are deliberately NOT written into the record.
            # They are partition keys in the S3 path (year=/month=). Writing
            # them in both places makes the Glue table descriptor contain
            # duplicate columns and Athena rejects it with HIVE_INVALID_METADATA.
            buffers.setdefault(key, []).append({
                "date": str(row["date"]),
                "author": None if pd.isna(row["author"]) else str(row["author"]),
                "title": None if pd.isna(row["title"]) else str(row["title"]),
                "article": str(row["article"]),
                "section": None if pd.isna(row["section"]) else str(row["section"]),
                "publication": str(row["publication"]),
            })

        print(f"  chunk {i + 1}: read {stats['read']:,}  kept {stats['sampled']:,}", flush=True)

    # Write one JSONL file per year/month partition.
    files_written = 0
    for (year, month), records in sorted(buffers.items()):
        part_dir = out_dir / f"year={year}" / f"month={month}"
        part_dir.mkdir(parents=True, exist_ok=True)
        out_file = part_dir / "part-0000.jsonl"
        with out_file.open("w", encoding="utf-8") as fh:
            for rec in records:
                fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
        files_written += 1

    print()
    print("=== INGEST SUMMARY ===")
    print(f"rows read:          {stats['read']:,}")
    print(f"rows sampled:       {stats['sampled']:,}")
    print(f"dropped (nulls):    {stats['dropped_nulls']:,}")
    print(f"dropped (too short):{stats['dropped_short']:,}")
    print(f"dropped (dupe title):{stats['dropped_dupes']:,}")
    print(f"partitions written: {files_written}")
    print(f"output:             {out_dir}")

    # Distribution check - proves the sample is not one publication.
    flat = [r for recs in buffers.values() for r in recs]
    if flat:
        df = pd.DataFrame(flat)
        print()
        print("publications in sample:")
        print(df["publication"].value_counts().head(15).to_string())
        print()
        print(f"date range: {df['date'].min()}  ->  {df['date'].max()}")


if __name__ == "__main__":
    main()
