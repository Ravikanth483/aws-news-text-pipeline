#!/usr/bin/env python3
"""
Launch the embedding job as a SageMaker Processing job.

Uses the SageMaker SDK rather than raw boto3 for one reason: it resolves the
managed PyTorch container image URI for us. Those URIs are per-region and
per-framework-version, and hardcoding one is a reliable way to waste twenty
minutes on a typo.

Usage:  source .env && python3 scripts/run_embeddings.py
"""

import os
import sys

import sagemaker
from sagemaker.processing import ProcessingInput, ProcessingOutput
from sagemaker.pytorch import PyTorchProcessor


def env(name):
    v = os.environ.get(name)
    if not v:
        sys.exit(f"{name} not set - run 'source .env' first")
    return v


def main():
    region = env("AWS_REGION")
    data_bucket = env("DATA_BUCKET")
    role_arn = env("SAGEMAKER_ROLE_ARN")

    artifacts_bucket = env("ARTIFACTS_BUCKET")

    # By default the SDK stages code into its own bucket
    # (sagemaker-<region>-<account>), which our execution role has no access to.
    # Pointing default_bucket at the project's artifacts bucket keeps every
    # artifact in one place and means the IAM policy stays narrow - two project
    # buckets, nothing else.
    session = sagemaker.Session(
        boto_session=__import__("boto3").Session(region_name=region),
        default_bucket=artifacts_bucket,
    )

    processor = PyTorchProcessor(
        framework_version="2.2.0",
        py_version="py310",
        role=role_arn,
        # ml.m5.xlarge would be the natural choice, but this account's
        # SageMaker quota for it is 0 instances. ml.t3.xlarge is the same
        # shape (4 vCPU / 16 GB) and had quota available. t3 is burstable,
        # so a long CPU-saturated run can get throttled once credits are
        # spent - acceptable for a ~10 minute job, not for a production one.
        instance_type="ml.t3.xlarge",   # 4 vCPU / 16 GB, ~$0.17/hr
        instance_count=1,
        base_job_name="newsdata-embeddings",
        sagemaker_session=session,
        # Counts from job START, not from when your code begins running.
        # Container pull plus pip install of torch/transformers can take 30
        # minutes on a burstable instance, so a 1-hour limit leaves far less
        # headroom than it appears to.
        max_runtime_in_seconds=7200,
    )

    print("submitting processing job...")
    processor.run(
        code="embed.py",
        source_dir="src/embeddings",   # requirements.txt here is installed automatically
        inputs=[
            ProcessingInput(
                source=f"s3://{data_bucket}/processed/",
                destination="/opt/ml/processing/input/data",   # see note in embed.py
                s3_data_distribution_type="FullyReplicated",
            )
        ],
        outputs=[
            ProcessingOutput(
                source="/opt/ml/processing/output",
                destination=f"s3://{data_bucket}/curated/embeddings/",
            )
        ],
        arguments=["--batch-size", "256"],
        wait=True,
        logs=True,
    )

    print()
    print(f"embeddings written to s3://{data_bucket}/curated/embeddings/")


if __name__ == "__main__":
    main()
