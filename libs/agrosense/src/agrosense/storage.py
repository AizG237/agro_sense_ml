"""Tiny S3/MinIO helpers (boto3) to read/write parquet reference tables."""

from __future__ import annotations

import io
import os

import boto3
import pandas as pd
from botocore.config import Config


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT_URL") or None,  # unset on AWS => real S3
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        region_name=os.getenv("AWS_REGION", "us-east-1"),
        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5}),
    )


def put_parquet(df: pd.DataFrame, bucket: str, key: str) -> None:
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    s3_client().put_object(Bucket=bucket, Key=key, Body=buf.getvalue())


def get_parquet(bucket: str, key: str) -> pd.DataFrame:
    obj = s3_client().get_object(Bucket=bucket, Key=key)
    return pd.read_parquet(io.BytesIO(obj["Body"].read()))


def put_bytes(data: bytes, bucket: str, key: str) -> None:
    s3_client().put_object(Bucket=bucket, Key=key, Body=data)


def get_bytes(bucket: str, key: str) -> bytes | None:
    """Object content, or None if the key does not exist."""
    c = s3_client()
    try:
        return c.get_object(Bucket=bucket, Key=key)["Body"].read()
    except c.exceptions.NoSuchKey:
        return None
