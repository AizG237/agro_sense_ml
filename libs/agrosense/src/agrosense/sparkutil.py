"""Spark session factory shared by the streaming and training jobs."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession


def spark_session(app_name: str, shuffle_partitions: str = "4") -> SparkSession:
    """Local Spark session; S3A on MinIO when S3_ENDPOINT_URL is set, else the AWS default credentials chain."""
    b = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        .config("spark.sql.streaming.metricsEnabled", "true")
        .config("spark.sql.streaming.stateStore.stateSchemaCheck", "true")
        .config("spark.ui.port", "4040")
        .config("spark.local.dir", "/tmp/spark")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.execution.arrow.pyspark.fallback.enabled", "true")
    )
    endpoint = os.getenv("S3_ENDPOINT_URL")
    if endpoint:  # MinIO locally; on AWS leave unset and rely on the instance profile
        b = (
            b.config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(endpoint.startswith("https")).lower())
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        )
    else:
        b = b.config("spark.hadoop.fs.s3a.aws.credentials.provider", "com.amazonaws.auth.DefaultAWSCredentialsProviderChain")
    b = b.config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem").config("spark.hadoop.fs.s3a.fast.upload", "true")
    return b.getOrCreate()
