"""AgroSense Spark Structured Streaming job.

Queries (all checkpointed in s3a://$BUCKET_CHECKPOINTS):
  bronze_sensors  Kafka sensors.raw   -> s3a://bronze/sensors   (raw JSON fields + Kafka metadata, append)
  bronze_ndvi     Kafka satellite.ndvi-> s3a://bronze/ndvi
  silver_sensors  Kafka sensors.raw   -> stateful QC + imputation -> s3a://silver/sensors
  silver_ndvi     Kafka satellite.ndvi-> range/cloud QC          -> s3a://silver/ndvi
  gold_7d/30d     s3a://silver/sensors (file stream) -> sliding windows 7 d / 30 d, slide 1 d,
                  watermark on event_time -> s3a://gold/features_{7d,30d}
"""

from __future__ import annotations

import logging
import os
import sys
import threading
import time

from prometheus_client import start_http_server
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DoubleType, StringType, StructField, StructType

from agrosense.caf import MEASURES
from agrosense.spark_gold import window_features
from streaming.metrics import ACTIVE, PrometheusListener
from streaming.silver import SILVER_DDL, observe_quality, raw_flags_udf, to_silver

log = logging.getLogger("streaming")

SENSOR_SCHEMA = StructType(
    [StructField("sensor_id", StringType()), StructField("event_time", StringType())]
    + [StructField(m, DoubleType()) for m in MEASURES]
    + [StructField("injected_fault", StringType())]
)
NDVI_SCHEMA = StructType(
    [
        StructField("field_id", StringType()),
        StructField("sample_id", StringType()),
        StructField("event_time", StringType()),
        StructField("ndvi", DoubleType()),
        StructField("cloud", BooleanType()),
    ]
)


def env(k: str, d: str) -> str:
    return os.getenv(k, d)


def spark_session() -> SparkSession:
    b = (
        SparkSession.builder.appName("agrosense-streaming")
        .master(env("SPARK_MASTER", "local[2]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", env("SHUFFLE_PARTITIONS", "4"))
        .config("spark.sql.streaming.metricsEnabled", "true")
        .config("spark.sql.streaming.stateStore.stateSchemaCheck", "true")
        .config("spark.ui.port", "4040")
        .config("spark.local.dir", "/tmp/spark")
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


def kafka_stream(spark: SparkSession, topic: str):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", env("KAFKA_BOOTSTRAP", "redpanda:9092"))
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", env("MAX_OFFSETS_PER_TRIGGER", "200000"))
        .load()
    )


def main() -> int:
    logging.basicConfig(
        level=env("LOG_LEVEL", "INFO"),
        format='{"ts":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","msg":"%(message)s"}',
        stream=sys.stdout,
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)
    start_http_server(int(env("METRICS_PORT", "9108")))
    spark = spark_session()
    spark.sparkContext.setLogLevel(env("SPARK_LOG_LEVEL", "WARN"))
    spark.streams.addListener(PrometheusListener())

    bronze, silver, gold = (
        f"s3a://{env(k, d)}" for k, d in (("BUCKET_BRONZE", "bronze"), ("BUCKET_SILVER", "silver"), ("BUCKET_GOLD", "gold"))
    )
    ckpt = f"s3a://{env('BUCKET_CHECKPOINTS', 'checkpoints')}"
    trigger = env("TRIGGER_INTERVAL", "10 seconds")
    watermark = env("WATERMARK_DELAY", "1 day")

    # ---- sensors: Kafka -> parsed
    raw = kafka_stream(spark, env("TOPIC_SENSORS", "sensors.raw"))
    parsed = (
        raw.select(
            F.from_json(F.col("value").cast("string"), SENSOR_SCHEMA).alias("j"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("ingest_time"),
        )
        .select("j.*", "kafka_partition", "kafka_offset", "ingest_time")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .where(F.col("sensor_id").isNotNull() & F.col("event_time").isNotNull())
    )

    q_bronze = (
        parsed.withColumn("raw_flags", raw_flags_udf(*[F.col(m) for m in MEASURES]))
        .withColumn("event_date", F.to_date("event_time"))
        .writeStream.queryName("bronze_sensors")
        .format("parquet")
        .partitionBy("event_date")
        .option("path", f"{bronze}/sensors")
        .option("checkpointLocation", f"{ckpt}/bronze_sensors")
        .trigger(processingTime=trigger)
        .start()
    )

    q_silver = (
        observe_quality(to_silver(parsed))
        .writeStream.queryName("silver_sensors")
        .format("parquet")
        .option("path", f"{silver}/sensors")
        .option("checkpointLocation", f"{ckpt}/silver_sensors")
        .trigger(processingTime=trigger)
        .start()
    )

    # ---- NDVI
    nraw = kafka_stream(spark, env("TOPIC_NDVI", "satellite.ndvi"))
    nd = (
        nraw.select(F.from_json(F.col("value").cast("string"), NDVI_SCHEMA).alias("j"), F.col("timestamp").alias("ingest_time"))
        .select("j.*", "ingest_time")
        .withColumn("event_time", F.to_timestamp("event_time"))
    )
    q_bronze_ndvi = (
        nd.writeStream.queryName("bronze_ndvi")
        .format("parquet")
        .option("path", f"{bronze}/ndvi")
        .option("checkpointLocation", f"{ckpt}/bronze_ndvi")
        .trigger(processingTime=trigger)
        .start()
    )
    q_silver_ndvi = (
        nd.withColumn("ndvi_flag", F.when(F.col("ndvi").isNull(), 1).when((F.col("ndvi") < -1) | (F.col("ndvi") > 1), 2).otherwise(0))
        .withColumn("ndvi", F.when(F.col("ndvi_flag") == 0, F.col("ndvi")))
        .writeStream.queryName("silver_ndvi")
        .format("parquet")
        .option("path", f"{silver}/ndvi")
        .option("checkpointLocation", f"{ckpt}/silver_ndvi")
        .trigger(processingTime=trigger)
        .start()
    )

    # ---- gold: sliding windows over the silver table (file stream source)
    silver_stream = (
        spark.readStream.schema(SILVER_DDL)
        .option("maxFilesPerTrigger", env("GOLD_MAX_FILES_PER_TRIGGER", "200"))
        .parquet(f"{silver}/sensors")
    )
    queries = [q_bronze, q_silver, q_bronze_ndvi, q_silver_ndvi]
    for suffix in ("7d", "30d"):
        queries.append(
            window_features(silver_stream.withWatermark("event_time", watermark), suffix)
            .writeStream.queryName(f"gold_{suffix}")
            .outputMode("append")
            .format("parquet")
            .option("path", f"{gold}/features_{suffix}")
            .option("checkpointLocation", f"{ckpt}/gold_{suffix}")
            .trigger(processingTime=trigger)
            .start()
        )

    def heartbeat():
        while True:
            names = {q.name for q in spark.streams.active}
            for q in queries:
                ACTIVE.labels(q.name).set(1 if q.name in names else 0)
            time.sleep(5)

    threading.Thread(target=heartbeat, daemon=True).start()
    log.info("started %d queries", len(queries))
    spark.streams.awaitAnyTermination()
    for q in queries:
        if q.exception():
            log.error("query %s failed: %s", q.name, q.exception())
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
