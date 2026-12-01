"""Training table: one row per wheat field-season, features observed at cutoff = harvest - 42 d."""

from __future__ import annotations

import logging

import pandas as pd
from pyspark.sql import SparkSession

from agrosense.features import CATEGORICAL, SEASON_AGGREGATES, STATIC_NUMERIC, TARGET, ndvi_features, sensor_feature_cols
from agrosense.storage import get_parquet

log = logging.getLogger(__name__)


def _gold(spark: SparkSession, path: str, cols: list[str]) -> pd.DataFrame:
    df = spark.read.parquet(path).select("parcel_id", "window_end", *cols).dropDuplicates(["parcel_id", "window_end"])
    return df.toPandas()


def build_table(spark: SparkSession, buckets: dict[str, str]) -> pd.DataFrame:
    samples = get_parquet(buckets["reference"], "samples.parquet")
    catalog = get_parquet(buckets["reference"], "catalog.parquet")
    keep = ["sample_id", "split", TARGET, *STATIC_NUMERIC, *SEASON_AGGREGATES, *CATEGORICAL]
    t = catalog.drop(columns=["split"], errors="ignore").merge(samples[[c for c in keep if c in samples]], on="sample_id")
    t["cutoff_caf"] = pd.to_datetime(t["cutoff_caf"]).astype("datetime64[ns]")

    for suffix in ("7d", "30d"):
        cols = [c for c in sensor_feature_cols() if c.endswith(f"_{suffix}")]
        g = _gold(spark, f"s3a://{buckets['gold']}/features_{suffix}", cols)
        g["window_end"] = pd.to_datetime(g["window_end"]).astype("datetime64[ns]")
        t = t.merge(g, how="left", left_on=["sensor_id", "cutoff_caf"], right_on=["parcel_id", "window_end"]).drop(
            columns=["parcel_id", "window_end"]
        )
        log.info("gold %s matched for %d / %d samples", suffix, int(t[cols[0]].notna().sum()), len(t))

    nd = spark.read.parquet(f"s3a://{buckets['silver']}/ndvi").select("sample_id", "event_time", "ndvi").toPandas()
    nd["event_time"] = pd.to_datetime(nd["event_time"]).astype("datetime64[ns]")
    t = t.merge(ndvi_features(nd, t[["sample_id", "cutoff_caf"]]), on="sample_id", how="left")
    for c in (*STATIC_NUMERIC, *SEASON_AGGREGATES):
        if c in t:
            t[c] = pd.to_numeric(t[c], errors="coerce").astype(float)
    for c in CATEGORICAL:
        t[c] = t[c].astype(str)
    return t
