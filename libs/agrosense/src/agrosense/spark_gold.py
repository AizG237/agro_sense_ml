"""Gold feature aggregations (PySpark) — shared by the streaming job and the batch training job."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from agrosense.caf import MEASURES

FEATURE_MEASURES = ("vw_30", "vw_60", "t_30", "vw_profile")
WINDOWS = {"7d": "7 days", "30d": "30 days"}
SLIDE = "1 day"


def with_derived(df: DataFrame) -> DataFrame:
    """Add derived columns needed by the aggregations (profile mean, day index for slopes)."""
    vw = [F.col(f"vw_{d}") for d in (30, 60, 90, 120, 150)]
    n_ok = sum(F.when(c.isNotNull(), 1).otherwise(0) for c in vw)
    total = sum(F.coalesce(c, F.lit(0.0)) for c in vw)
    return df.withColumn("vw_profile", F.when(n_ok > 0, total / n_ok)).withColumn(
        "t_days",
        (F.unix_timestamp("event_time") - F.lit(946684800)) / F.lit(86400.0),  # days since 2000-01-01
    )


def _slope(x: str) -> Column:
    t = F.when(F.col(x).isNotNull(), F.col("t_days"))
    return F.covar_samp(t, F.col(x)) / F.var_samp(t)


def feature_aggs(suffix: str) -> list[Column]:
    aggs: list[Column] = []
    for m in FEATURE_MEASURES:
        aggs += [
            F.avg(m).alias(f"{m}_mean_{suffix}"),
            F.stddev_samp(m).alias(f"{m}_std_{suffix}"),
            F.min(m).alias(f"{m}_min_{suffix}"),
            F.max(m).alias(f"{m}_max_{suffix}"),
            _slope(m).alias(f"{m}_slope_{suffix}"),
        ]
    n_meas = len(MEASURES)
    aggs += [
        # thermal time: degree-days above 0 degC at 30 cm (15-min samples -> /96)
        (F.sum(F.greatest(F.col("t_30"), F.lit(0.0))) / F.lit(96.0)).alias(f"gdd_t30_{suffix}"),
        (F.sum("n_missing") / (F.count(F.lit(1)) * n_meas)).alias(f"missing_rate_{suffix}"),
        F.sum("n_faults").alias(f"fault_count_{suffix}"),
        (F.sum("n_imputed") / (F.count(F.lit(1)) * n_meas)).alias(f"imputed_rate_{suffix}"),
        F.avg("quality_score").alias(f"quality_mean_{suffix}"),
        F.count(F.lit(1)).alias(f"n_obs_{suffix}"),
    ]
    return aggs


def window_features(silver: DataFrame, suffix: str) -> DataFrame:
    """Sliding event-time windows (length = WINDOWS[suffix], slide 1 day) per parcel (= CAF sensor)."""
    w = F.window("event_time", WINDOWS[suffix], SLIDE)
    return (
        with_derived(silver)
        .groupBy(w.alias("window"), F.col("sensor_id").alias("parcel_id"))
        .agg(*feature_aggs(suffix))
        .select(
            "parcel_id",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            *[c for c in feature_cols(suffix)],
        )
    )


def feature_cols(suffix: str) -> list[str]:
    cols = []
    for m in FEATURE_MEASURES:
        cols += [f"{m}_{s}_{suffix}" for s in ("mean", "std", "min", "max", "slope")]
    cols += [f"{c}_{suffix}" for c in ("gdd_t30", "missing_rate", "fault_count", "imputed_rate", "quality_mean", "n_obs")]
    return cols
