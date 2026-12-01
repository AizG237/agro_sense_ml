"""Robustness experiment: RMSE of a fixed model when the sensor features of held-out samples are
recomputed from raw CAF data with 0 / 10 / 30 / 50 % injected faults, with and without the QC layer."""

from __future__ import annotations

import logging
from pathlib import Path

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession

from agrosense.caf import iter_sensor_15min
from agrosense.faults import FaultConfig
from agrosense.features import TARGET, sensor_feature_cols
from agrosense.mapping import FEATURE_LOOKBACK_DAYS
from agrosense.robustness import faulty_silver
from agrosense.spark_gold import cutoff_features
from training.model import FitResult, metrics, predict

log = logging.getLogger(__name__)
WARMUP_DAYS = 3


def _raw_chunks(raw_dir: Path, holdout: pd.DataFrame) -> dict[tuple[str, int], pd.DataFrame]:
    """15-min raw rows per (sensor, CAF year) covering every held-out window (+ QC warm-up)."""
    chunks = {}
    for (sid, year), g in holdout.groupby(["sensor_id", "caf_year"]):
        start = g["cutoff_caf"].min() - pd.Timedelta(days=FEATURE_LOOKBACK_DAYS + WARMUP_DAYS)
        end = g["cutoff_caf"].max()
        for _sid, q in iter_sensor_15min(raw_dir, start, end, sensors={sid}):
            chunks[(sid, int(year))] = q
    return chunks


def run(
    spark: SparkSession,
    raw_dir: Path,
    holdout: pd.DataFrame,
    model: FitResult,
    rates=(0.0, 0.1, 0.3, 0.5),
    seed: int = 1234,
) -> pd.DataFrame:
    chunks = _raw_chunks(raw_dir, holdout)
    log.info("robustness: %d held-out samples, %d sensor-year chunks", len(holdout), len(chunks))
    sensor_cols = sensor_feature_cols()
    base = holdout.drop(columns=[c for c in sensor_cols if c in holdout])
    y = holdout[TARGET].to_numpy()
    rows = []
    for rate in rates:
        for qc in (True, False):
            cfg = FaultConfig(rate=rate, seed=seed)
            slices = []
            for (sid, year), q in chunks.items():
                silver = faulty_silver(q, cfg, qc=qc)
                for r in holdout[(holdout["sensor_id"] == sid) & (holdout["caf_year"] == year)].itertuples(index=False):
                    lo = r.cutoff_caf - pd.Timedelta(days=FEATURE_LOOKBACK_DAYS)
                    s = silver[(silver["event_time"] >= lo) & (silver["event_time"] < r.cutoff_caf)]
                    slices.append(s.assign(sample_id=r.sample_id, cutoff_caf=r.cutoff_caf))
            if slices:
                feats = cutoff_features(spark.createDataFrame(pd.concat(slices, ignore_index=True))).toPandas()
            else:
                feats = pd.DataFrame(columns=["sample_id", *sensor_cols])
            d = base.merge(feats, on="sample_id", how="left")
            d = d.set_index("sample_id").loc[holdout["sample_id"]].reset_index()
            p = predict(spark, model, d)
            m = metrics(y, p)
            m.update(fault_rate=rate, qc=qc, n=len(d), mean_quality=float(np.nanmean(d.get("quality_mean_30d", np.nan))))
            log.info("robustness rate=%.1f qc=%s -> %s", rate, qc, m)
            rows.append(m)
    return pd.DataFrame(rows)[["fault_rate", "qc", "n", "rmse", "mae", "r2", "mean_quality"]]
