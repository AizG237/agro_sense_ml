"""`simulator catalog`: build the reference tables used by every downstream component.

Writes to ``s3://$BUCKET_REFERENCE/``:
  samples.parquet       wheat field-seasons (static Kaggle features + target + split)
  catalog.parquet       field-season -> CAF sensor / year / sowing / cutoff / harvest dates
  sensor_daily.parquet  daily means + availability per CAF sensor (NDVI modulation, coverage)
  ndvi_archive.parquet  simulated Sentinel-2-like NDVI passes (replayed on `satellite.ndvi`)
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

import numpy as np
import pandas as pd

from agrosense.mapping import build_catalog
from agrosense.ndvi import NDVIConfig, simulate_ndvi
from agrosense.storage import put_parquet
from simulator.datasets import iter_sensor_15min, load_samples

log = logging.getLogger(__name__)


def sensor_daily(raw_dir: Path) -> pd.DataFrame:
    frames = []
    for sid, q in iter_sensor_15min(raw_dir):
        d = q.assign(date=q["event_time"].dt.normalize())
        g = d.groupby("date").agg(vw_30=("vw_30", "mean"), t_30=("t_30", "mean"), avail=("vw_30", lambda s: s.notna().mean()))
        frames.append(g.reset_index().assign(sensor_id=sid))
        log.info("daily stats %s: %d days", sid, len(g))
    return pd.concat(frames, ignore_index=True)


def run(raw_dir: Path, bucket: str, allowed_years: list[int] | None) -> dict:
    samples = load_samples(raw_dir)
    log.info("wheat samples: %d (%s)", len(samples), samples["split"].value_counts().to_dict())
    daily = sensor_daily(raw_dir)
    cat = build_catalog(samples[["sample_id", "field_id", "harvest_date"]], daily, allowed_years=allowed_years)
    cat = cat.merge(samples[["sample_id", "split"]], on="sample_id")

    tr = samples.loc[samples["split"] == "train", "yield_tpha"]
    mu, sd = float(tr.mean()), float(tr.std() or 1.0)
    cfg = NDVIConfig(yield_coupling=float(os.getenv("NDVI_YIELD_COUPLING", "0.35")))
    env_by_sensor = {s: g.set_index("date")[["vw_30", "t_30"]] for s, g in daily.groupby("sensor_id")}
    y_by_sample = samples.set_index("sample_id")["yield_tpha"]
    ndvi = []
    for r in cat.to_dict("records"):
        y = y_by_sample.get(r["sample_id"], np.nan)
        anomaly = 0.0 if pd.isna(y) else (y - mu) / sd
        ndvi.append(simulate_ndvi(r, env_by_sensor[r["sensor_id"]], anomaly, cfg))
    ndvi = pd.concat(ndvi, ignore_index=True)

    put_parquet(samples, bucket, "samples.parquet")
    put_parquet(cat, bucket, "catalog.parquet")
    put_parquet(daily, bucket, "sensor_daily.parquet")
    put_parquet(ndvi, bucket, "ndvi_archive.parquet")
    summary = {
        "samples": len(samples),
        "fields": int(samples["field_id"].nunique()),
        "sensors_used": int(cat["sensor_id"].nunique()),
        "years": sorted(int(y) for y in cat["caf_year"].unique()),
        "low_coverage": int(cat["low_coverage"].sum()),
        "ndvi_passes": len(ndvi),
    }
    log.info("catalog written: %s", summary)
    return summary
