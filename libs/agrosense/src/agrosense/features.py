"""Model feature contract, shared by training (Spark), the API and the load generator.

A training/inference row = one wheat field-season observed at ``cutoff = harvest - 42 days``:

* static Kaggle features known at sowing (soil, management) — ``STATIC_NUMERIC`` + ``CATEGORICAL``;
* soil-sensor features: gold windows 7 d / 30 d ending exactly at the cutoff (``sensor_feature_cols``);
* NDVI features: satellite passes strictly before the cutoff (``ndvi_features``).

``SEASON_AGGREGATES`` (Kaggle whole-season weather totals) are NOT known 6 weeks before harvest:
they are excluded by default and only used in a logged "leaky" ablation.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from agrosense.spark_gold_cols import gold_feature_cols

TARGET = "yield_tpha"
GROUP = "field_id"
STATIC_NUMERIC = (
    "soil_ph",
    "soil_moisture",
    "fertilizer_amount",
    "pesticide_usage",
    "nitrogen_content",
    "phosphorus_content",
    "potassium_content",
    "irrigation_frequency",
)
CATEGORICAL = ("region", "season")
SEASON_AGGREGATES = ("avg_temperature", "total_rainfall", "sunlight_hours")
NDVI_FEATURES = ("ndvi_last", "ndvi_max", "ndvi_mean", "ndvi_slope_20d", "ndvi_n_valid", "ndvi_days_since_last")


def sensor_feature_cols() -> list[str]:
    return gold_feature_cols("7d") + gold_feature_cols("30d")


def numeric_features(use_sensors: bool = True, use_ndvi: bool = True, use_season_aggregates: bool = False) -> list[str]:
    cols = list(STATIC_NUMERIC)
    if use_season_aggregates:
        cols += list(SEASON_AGGREGATES)
    if use_sensors:
        cols += sensor_feature_cols()
    if use_ndvi:
        cols += list(NDVI_FEATURES)
    return cols


def ndvi_features(ndvi: pd.DataFrame, cutoffs: pd.DataFrame) -> pd.DataFrame:
    """NDVI summary per sample from passes strictly before the cutoff.

    ndvi: ``sample_id, event_time, ndvi`` (NaN = cloudy / rejected); cutoffs: ``sample_id, cutoff_caf``.
    """
    d = ndvi.merge(cutoffs[["sample_id", "cutoff_caf"]], on="sample_id")
    d = d[(d["event_time"] < d["cutoff_caf"]) & d["ndvi"].notna()]
    rows = []
    for sid, g in d.groupby("sample_id"):
        g = g.sort_values("event_time")
        cutoff = g["cutoff_caf"].iloc[0]
        last20 = g[g["event_time"] >= cutoff - pd.Timedelta(days=20)]
        slope = np.nan
        if len(last20) >= 2:
            x = (last20["event_time"] - cutoff).dt.total_seconds().to_numpy() / 86400.0
            slope = float(np.polyfit(x, last20["ndvi"].to_numpy(), 1)[0])
        rows.append(
            {
                "sample_id": sid,
                "ndvi_last": float(g["ndvi"].iloc[-1]),
                "ndvi_max": float(g["ndvi"].max()),
                "ndvi_mean": float(g["ndvi"].mean()),
                "ndvi_slope_20d": slope,
                "ndvi_n_valid": float(len(g)),
                "ndvi_days_since_last": float((cutoff - g["event_time"].iloc[-1]).total_seconds() / 86400.0),
            }
        )
    out = pd.DataFrame(rows, columns=["sample_id", *NDVI_FEATURES])
    # samples without any valid pass keep NaN features (imputed by the model) except the count
    missing = cutoffs.loc[~cutoffs["sample_id"].isin(out["sample_id"]), ["sample_id"]].assign(ndvi_n_valid=0.0)
    return pd.concat([out, missing], ignore_index=True)
