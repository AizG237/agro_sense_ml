"""Gold feature column names (no pyspark import: usable by the API)."""

from __future__ import annotations

FEATURE_MEASURES = ("vw_30", "vw_60", "t_30", "vw_profile")
WINDOWS = {"7d": "7 days", "30d": "30 days"}
WINDOW_STATS = ("gdd_t30", "missing_rate", "fault_count", "imputed_rate", "quality_mean", "n_obs")


def gold_feature_cols(suffix: str) -> list[str]:
    cols = []
    for m in FEATURE_MEASURES:
        cols += [f"{m}_{s}_{suffix}" for s in ("mean", "std", "min", "max", "slope")]
    cols += [f"{c}_{suffix}" for c in WINDOW_STATS]
    return cols
