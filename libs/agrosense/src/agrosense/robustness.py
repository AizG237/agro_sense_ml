"""Batch re-computation of silver rows under a given fault rate (robustness experiment).

Same code path as production: ``inject_faults`` (simulator) then ``process_sensor_batch``
(streaming silver). ``qc=False`` keeps the faulty raw values instead of the cleaned/imputed ones,
to measure what the quality layer buys.
"""

from __future__ import annotations

import pandas as pd

from agrosense.caf import MEASURES
from agrosense.faults import FaultConfig, inject_faults
from agrosense.quality import process_sensor_batch

SILVER_FEATURE_INPUTS = ["sensor_id", "event_time", *MEASURES, "n_missing", "n_faults", "n_imputed", "quality_score"]


def faulty_silver(q15: pd.DataFrame, fault_cfg: FaultConfig, qc: bool = True) -> pd.DataFrame:
    """q15: one sensor's 15-min rows (sensor_id, event_time, 10 measures), ordered in time."""
    faulty, _ = inject_faults(q15, fault_cfg)
    out, _ = process_sensor_batch(faulty)
    if not qc:
        for m in MEASURES:
            out[m] = out[f"{m}_raw"]
    return out[SILVER_FEATURE_INPUTS]
