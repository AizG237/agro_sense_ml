"""Synthetic sensor-fault injection (on top of the real CAF missing values).

Episodes are drawn per (sensor, day) with probability ``rate`` and a fault type picked from
``types``. All randomness comes from a seeded generator => reproducible experiments.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from agrosense.caf import MEASURES
from agrosense.mapping import stable_hash

FAULT_TYPES = ("stuck", "drift", "spike", "gap", "out_of_range")
STEPS_PER_DAY = 96


@dataclass(frozen=True)
class FaultConfig:
    rate: float = 0.0  # probability that a sensor-day starts a fault episode
    types: tuple[str, ...] = FAULT_TYPES
    seed: int = 42


def inject_faults(df: pd.DataFrame, cfg: FaultConfig) -> tuple[pd.DataFrame, pd.Series]:
    """Return (faulty copy of ``df``, per-row label of injected fault type or '').

    ``df``: rows of ONE sensor ordered by event_time at 15 min, with the 10 measure columns.
    """
    out = df.copy().reset_index(drop=True)
    labels = np.array([""] * len(out), dtype=object)
    if cfg.rate <= 0 or out.empty:
        return out, pd.Series(labels, index=out.index)
    sid = str(out["sensor_id"].iloc[0]) if "sensor_id" in out else ""
    rng = np.random.default_rng([cfg.seed, stable_hash(sid) % (2**32)])
    n = len(out)
    n_days = max(1, n // STEPS_PER_DAY)
    for day in range(n_days):
        if rng.random() >= cfg.rate:
            continue
        kind = cfg.types[rng.integers(len(cfg.types))]
        start = day * STEPS_PER_DAY + int(rng.integers(STEPS_PER_DAY))
        m = MEASURES[rng.integers(len(MEASURES))]
        apply_fault(out, labels, kind, start, m, rng)
    return out, pd.Series(labels, index=out.index)


def apply_fault(out: pd.DataFrame, labels: np.ndarray, kind: str, start: int, m: str, rng) -> None:
    n = len(out)
    col = out.columns.get_loc(m)
    is_vw = m.startswith("vw")
    if kind == "stuck":  # frozen value for 1-3 days
        end = min(n, start + int(rng.integers(96, 289)))
        out.iloc[start:end, col] = out.iloc[start, col]
    elif kind == "drift":  # slow calibration drift over 2-5 days
        end = min(n, start + int(rng.integers(192, 481)))
        k = np.arange(end - start)
        slope = (0.0015 if is_vw else 0.08) / 4  # per 15 min step
        out.iloc[start:end, col] = out.iloc[start:end, col].to_numpy(dtype=float) + slope * k
    elif kind == "spike":  # isolated outlier
        end = min(n, start + 1)
        out.iloc[start:end, col] = out.iloc[start:end, col].to_numpy(dtype=float) + (0.25 if is_vw else 15.0) * rng.choice([-1, 1])
    elif kind == "gap":  # transmission loss on ALL measures for 6-48 h
        end = min(n, start + int(rng.integers(24, 193)))
        out.loc[out.index[start:end], list(MEASURES)] = np.nan
    elif kind == "out_of_range":  # electronics failure: sentinel values for 1-12 h
        end = min(n, start + int(rng.integers(4, 49)))
        out.iloc[start:end, col] = -999.0 if rng.random() < 0.5 else (9.99 if is_vw else 99.9)
    else:
        raise ValueError(kind)
    labels[start:end] = kind
