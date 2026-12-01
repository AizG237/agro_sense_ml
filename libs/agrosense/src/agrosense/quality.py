"""Sensor quality control and hierarchical imputation (pure pandas / numpy).

The same code runs:
  * inside Spark Structured Streaming (``applyInPandasWithState`` keyed by sensor, the state
    being the JSON produced by :class:`SensorState`), and
  * in batch (training robustness test, unit tests) with an empty initial state.

Flags (bitmask per measure):
  1 MISSING       value absent (real CAF NA, injected gap)
  2 OUT_OF_RANGE  physically impossible value
  4 STUCK         same value repeated for too long (frozen sensor)
  8 SPIKE         jump vs. last valid value larger than a physical threshold

Imputation (per measure, first rule that applies wins):
  1 FFILL       last valid value if the gap is <= ``ffill_limit`` steps (1 h)
  2 INTERP      linear interpolation if both neighbours are known and the gap <= ``interp_max`` (6 h)
  3 CROSS_DEPTH mean of the other valid depths of the same variable + learned per-depth offset
  0 NONE        left missing (handled downstream: missing rate feature + MLlib Imputer)
"""

from __future__ import annotations

import json
import warnings
from dataclasses import asdict, dataclass, field

import numpy as np
import pandas as pd

from agrosense.caf import DEPTHS, MEASURES, T_COLS, VW_COLS

MISSING, OUT_OF_RANGE, STUCK, SPIKE = 1, 2, 4, 8
FLAG_NAMES = {MISSING: "missing", OUT_OF_RANGE: "out_of_range", STUCK: "stuck", SPIKE: "spike"}
IMP_NONE, IMP_FFILL, IMP_INTERP, IMP_CROSS = 0, 1, 2, 3
STEP = pd.Timedelta(minutes=15)


@dataclass(frozen=True)
class QCConfig:
    vw_range: tuple[float, float] = (0.0, 0.60)  # m3/m3
    t_range: tuple[float, float] = (-30.0, 50.0)  # degC
    vw_spike: float = 0.08  # max plausible jump within <= 1 h
    t_spike: float = 6.0
    # consecutive identical values (15-min steps) before "stuck". Deep layers are naturally
    # flat, so the threshold grows with depth (calibrated on CAF, see docs/data.md).
    stuck_steps_vw: tuple[int, ...] = (96, 144, 192, 192, 192)
    stuck_steps_t: tuple[int, ...] = (48, 96, 192, 192, 192)
    spike_window_steps: int = 4
    ffill_limit: int = 4
    interp_max: int = 24
    offset_alpha: float = 0.05  # EWMA factor for cross-depth offsets

    def stuck_steps(self, m: str) -> int:
        depth_idx = DEPTHS.index(int(m.split("_")[1]))
        return (self.stuck_steps_vw if m.startswith("vw") else self.stuck_steps_t)[depth_idx]

    def value_range(self, m: str) -> tuple[float, float]:
        return self.vw_range if m.startswith("vw") else self.t_range

    def spike(self, m: str) -> float:
        return self.vw_spike if m.startswith("vw") else self.t_spike


@dataclass
class MeasureState:
    last_valid: float | None = None
    last_valid_ts: float | None = None  # epoch seconds
    last_raw: float | None = None
    run_len: int = 0
    offset: float | None = None  # EWMA of (value - mean(other depths))


@dataclass
class SensorState:
    measures: dict[str, MeasureState] = field(default_factory=lambda: {m: MeasureState() for m in MEASURES})
    last_ts: float | None = None

    def to_json(self) -> str:
        return json.dumps({"last_ts": self.last_ts, "measures": {k: asdict(v) for k, v in self.measures.items()}})

    @classmethod
    def from_json(cls, s: str | None) -> SensorState:
        if not s:
            return cls()
        d = json.loads(s)
        st = cls(last_ts=d.get("last_ts"))
        for k, v in d.get("measures", {}).items():
            st.measures[k] = MeasureState(**v)
        return st


def _ts_seconds(ts: pd.Series) -> np.ndarray:
    return (pd.to_datetime(ts).astype("datetime64[ns]").astype("int64") // 10**9).to_numpy(dtype=float)


def _flag_measure(raw: np.ndarray, ts: np.ndarray, ms: MeasureState, m: str, cfg: QCConfig) -> np.ndarray:
    """Sequential flagging (needs history for stuck/spike); updates ``ms`` in place."""
    lo, hi = cfg.value_range(m)
    spike_thr, stuck_n = cfg.spike(m), cfg.stuck_steps(m)
    max_dt = cfg.spike_window_steps * STEP.total_seconds()
    flags = np.zeros(len(raw), dtype=np.int32)
    for i, x in enumerate(raw):
        if np.isnan(x):
            flags[i] = MISSING
            ms.last_raw, ms.run_len = None, 0
            continue
        f = 0
        if x < lo or x > hi:
            f |= OUT_OF_RANGE
            ms.last_raw, ms.run_len = None, 0
        else:
            if ms.last_raw is not None and abs(x - ms.last_raw) < 1e-9:
                ms.run_len += 1
            else:
                ms.run_len = 1
            ms.last_raw = x
            if ms.run_len >= stuck_n:
                f |= STUCK
            if (
                ms.last_valid is not None
                and ms.last_valid_ts is not None
                and ts[i] - ms.last_valid_ts <= max_dt
                and abs(x - ms.last_valid) > spike_thr
            ):
                f |= SPIKE
        flags[i] = f
        if f == 0:
            ms.last_valid, ms.last_valid_ts = float(x), ts[i]
    return flags


def process_sensor_batch(
    pdf: pd.DataFrame, state: SensorState | None = None, cfg: QCConfig | None = None
) -> tuple[pd.DataFrame, SensorState]:
    """Quality-control + impute one sensor's rows. Returns (silver rows, new state).

    ``pdf`` needs ``sensor_id``, ``event_time`` and the 10 measure columns (NaN = missing).
    Output keeps ``<m>_raw`` and adds ``<m>`` (clean/imputed), ``<m>_flag``, ``<m>_imp`` plus
    row-level ``n_missing``, ``n_faults``, ``n_imputed``, ``imputed``, ``quality_score``.
    """
    cfg = cfg or QCConfig()
    state = state or SensorState()
    pdf = pdf.sort_values("event_time").drop_duplicates("event_time", keep="last").reset_index(drop=True)
    # Ignore late rows already covered by the state (idempotence on replays).
    if state.last_ts is not None:
        pdf = pdf[_ts_seconds(pdf["event_time"]) > state.last_ts].reset_index(drop=True)
    n = len(pdf)
    out = pd.DataFrame({"sensor_id": pdf["sensor_id"].astype(str), "event_time": pd.to_datetime(pdf["event_time"])})
    if n == 0:
        return _empty_like(out), state
    ts = _ts_seconds(pdf["event_time"])

    raw = {m: pd.to_numeric(pdf[m], errors="coerce").to_numpy(dtype=float) for m in MEASURES}
    # Snapshot of "last valid before this batch" for ffill (flagging mutates the state).
    prev_valid = {m: (state.measures[m].last_valid, state.measures[m].last_valid_ts) for m in MEASURES}
    flags = {m: _flag_measure(raw[m], ts, state.measures[m], m, cfg) for m in MEASURES}
    clean = {m: np.where(flags[m] == 0, raw[m], np.nan) for m in MEASURES}
    filled = {m: clean[m].copy() for m in MEASURES}
    imp = {m: np.zeros(n, dtype=np.int32) for m in MEASURES}

    for m in MEASURES:
        _ffill_interp(filled[m], imp[m], ts, prev_valid[m], cfg)

    # Cross-depth: update offsets from fully observed rows, then fill what's left.
    for group in (VW_COLS, T_COLS):
        for m in group:
            others = [o for o in group if o != m]
            with warnings.catch_warnings():  # all-NaN columns are expected (sensor outages)
                warnings.simplefilter("ignore", RuntimeWarning)
                other_mean = np.nanmean(np.vstack([clean[o] for o in others]), axis=0) if others else None
            ms = state.measures[m]
            with np.errstate(all="ignore"):
                diffs = clean[m] - other_mean
            for d in diffs[~np.isnan(diffs)]:
                ms.offset = float(d) if ms.offset is None else (1 - cfg.offset_alpha) * ms.offset + cfg.offset_alpha * float(d)
            if ms.offset is None:
                continue
            todo = np.isnan(filled[m]) & ~np.isnan(other_mean)
            filled[m][todo] = other_mean[todo] + ms.offset
            imp[m][todo] = IMP_CROSS

    for m in MEASURES:
        out[f"{m}_raw"] = raw[m]
        out[m] = filled[m]
        out[f"{m}_flag"] = flags[m]
        out[f"{m}_imp"] = imp[m]
    fl = np.vstack([flags[m] for m in MEASURES])
    im = np.vstack([imp[m] for m in MEASURES])
    out["n_missing"] = ((fl & MISSING) > 0).sum(axis=0).astype(np.int32)
    out["n_faults"] = ((fl & (OUT_OF_RANGE | STUCK | SPIKE)) > 0).sum(axis=0).astype(np.int32)
    out["n_imputed"] = (im > 0).sum(axis=0).astype(np.int32)
    out["imputed"] = out["n_imputed"] > 0
    out["quality_score"] = 1.0 - (fl > 0).sum(axis=0) / len(MEASURES)
    state.last_ts = float(ts[-1])
    return out, state


def _ffill_interp(x: np.ndarray, imp: np.ndarray, ts: np.ndarray, prev: tuple, cfg: QCConfig) -> None:
    """In place: limited forward fill (from batch or state), then bounded linear interpolation."""
    n = len(x)
    step = STEP.total_seconds()
    valid_idx = np.flatnonzero(~np.isnan(x))
    prev_val, prev_ts = prev
    # last valid position before i (index into batch) or state
    j_prev = -1
    k = 0
    nxt = np.full(n, -1)
    # precompute next valid index for each i
    nv = -1
    for i in range(n - 1, -1, -1):
        nxt[i] = nv
        if not np.isnan(x[i]):
            nv = i
    orig = x.copy()
    for i in range(n):
        while k < len(valid_idx) and valid_idx[k] < i:
            j_prev = valid_idx[k]
            k += 1
        if not np.isnan(orig[i]):
            continue
        if j_prev >= 0:
            pv, pts = orig[j_prev], ts[j_prev]
        elif prev_val is not None and prev_ts is not None:
            pv, pts = prev_val, prev_ts
        else:
            pv, pts = None, None
        gap_before = (ts[i] - pts) / step if pts is not None else np.inf
        if pv is not None and gap_before <= cfg.ffill_limit:
            x[i], imp[i] = pv, IMP_FFILL
            continue
        j_next = nxt[i]
        if pv is not None and j_next >= 0:
            span = (ts[j_next] - pts) / step
            if span <= cfg.interp_max:
                w = (ts[i] - pts) / (ts[j_next] - pts)
                x[i], imp[i] = pv + w * (orig[j_next] - pv), IMP_INTERP


def _empty_like(base: pd.DataFrame) -> pd.DataFrame:
    out = base.iloc[0:0].copy()
    for m in MEASURES:
        out[f"{m}_raw"] = pd.Series(dtype=float)
        out[m] = pd.Series(dtype=float)
        out[f"{m}_flag"] = pd.Series(dtype=np.int32)
        out[f"{m}_imp"] = pd.Series(dtype=np.int32)
    for c in ("n_missing", "n_faults", "n_imputed"):
        out[c] = pd.Series(dtype=np.int32)
    out["imputed"] = pd.Series(dtype=bool)
    out["quality_score"] = pd.Series(dtype=float)
    return out


def silver_columns() -> list[tuple[str, str]]:
    """(name, spark DDL type) of a silver row, in order — single source of truth for the schema."""
    cols = [("sensor_id", "string"), ("event_time", "timestamp")]
    for m in MEASURES:
        cols += [(f"{m}_raw", "double"), (m, "double"), (f"{m}_flag", "int"), (f"{m}_imp", "int")]
    cols += [("n_missing", "int"), ("n_faults", "int"), ("n_imputed", "int"), ("imputed", "boolean"), ("quality_score", "double")]
    return cols


def row_flags(value: float | None, measure: str, cfg: QCConfig | None = None) -> int:
    """Stateless flag of a single value (missing / out-of-range) — used by the Spark UDF in bronze->silver."""
    cfg = cfg or QCConfig()
    if value is None or (isinstance(value, float) and np.isnan(value)):
        return MISSING
    lo, hi = cfg.value_range(measure)
    return OUT_OF_RANGE if (value < lo or value > hi) else 0
