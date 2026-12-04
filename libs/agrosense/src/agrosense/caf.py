"""Cook Agronomy Farm (CAF) sensor files: parsing and 15-minute upsampling.

Hourly files look like (tab separated, ``NA`` for missing values)::

    Location  Date        Time  VW_30cm  VW_60cm ... T_150cm
    CAF003    04/20/2007  1:00  0.312    NA      ... 7.9
"""

from __future__ import annotations

import io
import re
import zipfile
from pathlib import Path

import numpy as np
import pandas as pd

DEPTHS = (30, 60, 90, 120, 150)
VW_COLS = tuple(f"vw_{d}" for d in DEPTHS)
T_COLS = tuple(f"t_{d}" for d in DEPTHS)
MEASURES = VW_COLS + T_COLS

_RENAME = {f"VW_{d}cm": f"vw_{d}" for d in DEPTHS} | {f"T_{d}cm": f"t_{d}" for d in DEPTHS}
_SENSOR_RE = re.compile(r"(CAF\d{3})", re.IGNORECASE)


def sensor_id_from_name(name: str) -> str | None:
    m = _SENSOR_RE.search(Path(name).name)
    return m.group(1).upper() if m else None


def parse_hourly(raw: bytes | str, sensor_id: str | None = None) -> pd.DataFrame:
    """Parse one hourly CAF file into a tidy frame indexed by nothing.

    Returns columns: sensor_id, event_time (naive local time), vw_30..t_150 (float, NaN = missing).
    """
    text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else raw
    df = pd.read_csv(io.StringIO(text), sep="\t", na_values=["NA", "NaN", ""], dtype=str)
    df.columns = [c.strip() for c in df.columns]
    df = df.rename(columns=_RENAME)
    if sensor_id is None:
        sensor_id = str(df["Location"].dropna().iloc[0]).strip().upper()
    # Real CAF files can end with placeholder rows that carry only the Location (CAF201: 890 rows,
    # no date, no time, no value): they hold no information, drop them before parsing timestamps.
    df = df.dropna(subset=["Date", "Time"]).reset_index(drop=True)
    hours = df["Time"].str.strip().str.split(":").str[0].astype(int)
    dates = pd.to_datetime(df["Date"].str.strip(), format="%m/%d/%Y")
    out = pd.DataFrame({"sensor_id": sensor_id, "event_time": dates + pd.to_timedelta(hours, unit="h")})
    for m in MEASURES:
        out[m] = pd.to_numeric(df[m], errors="coerce") if m in df.columns else np.nan
    out = out.drop_duplicates("event_time").sort_values("event_time").reset_index(drop=True)
    return out


def upsample_15min(hourly: pd.DataFrame) -> pd.DataFrame:
    """Linear interpolation hourly -> 15 min, **only between two consecutive valid hourly values**.

    A missing hourly value stays missing at 15-min resolution (no invention of data across gaps).
    """
    if hourly.empty:
        return hourly.copy()
    h = hourly.set_index("event_time").sort_index()
    sensor = h["sensor_id"].iloc[0]
    full_hours = pd.date_range(h.index.min(), h.index.max(), freq="1h")
    h = h.reindex(full_hours)
    idx15 = pd.date_range(full_hours[0], full_hours[-1], freq="15min")
    h0 = idx15.floor("1h")
    h1 = h0 + pd.Timedelta(hours=1)
    frac = ((idx15 - h0) / pd.Timedelta(hours=1)).to_numpy()
    out = pd.DataFrame({"sensor_id": sensor, "event_time": idx15})
    for m in MEASURES:
        s = h[m]
        v0 = s.reindex(h0).to_numpy(dtype=float)
        v1 = s.reindex(h1).to_numpy(dtype=float)
        val = v0 + (v1 - v0) * frac
        val = np.where(frac == 0, v0, val)  # exact hour: keep the hourly value even if next is NA
        out[m] = val
    return out


def iter_hourly_files(raw_dir: Path):
    """Yield (sensor_id, bytes) for every hourly CAF file found in ``raw_dir``.

    Accepts either the extracted tree (``**/Hourly/CAF*.txt``) or the original zip archive(s).
    """
    raw_dir = Path(raw_dir)
    seen: set[str] = set()
    for p in sorted(raw_dir.rglob("*.txt")):
        if "hourly" in str(p.parent).lower() and (sid := sensor_id_from_name(p.name)) and sid not in seen:
            seen.add(sid)
            yield sid, p.read_bytes()
    if seen:
        return
    for z in sorted(raw_dir.glob("*.zip")):
        with zipfile.ZipFile(z) as zf:
            for n in sorted(zf.namelist()):
                if "hourly" in n.lower() and n.lower().endswith(".txt"):
                    sid = sensor_id_from_name(n)
                    if sid and sid not in seen:
                        seen.add(sid)
                        yield sid, zf.read(n)


def load_all_hourly(raw_dir: Path) -> pd.DataFrame:
    frames = [parse_hourly(b, sid) for sid, b in iter_hourly_files(raw_dir)]
    if not frames:
        raise FileNotFoundError(f"No CAF hourly files found under {raw_dir}")
    return pd.concat(frames, ignore_index=True)


def iter_sensor_15min(raw_dir: Path, start=None, end=None, sensors: set[str] | None = None):
    """Yield (sensor_id, 15-min frame) one sensor at a time (bounded memory), optionally time/sensor-filtered."""
    for sid, raw in iter_hourly_files(raw_dir):
        if sensors is not None and sid not in sensors:
            continue
        h = parse_hourly(raw, sid)
        if start is not None:
            h = h[h["event_time"] >= start - pd.Timedelta(hours=1)]
        if end is not None:
            h = h[h["event_time"] < end + pd.Timedelta(hours=1)]
        if h.empty:
            continue
        q = upsample_15min(h)
        if start is not None:
            q = q[q["event_time"] >= start]
        if end is not None:
            q = q[q["event_time"] < end]
        yield sid, q.reset_index(drop=True)
