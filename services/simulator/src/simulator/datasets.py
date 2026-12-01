"""Locate and load the raw datasets (extracted folders or original zip archives)."""

from __future__ import annotations

import hashlib
import io
import zipfile
from pathlib import Path

import pandas as pd

from agrosense.caf import iter_sensor_15min  # noqa: F401  (re-exported for the simulator)

KAGGLE_TRAIN, KAGGLE_TEST = "crop_yield_train.csv", "crop_yield_test.csv"
CROP = "Wheat"


def _read_named_csv(raw_dir: Path, name: str) -> pd.DataFrame | None:
    for p in Path(raw_dir).rglob(name):
        return pd.read_csv(p)
    for z in Path(raw_dir).rglob("*.zip"):
        with zipfile.ZipFile(z) as zf:
            for n in zf.namelist():
                if n.endswith(name):
                    return pd.read_csv(io.BytesIO(zf.read(n)))
    return None


def load_samples(raw_dir: Path, crop: str = CROP) -> pd.DataFrame:
    """Kaggle rows of the chosen crop, with a stable ``sample_id`` and a ``split`` column."""
    frames = []
    for split, name in (("train", KAGGLE_TRAIN), ("test", KAGGLE_TEST)):
        df = _read_named_csv(raw_dir, name)
        if df is None:
            if split == "train":
                raise FileNotFoundError(f"{name} not found under {raw_dir}")
            continue
        df.columns = [c.strip() for c in df.columns]
        df["split"] = split
        df["row_idx"] = range(len(df))
        frames.append(df)
    all_ = pd.concat(frames, ignore_index=True)
    all_ = all_[all_["crop_type"].astype(str).str.strip().str.lower() == crop.lower()].copy()
    all_["field_id"] = all_["field_id"].astype(str)
    all_["harvest_date"] = pd.to_datetime(all_["harvest_date"])
    all_["sample_id"] = [
        hashlib.sha1(f"{s}|{i}|{f}|{h:%Y-%m-%d}".encode(), usedforsecurity=False).hexdigest()[:16]
        for s, i, f, h in zip(all_["split"], all_["row_idx"], all_["field_id"], all_["harvest_date"])
    ]
    if "yield_tpha" not in all_:
        all_["yield_tpha"] = float("nan")
    return all_.drop(columns=["row_idx"]).reset_index(drop=True)
