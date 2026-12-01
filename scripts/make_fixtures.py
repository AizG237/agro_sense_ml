"""Generate small synthetic files with the SAME format as the real datasets.

Used by CI and by `make fixtures` when the real archives are not available.
NEVER used to report model performance: docs and MLflow runs say which data source was used.

    python scripts/make_fixtures.py --out data/fixtures --sensors 6 --years 2012 2013
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

DEPTHS = (30, 60, 90, 120, 150)
CROPS = ["Wheat", "Maize", "Rice", "Soybean", "Barley"]
REGIONS = ["North", "South", "East", "West", "Central"]
SEASONS = ["Spring", "Summer", "Autumn", "Winter"]


def caf_file(sensor: str, years: list[int], rng) -> str:
    t = pd.date_range(f"{years[0]}-01-01", f"{years[-1]}-12-31 23:00", freq="1h")
    doy = t.dayofyear.to_numpy()
    hod = t.hour.to_numpy()
    lines = ["Location\tDate\tTime\t" + "\t".join(f"VW_{d}cm" for d in DEPTHS) + "\t" + "\t".join(f"T_{d}cm" for d in DEPTHS)]
    vw_base = 0.30 + 0.08 * np.cos(2 * np.pi * (doy - 60) / 365) + rng.normal(0, 0.01)
    t_base = 10 - 9 * np.cos(2 * np.pi * (doy - 20) / 365)
    cols = []
    for i, _d in enumerate(DEPTHS):
        v = np.round(np.clip(vw_base + 0.01 * i + rng.normal(0, 0.003, len(t)), 0.15, 0.45), 3)
        cols.append(v)
    for i, _d in enumerate(DEPTHS):
        amp = 2.5 * np.exp(-i)
        v = np.round(t_base * (1 - 0.1 * i) + amp * np.sin(2 * np.pi * (hod - 9) / 24) + rng.normal(0, 0.05, len(t)), 1)
        cols.append(v)
    mat = np.vstack(cols).T.astype(object)
    # ~46 % missing like CAF: whole-depth outages (long) + random holes
    for j in range(mat.shape[1]):
        for _ in range(rng.integers(1, 4)):
            s = rng.integers(0, len(t))
            mat[s : s + rng.integers(24 * 20, 24 * 150), j] = None
        mat[rng.random(len(t)) < 0.05, j] = None
    for k in range(len(t)):
        vals = ["NA" if x is None else str(x) for x in mat[k]]
        lines.append(f"{sensor}\t{t[k]:%m/%d/%Y}\t{t[k].hour}:00\t" + "\t".join(vals))
    return "\n".join(lines) + "\n"


def kaggle(n_rows: int, n_fields: int, rng, with_target: bool = True) -> pd.DataFrame:
    fields = [f"FLD{i:04d}" for i in range(n_fields)]
    df = pd.DataFrame(
        {
            "soil_ph": rng.normal(6.5, 0.6, n_rows).round(2),
            "soil_moisture": rng.uniform(10, 40, n_rows).round(2),
            "avg_temperature": rng.normal(22, 4, n_rows).round(2),
            "total_rainfall": rng.uniform(200, 1200, n_rows).round(1),
            "fertilizer_amount": rng.uniform(50, 300, n_rows).round(1),
            "pesticide_usage": rng.uniform(0, 20, n_rows).round(2),
            "sunlight_hours": rng.uniform(5, 10, n_rows).round(2),
            "nitrogen_content": rng.uniform(10, 80, n_rows).round(1),
            "phosphorus_content": rng.uniform(5, 60, n_rows).round(1),
            "potassium_content": rng.uniform(50, 250, n_rows).round(1),
            "irrigation_frequency": rng.integers(0, 10, n_rows),
            "crop_type": rng.choice(CROPS, n_rows),
            "region": rng.choice(REGIONS, n_rows),
            "season": rng.choice(SEASONS, n_rows),
            "harvest_date": (pd.Timestamp("2021-06-15") + pd.to_timedelta(rng.integers(0, 90, n_rows), unit="D")).strftime("%Y-%m-%d"),
            "field_id": rng.choice(fields, n_rows),
        }
    )
    if with_target:
        y = (
            3
            + 0.02 * df["nitrogen_content"]
            + 0.004 * df["fertilizer_amount"]
            - 0.5 * (df["soil_ph"] - 6.5).abs()
            + rng.normal(0, 0.5, n_rows)
        )
        df["yield_tpha"] = y.round(3)
    return df


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/fixtures")
    ap.add_argument("--sensors", type=int, default=6)
    ap.add_argument("--years", type=int, nargs="+", default=[2012, 2013])
    ap.add_argument("--rows", type=int, default=600)
    ap.add_argument("--seed", type=int, default=0)
    a = ap.parse_args()
    rng = np.random.default_rng(a.seed)
    out = Path(a.out)
    (out / "caf" / "Hourly").mkdir(parents=True, exist_ok=True)
    for i in range(1, a.sensors + 1):
        sid = f"CAF{i:03d}"
        (out / "caf" / "Hourly" / f"{sid}.txt").write_text(caf_file(sid, a.years, rng))
    (out / "kaggle").mkdir(exist_ok=True)
    kaggle(a.rows, max(20, a.rows // 10), rng).to_csv(out / "kaggle" / "crop_yield_train.csv", index=False)
    kaggle(a.rows // 4, max(10, a.rows // 40), rng, with_target=False).to_csv(out / "kaggle" / "crop_yield_test.csv", index=False)
    print(f"fixtures written to {out}")


if __name__ == "__main__":
    main()
