"""Deterministic projection of Kaggle field-seasons (2021) onto CAF sensors and years.

* each ``field_id`` gets one CAF sensor: ``sha256(field_id) mod n_sensors`` (stable across runs);
* each (field_id, harvest_date) season is projected onto a CAF year in which that sensor has
  enough data over the season window; the year is again chosen by hash among eligible years;
* the date shift keeps month/day: ``harvest_caf = harvest_2021.replace(year=Y)``;
* features are only computed up to ``cutoff = harvest_caf - 42 days`` (6-week forecast horizon).
"""

from __future__ import annotations

import hashlib

import pandas as pd

HORIZON_DAYS = 42
SEASON_DAYS = 150  # sowing -> harvest assumed for (spring) wheat
FEATURE_LOOKBACK_DAYS = 30


def stable_hash(s: str) -> int:
    return int(hashlib.sha256(s.encode()).hexdigest(), 16)


def sensor_for_field(field_id: str, sensors: list[str]) -> str:
    ss = sorted(sensors)
    return ss[stable_hash(str(field_id)) % len(ss)]


def shift_year(ts: pd.Timestamp, year: int) -> pd.Timestamp:
    try:
        return ts.replace(year=year)
    except ValueError:  # Feb 29
        return ts.replace(year=year, day=28)


def coverage_by_sensor_year(caf15: pd.DataFrame, measure: str = "vw_30") -> pd.DataFrame:
    """Daily availability (fraction of non-missing 15-min values) per sensor and date."""
    d = caf15[["sensor_id", "event_time", measure]].copy()
    d["date"] = d["event_time"].dt.normalize()
    return d.groupby(["sensor_id", "date"])[measure].apply(lambda s: s.notna().mean()).rename("avail").reset_index()


def build_catalog(
    samples: pd.DataFrame,
    daily_avail: pd.DataFrame,
    allowed_years: list[int] | None = None,
    min_coverage: float = 0.5,
) -> pd.DataFrame:
    """One row per training/inference sample with its CAF sensor, year and key dates.

    ``samples`` needs ``sample_id, field_id, harvest_date``.
    A year is eligible if the sensor's mean daily availability over
    [cutoff - FEATURE_LOOKBACK_DAYS, cutoff] is >= ``min_coverage``; if none qualifies the
    best-covered year is used and ``low_coverage`` is set (the model must cope with it).
    """
    sensors = sorted(daily_avail["sensor_id"].unique())
    avail = daily_avail.set_index(["sensor_id", "date"])["avail"]
    years_all = sorted({d.year for d in daily_avail["date"]})
    years = [y for y in years_all if allowed_years is None or y in allowed_years]
    rows = []
    for r in samples.itertuples(index=False):
        sid = sensor_for_field(r.field_id, sensors)
        harvest = pd.Timestamp(r.harvest_date)
        scores = {}
        for y in years:
            cutoff = shift_year(harvest, y) - pd.Timedelta(days=HORIZON_DAYS)
            days = pd.date_range(cutoff - pd.Timedelta(days=FEATURE_LOOKBACK_DAYS), cutoff, freq="D")
            scores[y] = float(avail.reindex([(sid, d) for d in days]).fillna(0).mean())
        eligible = [y for y in years if scores[y] >= min_coverage]
        if eligible:
            year = eligible[stable_hash(f"{r.field_id}|{harvest.date()}") % len(eligible)]
        else:
            year = max(scores, key=scores.get)
        h_caf = shift_year(harvest, year)
        rows.append(
            {
                "sample_id": r.sample_id,
                "field_id": r.field_id,
                "sensor_id": sid,
                "caf_year": year,
                "harvest_date_orig": harvest,
                "harvest_caf": h_caf,
                "sowing_caf": h_caf - pd.Timedelta(days=SEASON_DAYS),
                "cutoff_caf": h_caf - pd.Timedelta(days=HORIZON_DAYS),
                "coverage": scores[year],
                "low_coverage": not eligible,
            }
        )
    return pd.DataFrame(rows)
