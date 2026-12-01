"""Simulated NDVI (stand-in for Copernicus Sentinel-2), one value per field every 5 days.

ndvi(t) = soil + amp * green_up(t) * (1 - senescence(t)) + noise, where
  green_up / senescence are logistic curves anchored on sowing / harvest dates,
  amp = 0.55 * vigor, vigor = 1 + a_y * yield_anomaly + a_w * moisture_anomaly - a_h * heat_stress.

``a_y`` (``NDVI_YIELD_COUPLING``) is an explicit simulation hypothesis: real canopy vigour is
correlated with final yield. It is documented in docs/data.md and an ablation without NDVI is
logged by the training job. 20 % of passes are cloudy (value missing, ``cloud=True``).
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from agrosense.mapping import stable_hash

REVISIT_DAYS = 5


@dataclass(frozen=True)
class NDVIConfig:
    yield_coupling: float = 0.35
    moisture_coupling: float = 1.5
    heat_coupling: float = 0.03
    noise_sd: float = 0.03
    cloud_prob: float = 0.2
    seed: int = 7


def pass_dates(field_id: str, start: pd.Timestamp, end: pd.Timestamp) -> pd.DatetimeIndex:
    phase = stable_hash(f"phase|{field_id}") % REVISIT_DAYS
    first = start.normalize() + pd.Timedelta(days=phase, hours=10, minutes=30)  # ~ Sentinel-2 overpass
    return pd.date_range(first, end, freq=f"{REVISIT_DAYS}D")


def logistic(x: np.ndarray) -> np.ndarray:
    return 1.0 / (1.0 + np.exp(-x))


def simulate_ndvi(
    sample: dict,
    daily_env: pd.DataFrame,
    yield_anomaly: float,
    cfg: NDVIConfig = NDVIConfig(),
) -> pd.DataFrame:
    """NDVI time series of one field-season.

    sample: needs field_id, sample_id, sowing_caf, harvest_caf.
    daily_env: index = date, columns ``vw_30`` and ``t_30`` (daily means of the field's sensor,
               may contain NaN — then the modulation term is neutral).
    yield_anomaly: (yield - mean) / std among training wheat fields, clipped to [-3, 3].
    """
    sow, harv = pd.Timestamp(sample["sowing_caf"]), pd.Timestamp(sample["harvest_caf"])
    dates = pass_dates(str(sample["field_id"]), sow, harv)
    rng = np.random.default_rng([cfg.seed, stable_hash(str(sample["sample_id"])) % (2**32)])
    env = daily_env.reindex(pd.date_range(sow.normalize() - pd.Timedelta(days=30), harv.normalize(), freq="D"))
    vw_clim = env["vw_30"].mean() if env["vw_30"].notna().any() else np.nan
    rows = []
    for d in dates:
        win = env.loc[d.normalize() - pd.Timedelta(days=14) : d.normalize()]
        m_anom = (win["vw_30"].mean() - vw_clim) if not np.isnan(vw_clim) else 0.0
        heat = np.clip(win["t_30"].mean() - 22.0, 0, None) if win["t_30"].notna().any() else 0.0
        m_anom = 0.0 if np.isnan(m_anom) else m_anom
        vigor = 1.0 + cfg.yield_coupling * np.clip(yield_anomaly, -3, 3) / 3 + cfg.moisture_coupling * m_anom - cfg.heat_coupling * heat
        x_up = (d - (sow + pd.Timedelta(days=45))).days / 8.0
        x_down = (d - (harv - pd.Timedelta(days=20))).days / 6.0
        val = 0.15 + 0.55 * max(vigor, 0.2) * logistic(x_up) * (1 - logistic(x_down)) + rng.normal(0, cfg.noise_sd)
        cloud = rng.random() < cfg.cloud_prob
        rows.append(
            {
                "field_id": str(sample["field_id"]),
                "sample_id": str(sample["sample_id"]),
                "event_time": d,
                "ndvi": None if cloud else float(np.clip(val, -1, 1)),
                "cloud": bool(cloud),
            }
        )
    return pd.DataFrame(rows)
