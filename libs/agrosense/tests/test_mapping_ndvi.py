import numpy as np
import pandas as pd

from agrosense.mapping import HORIZON_DAYS, build_catalog, sensor_for_field, stable_hash
from agrosense.ndvi import simulate_ndvi


def test_sensor_mapping_is_deterministic():
    sensors = [f"CAF{i:03d}" for i in range(1, 43)]
    assert sensor_for_field("F001", sensors) == sensor_for_field("F001", list(reversed(sensors)))
    assert stable_hash("x") == stable_hash("x")
    used = {sensor_for_field(f"F{i:03d}", sensors) for i in range(500)}
    assert len(used) > 35  # spreads across the farm


def test_catalog_respects_horizon_and_coverage():
    days = pd.date_range("2010-01-01", "2012-12-31", freq="D")
    avail = pd.DataFrame({"sensor_id": "CAF001", "date": days, "avail": 1.0})
    avail.loc[avail["date"].dt.year == 2011, "avail"] = 0.0  # 2011 unusable
    samples = pd.DataFrame({"sample_id": ["s1", "s2"], "field_id": ["F1", "F2"], "harvest_date": ["2021-08-15", "2021-07-30"]})
    cat = build_catalog(samples, avail)
    assert set(cat["caf_year"]) <= {2010, 2012}
    assert ((cat["harvest_caf"] - cat["cutoff_caf"]).dt.days == HORIZON_DAYS).all()
    assert not cat["low_coverage"].any()


def test_ndvi_curve_shape_and_coupling():
    s = {"field_id": "F1", "sample_id": "s1", "sowing_caf": pd.Timestamp("2012-03-01"), "harvest_caf": pd.Timestamp("2012-07-29")}
    env = pd.DataFrame({"vw_30": 0.3, "t_30": 15.0}, index=pd.date_range("2012-01-01", "2012-12-31"))
    lo = simulate_ndvi(s, env, yield_anomaly=-2)
    hi = simulate_ndvi(s, env, yield_anomaly=2)
    assert (lo["event_time"].diff().dropna() == pd.Timedelta(days=5)).all()
    v = hi["ndvi"].astype(float)
    assert np.nanmax(v) > 0.5 and np.nanmax(v) <= 1
    assert np.nanmax(hi["ndvi"].astype(float)) > np.nanmax(lo["ndvi"].astype(float))
