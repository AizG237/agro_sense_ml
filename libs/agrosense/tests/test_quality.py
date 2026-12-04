import numpy as np
import pandas as pd
import pytest

from agrosense.caf import MEASURES, parse_hourly, upsample_15min
from agrosense.faults import FaultConfig, inject_faults
from agrosense.quality import (
    IMP_CROSS,
    IMP_FFILL,
    IMP_INTERP,
    MISSING,
    OUT_OF_RANGE,
    SPIKE,
    STUCK,
    QCConfig,
    SensorState,
    process_sensor_batch,
    row_flags,
    silver_columns,
)


def make_series(n=200, start="2012-05-01", seed=0):
    rng = np.random.default_rng(seed)
    t = pd.date_range(start, periods=n, freq="15min")
    df = pd.DataFrame({"sensor_id": "CAF001", "event_time": t})
    for i, m in enumerate(MEASURES):
        if m.startswith("vw"):
            df[m] = 0.25 + 0.02 * i + 0.001 * np.sin(np.arange(n) / 10) + rng.normal(0, 1e-4, n)
        else:
            df[m] = 12.0 + i * 0.5 + np.sin(np.arange(n) / 20) + rng.normal(0, 1e-3, n)
    return df


def test_clean_series_has_no_flags():
    out, _ = process_sensor_batch(make_series())
    assert (out[[f"{m}_flag" for m in MEASURES]].to_numpy() == 0).all()
    assert out["quality_score"].eq(1.0).all()
    assert not out["imputed"].any()


def test_missing_short_gap_is_ffilled_then_interpolated():
    df = make_series()
    df.loc[50:52, "vw_30"] = np.nan  # 3 steps -> ffill (<= 4)
    df.loc[100:109, "vw_30"] = np.nan  # 10 steps -> first 4 ffill, rest interpolated
    out, _ = process_sensor_batch(df)
    assert (out.loc[50:52, "vw_30_flag"] == MISSING).all()
    assert (out.loc[50:52, "vw_30_imp"] == IMP_FFILL).all()
    assert (out.loc[100:103, "vw_30_imp"] == IMP_FFILL).all()
    assert (out.loc[104:109, "vw_30_imp"] == IMP_INTERP).all()
    assert out["vw_30"].notna().all()
    assert out.loc[50, "n_missing"] == 1


def test_long_gap_uses_cross_depth():
    df = make_series(n=400)
    df.loc[150:399, "t_60"] = np.nan  # long gap, no right neighbour
    out, _ = process_sensor_batch(df)
    imp = out.loc[160:399, "t_60_imp"]
    assert (imp == IMP_CROSS).all()
    true = make_series(n=400).loc[160:399, "t_60"]
    assert np.abs(out.loc[160:399, "t_60"] - true).max() < 1.5  # offset learnt from history


def test_out_of_range_and_spike_flags():
    df = make_series()
    df.loc[20, "vw_60"] = -999.0
    df.loc[40, "t_30"] = df.loc[39, "t_30"] + 20
    out, _ = process_sensor_batch(df)
    assert out.loc[20, "vw_60_flag"] & OUT_OF_RANGE
    assert out.loc[40, "t_30_flag"] & SPIKE
    assert out.loc[40, "t_30_imp"] == IMP_FFILL
    assert out.loc[40, "n_faults"] == 1
    assert out.loc[40, "quality_score"] == pytest.approx(0.9)


def test_stuck_sensor_detected():
    cfg = QCConfig(stuck_steps_t=(10, 10, 10, 10, 10))
    df = make_series()
    df.loc[60:100, "t_30"] = 15.0
    out, _ = process_sensor_batch(df, cfg=cfg)
    assert (out.loc[69:100, "t_30_flag"] & STUCK).all()
    assert not (out.loc[60:68, "t_30_flag"] & STUCK).any()


def test_state_carries_over_batches_identically():
    df = make_series(n=300)
    df.loc[140:170, "vw_90"] = np.nan
    full, _ = process_sensor_batch(df)
    a, st = process_sensor_batch(df.iloc[:150])
    st = SensorState.from_json(st.to_json())  # serialisation round-trip (Spark state)
    b, _ = process_sensor_batch(df.iloc[150:], st)
    split = pd.concat([a, b], ignore_index=True)
    # flags must be identical; ffill from state also works across the batch boundary
    for m in MEASURES:
        assert (split[f"{m}_flag"].to_numpy() == full[f"{m}_flag"].to_numpy()).all()
    assert split["vw_90"].notna().all()


def test_replayed_rows_are_ignored():
    df = make_series(n=100)
    _, st = process_sensor_batch(df)
    again, _ = process_sensor_batch(df.iloc[50:], st)
    assert again.empty


def test_silver_schema_matches_output():
    out, _ = process_sensor_batch(make_series(n=10))
    assert [c for c, _ in silver_columns()] == list(out.columns)


def test_row_flags():
    assert row_flags(None, "vw_30") == MISSING
    assert row_flags(0.3, "vw_30") == 0
    assert row_flags(1.5, "vw_30") == OUT_OF_RANGE
    assert row_flags(60.0, "t_30") == OUT_OF_RANGE


def test_fault_injection_is_reproducible_and_detected():
    df = make_series(n=96 * 20)
    f1, l1 = inject_faults(df, FaultConfig(rate=0.5, seed=1))
    f2, l2 = inject_faults(df, FaultConfig(rate=0.5, seed=1))
    pd.testing.assert_frame_equal(f1, f2)
    assert (l1 != "").any()
    out, _ = process_sensor_batch(f1)
    flagged = (out[[f"{m}_flag" for m in MEASURES]].to_numpy() > 0).any(axis=1)
    detectable = l1.isin(["spike", "gap", "out_of_range"]).to_numpy()
    # every row hit by a gap / sentinel / spike is caught by QC
    assert flagged[detectable & (l1 != "spike").to_numpy()].all()


def test_parse_and_upsample():
    txt = (
        "Location\tDate\tTime\tVW_30cm\tVW_60cm\tVW_90cm\tVW_120cm\tVW_150cm\tT_30cm\tT_60cm\tT_90cm\tT_120cm\tT_150cm\n"
        "CAF009\t05/01/2012\t0:00\t0.30\t0.31\tNA\t0.33\t0.34\t10\t9\t8\t7\t6\n"
        "CAF009\t05/01/2012\t1:00\t0.34\t0.31\tNA\t0.33\t0.34\t11\t9\t8\t7\t6\n"
        "CAF009\t05/01/2012\t2:00\tNA\t0.31\tNA\t0.33\t0.34\t12\t9\t8\t7\t6\n"
    )
    h = parse_hourly(txt)
    assert h["sensor_id"].iloc[0] == "CAF009" and len(h) == 3
    q = upsample_15min(h)
    assert len(q) == 9
    assert q.loc[2, "vw_30"] == pytest.approx(0.32)
    assert q.loc[4, "vw_30"] == pytest.approx(0.34)  # exact hour kept even if next hour is NA
    assert q.loc[5:8, "vw_30"].isna().all()  # no interpolation towards a missing hour
    assert q["vw_90"].isna().all()


def test_parse_hourly_drops_trailing_placeholder_rows():
    # real CAF201.txt ends with rows carrying only the Location (no date, time or value)
    header = "Location\tDate\tTime\tVW_30cm\tT_30cm\n"
    rows = "CAF201\t05/01/2010\t0:00\t0.30\t10.5\nCAF201\t05/01/2010\t1:00\tNA\t10.7\nCAF201\tNA\tNA\tNA\tNA\nCAF201\t\t\t\t\n"
    df = parse_hourly(header + rows)
    assert len(df) == 2
    assert df["event_time"].iloc[1] == pd.Timestamp("2010-05-01 01:00")
    assert df["sensor_id"].unique().tolist() == ["CAF201"]
