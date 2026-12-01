import pandas as pd

from simulator.replay import _clean, default_live_range, season_ranges


def _cat():
    return pd.DataFrame(
        {
            "caf_year": [2012, 2012, 2014],
            "sowing_caf": pd.to_datetime(["2012-03-01", "2012-03-20", "2014-03-05"]),
            "cutoff_caf": pd.to_datetime(["2012-06-20", "2012-07-10", "2014-06-15"]),
        }
    )


def test_season_ranges_cover_lookback_and_cutoff():
    r = season_ranges(_cat())
    assert len(r) == 2
    (s1, e1), (s2, e2) = r
    assert s1 <= pd.Timestamp("2012-06-20") - pd.Timedelta(days=30)
    assert e1 > pd.Timestamp("2012-07-10")  # watermark must pass the last cutoff
    assert s2.year == 2014 and e2 > pd.Timestamp("2014-06-15")


def test_live_range_starts_after_seed():
    ((s, e),) = default_live_range(_cat(), 10)
    assert s == season_ranges(_cat())[-1][1] and (e - s).days == 10


def test_clean_json_values():
    assert _clean(float("nan")) is None
    assert _clean(0.123456) == 0.1235
