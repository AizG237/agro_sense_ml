import pandas as pd

from simulator.replay import lap_shift

S, E = pd.Timestamp("2013-07-29"), pd.Timestamp("2014-07-29")
L = E - S


def test_no_previous_event_no_shift():
    assert lap_shift(S, E, None) == pd.Timedelta(0)
    assert lap_shift(S, E, S - pd.Timedelta(days=3)) == pd.Timedelta(0)


def test_next_lap_starts_after_last_event():
    assert lap_shift(S, E, S + pd.Timedelta(days=100)) == L
    assert lap_shift(S, E, E + pd.Timedelta(days=1)) == 2 * L
    last = S + 2 * L + pd.Timedelta(hours=5)
    sh = lap_shift(S, E, last)
    assert S + sh > last and S + sh - L <= last
