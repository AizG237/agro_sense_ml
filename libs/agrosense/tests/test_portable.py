import math

import numpy as np
import pandas as pd
import pytest

from agrosense.features import ndvi_features
from agrosense.portable import FORMAT, PortableModel


def _doc():
    # 2 inputs: x (numeric, imputed with 5.0) and region (categorical: labels ["A", "B"], unseen -> 2)
    t1 = {  # x <= 3 ? 1.0 : 2.0
        "feature": [0, -1, -1],
        "threshold": [3.0, 0, 0],
        "left": [1, -1, -1],
        "right": [2, -1, -1],
        "value": [0, 1.0, 2.0],
        "cats": [None, None, None],
        "depth": 1,
    }
    t2 = {  # region in {B} ? +10 : -10
        "feature": [1, -1, -1],
        "threshold": [0, 0, 0],
        "left": [1, -1, -1],
        "right": [2, -1, -1],
        "value": [0, 10.0, -10.0],
        "cats": [[1], None, None],
        "depth": 1,
    }
    return {
        "format": FORMAT, "numeric": ["x"], "categorical": {"region": ["A", "B"]}, "imputer": {"x": 5.0},
        "assembler": ["x", "region"], "weights": [1.0, 0.1], "trees": [t1, t2],
    }  # fmt: skip


def test_portable_continuous_categorical_and_imputation():
    m = PortableModel(_doc())
    p = m.predict(
        [
            {"x": 1.0, "region": "B"},  # 1 + 0.1*10
            {"x": 4.0, "region": "A"},  # 2 - 1
            {"x": None, "region": "Z"},  # imputed 5 -> 2 ; unseen label -> right (-1)
            {"x": float("nan"), "region": "B"},  # NaN imputed too
        ]
    )
    assert np.allclose(p, [2.0, 1.0, 1.0, 3.0])
    assert m.features == ["x", "region"]


def test_portable_rejects_unknown_format():
    d = _doc() | {"format": "other"}
    with pytest.raises(ValueError):
        PortableModel(d)


def test_ndvi_features_use_only_passes_before_cutoff():
    cut = pd.Timestamp("2013-06-01")
    nd = pd.DataFrame(
        {
            "sample_id": ["s"] * 4,
            "event_time": [
                cut - pd.Timedelta(days=15),
                cut - pd.Timedelta(days=10),
                cut - pd.Timedelta(days=5),
                cut + pd.Timedelta(days=1),
            ],
            "ndvi": [0.4, 0.5, np.nan, 0.99],  # NaN = cloudy, last one is after the cutoff (must be ignored)
        }
    )
    f = ndvi_features(nd, pd.DataFrame({"sample_id": ["s", "empty"], "cutoff_caf": [cut, cut]})).set_index("sample_id")
    assert f.loc["s", "ndvi_last"] == 0.5 and f.loc["s", "ndvi_max"] == 0.5
    assert f.loc["s", "ndvi_n_valid"] == 2 and f.loc["s", "ndvi_days_since_last"] == 10
    assert math.isclose(f.loc["s", "ndvi_slope_20d"], 0.02)
    assert f.loc["empty", "ndvi_n_valid"] == 0 and math.isnan(f.loc["empty", "ndvi_last"])
