import time

import pytest

from agrosense.portable import FORMAT, PortableModel
from api.app import create_app
from api.model_store import Loaded, ModelStore

DOC = {
    "format": FORMAT,
    "numeric": ["soil_ph", "vw_30_mean_30d"],
    "categorical": {"region": ["North", "South"], "season": ["Spring"]},
    "imputer": {"soil_ph": 6.5, "vw_30_mean_30d": 0.3},
    "assembler": ["soil_ph", "vw_30_mean_30d", "region", "season"],
    "weights": [1.0],
    "trees": [
        {
            "feature": [0, -1, -1],
            "threshold": [6.0, 0, 0],
            "left": [1, -1, -1],
            "right": [2, -1, -1],
            "value": [0, 3.0, 5.0],
            "cats": [None] * 3,
            "depth": 1,
        }
    ],
    "reference": {"soil_ph": {"mean": 6.5, "std": 0.5}},
    "drift_features": ["soil_ph"],
    "meta": {"horizon_days": 42},
}


class FakeStore(ModelStore):
    def __init__(self, loaded=True):
        super().__init__("agrosense-yield")
        if loaded:
            self._current = Loaded(PortableModel(DOC), "agrosense-yield", "3", "run123", "champion", time.time())


@pytest.fixture
def client():
    return create_app(FakeStore(), start_background=False).test_client()


def test_health_ready_and_info(client):
    assert client.get("/health").status_code == 200
    r = client.get("/ready")
    assert r.status_code == 200 and r.json["model_version"] == "3"
    info = client.get("/model-info").json
    assert info["features"]["numeric"] == ["soil_ph", "vw_30_mean_30d"]


def test_not_ready_without_model():
    c = create_app(FakeStore(loaded=False), start_background=False).test_client()
    assert c.get("/ready").status_code == 503
    assert c.post("/predict", json={"region": "North", "season": "Spring"}).status_code == 503


def test_predict_and_request_id(client):
    r = client.post("/predict", json={"region": "North", "season": "Spring", "soil_ph": 7.0}, headers={"X-Request-ID": "abc"})
    assert r.status_code == 200
    assert r.json["prediction_tpha"] == 5.0
    assert r.json["imputed_features"] == ["vw_30_mean_30d"]
    assert r.json["model"]["version"] == "3"
    assert r.headers["X-Request-ID"] == "abc"


def test_validation_errors(client):
    assert client.post("/predict", json={"region": "North", "season": "Spring", "soil_ph": 42}).status_code == 422
    assert client.post("/predict", json={"region": "North", "season": "Spring", "unknown": 1}).status_code == 422
    assert client.post("/predict", json={"season": "Spring"}).status_code == 422
    assert client.post("/predict", data="not json", content_type="application/json").status_code == 422


def test_batch_and_metrics(client):
    items = [{"region": "South", "season": "Spring", "soil_ph": 5.0}] * 30
    r = client.post("/predict/batch", json={"items": items})
    assert r.status_code == 200 and r.json["count"] == 30
    assert all(p["prediction_tpha"] == 3.0 for p in r.json["predictions"])
    assert client.post("/predict/batch", json={"items": []}).status_code == 422
    m = client.get("/metrics").data.decode()
    assert "agrosense_api_predictions_total" in m
    assert 'agrosense_api_feature_drift_zscore{feature="soil_ph"} 3.0' in m  # |5.0 - 6.5| / 0.5
