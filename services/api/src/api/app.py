"""AgroSense inference API (Flask, served by gunicorn).

GET  /health       liveness (process up)
GET  /ready        readiness (a champion model is loaded) — 503 otherwise
GET  /model-info   model name / version / run / features / training metrics
POST /predict      one field-season  -> yield (t/ha) 6 weeks before harvest
POST /predict/batch up to 1000 items
GET  /metrics      Prometheus (multiprocess-aware)
"""

from __future__ import annotations

import json
import logging
import math
import os
import sys
import time
import uuid

from flask import Flask, Response, g, jsonify, request
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Gauge, Histogram, generate_latest
from pydantic import ValidationError

from api.drift import DriftMonitor
from api.model_store import ModelStore, from_env
from api.schemas import BatchRequest, Observation

REQS = Counter("agrosense_api_requests_total", "HTTP requests", ["endpoint", "method", "status"])
LATENCY = Histogram(
    "agrosense_api_request_duration_seconds",
    "Request latency",
    ["endpoint"],
    buckets=(0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5),
)
PREDICTIONS = Counter("agrosense_api_predictions_total", "Predictions served", ["model_version"])
PRED_VALUE = Histogram("agrosense_api_prediction_tpha", "Predicted yield (t/ha)", buckets=(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 15))
IMPUTED = Counter("agrosense_api_imputed_features_total", "Input features missing in requests (imputed by the model)", ["group"])
ERRORS = Counter("agrosense_api_errors_total", "Errors by type", ["type"])
MODEL_LOADED = Gauge("agrosense_api_model_loaded", "1 if a model is loaded", multiprocess_mode="max")
MODEL_VERSION = Gauge("agrosense_api_model_version", "Registry version of the served model", multiprocess_mode="max")
MODEL_AGE = Gauge("agrosense_api_model_loaded_timestamp_seconds", "When the served model was loaded", multiprocess_mode="max")
DRIFT = Gauge(
    "agrosense_api_feature_drift_zscore",
    "|mean(recent inputs) - mean(train)| / std(train) over the last requests",
    ["feature"],
    multiprocess_mode="max",
)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        doc = {"ts": self.formatTime(record), "level": record.levelname, "logger": record.name, "msg": record.getMessage()}
        doc.update(getattr(record, "extra_fields", {}))
        return json.dumps(doc, default=str)


def _setup_logging() -> logging.Logger:
    h = logging.StreamHandler(sys.stdout)
    h.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [h]
    root.setLevel(os.getenv("LOG_LEVEL", "INFO"))
    return logging.getLogger("api")


def _feature_group(name: str) -> str:
    if name.startswith("ndvi_"):
        return "ndvi"
    if name.endswith(("_7d", "_30d")):
        return "sensor"
    return "static"


def create_app(store: ModelStore | None = None, start_background: bool = True) -> Flask:
    log = _setup_logging()
    app = Flask(__name__)
    app.json.sort_keys = False
    store = store or from_env()
    state: dict = {"drift": None, "drift_version": None}
    if start_background:
        store.start()

    def model_or_503():
        cur = store.current
        if cur is None:
            ERRORS.labels("model_unavailable").inc()
            return None, (jsonify(error="model not loaded", detail=store.last_error), 503)
        if state["drift_version"] != cur.version:
            doc = cur.model.doc
            state["drift"] = DriftMonitor(doc.get("reference", {}), doc.get("drift_features", []), int(os.getenv("DRIFT_WINDOW", "500")))
            state["drift_version"] = cur.version
        return cur, None

    def run_predict(records: list[dict]):
        cur, err = model_or_503()
        if err:
            return None, None, err
        preds = cur.model.predict(records)
        imputed_all = []
        for r in records:
            imputed = [f for f in cur.model.numeric if r.get(f) is None or (isinstance(r.get(f), float) and math.isnan(r[f]))]
            for f in imputed:
                IMPUTED.labels(_feature_group(f)).inc()
            imputed_all.append(imputed)
        for p in preds:
            PRED_VALUE.observe(float(p))
        PREDICTIONS.labels(cur.version).inc(len(preds))
        z = state["drift"].observe(records) if state["drift"] else None
        for f, v in (z or {}).items():
            DRIFT.labels(f).set(v)
        model_ref = {"name": cur.name, "version": cur.version, "run_id": cur.run_id, "alias": cur.alias}
        horizon = int(cur.model.doc.get("meta", {}).get("horizon_days", 42))
        out = [
            {"prediction_tpha": round(float(p), 4), "horizon_days": horizon, "imputed_features": imp, "model": model_ref}
            for p, imp in zip(preds, imputed_all)
        ]
        return out, cur, None

    @app.before_request
    def _start():
        g.t0 = time.perf_counter()
        g.request_id = request.headers.get("X-Request-ID") or uuid.uuid4().hex

    @app.after_request
    def _finish(resp: Response):
        endpoint = request.url_rule.rule if request.url_rule else "unmatched"
        dt = time.perf_counter() - g.t0
        if endpoint != "/metrics":
            LATENCY.labels(endpoint).observe(dt)
            REQS.labels(endpoint, request.method, str(resp.status_code)).inc()
            log.info(
                "request",
                extra={
                    "extra_fields": {
                        "request_id": g.request_id,
                        "method": request.method,
                        "path": request.path,
                        "status": resp.status_code,
                        "latency_ms": round(dt * 1000, 2),
                        **getattr(g, "log_fields", {}),
                    }
                },
            )
        resp.headers["X-Request-ID"] = g.request_id
        return resp

    @app.errorhandler(ValidationError)
    def _invalid(e: ValidationError):
        ERRORS.labels("validation").inc()
        return jsonify(error="invalid request", detail=json.loads(e.json(include_url=False))), 422

    @app.errorhandler(404)
    def _nf(_e):
        return jsonify(error="not found"), 404

    @app.errorhandler(Exception)
    def _err(e: Exception):
        ERRORS.labels("internal").inc()
        log.exception("unhandled error", extra={"extra_fields": {"request_id": getattr(g, "request_id", None)}})
        return jsonify(error="internal error", request_id=getattr(g, "request_id", None)), 500

    class BadBody(Exception):
        pass

    @app.errorhandler(BadBody)
    def _bad_body(_e):
        ERRORS.labels("validation").inc()
        return jsonify(error="invalid request", detail="body must be a JSON object"), 422

    def _body() -> dict:
        body = request.get_json(silent=True)
        if not isinstance(body, dict):
            raise BadBody()
        return body

    def _publish_model_gauges():
        cur = store.current
        MODEL_LOADED.set(1 if cur else 0)
        if cur:
            MODEL_VERSION.set(float(cur.version))
            MODEL_AGE.set(cur.loaded_at)

    @app.get("/health")
    def health():
        return jsonify(status="ok")

    @app.get("/ready")
    def ready():
        cur = store.current
        if cur is None:
            return jsonify(status="not ready", detail=store.last_error), 503
        return jsonify(status="ready", model_version=cur.version)

    @app.get("/model-info")
    def model_info():
        cur, err = model_or_503()
        if err:
            return err
        doc = cur.model.doc
        return jsonify(
            name=cur.name,
            version=cur.version,
            alias=cur.alias,
            run_id=cur.run_id,
            loaded_at=cur.loaded_at,
            meta=doc.get("meta", {}),
            features={"numeric": cur.model.numeric, "categorical": cur.model.categorical},
            drift_features=doc.get("drift_features", []),
        )

    @app.post("/predict")
    def predict():
        obs = Observation.model_validate(_body())
        rec = obs.model_dump(exclude={"field_id"})
        out, cur, err = run_predict([rec])
        if err:
            return err
        g.log_fields = {"field_id": obs.field_id, "prediction": out[0]["prediction_tpha"], "model_version": cur.version}
        return jsonify(out[0])

    @app.post("/predict/batch")
    def predict_batch():
        req = BatchRequest.model_validate(_body())
        recs = [o.model_dump(exclude={"field_id"}) for o in req.items]
        out, cur, err = run_predict(recs)
        if err:
            return err
        g.log_fields = {"batch_size": len(recs), "model_version": cur.version}
        return jsonify(predictions=out, count=len(out))

    @app.get("/metrics")
    def metrics():
        _publish_model_gauges()
        if os.getenv("PROMETHEUS_MULTIPROC_DIR"):
            from prometheus_client import multiprocess

            reg = CollectorRegistry()
            multiprocess.MultiProcessCollector(reg)
            return Response(generate_latest(reg), mimetype=CONTENT_TYPE_LATEST)
        return Response(generate_latest(), mimetype=CONTENT_TYPE_LATEST)

    return app
