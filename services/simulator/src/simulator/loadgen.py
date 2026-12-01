"""`simulator loadgen`: realistic traffic on the inference API (used by `make demo`).

Samples real field-seasons from ``reference/serving_features.parquet`` (written by training) and
calls /predict (and /predict/batch every ``LOADGEN_BATCH_EVERY`` calls). ``LOADGEN_DRIFT`` shifts the
drift-monitored features by that many training standard deviations (drift alert demo);
``LOADGEN_INVALID_RATE`` sends malformed requests (422 path).
"""

from __future__ import annotations

import json
import logging
import math
import os
import random
import time
import urllib.error
import urllib.request

import numpy as np
from prometheus_client import Counter, Histogram

from agrosense.storage import get_parquet, s3_client

log = logging.getLogger(__name__)
SENT = Counter("agrosense_loadgen_requests_total", "Requests sent", ["endpoint", "status"])
LAT = Histogram(
    "agrosense_loadgen_latency_seconds", "Client-side latency", ["endpoint"], buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2)
)

STATIC = ("region", "season")


def _clean(v):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return None
    return v.item() if hasattr(v, "item") else v


def _post(url: str, body: dict, timeout: float = 5.0) -> tuple[int, dict | None]:
    req = urllib.request.Request(url, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"}, method="POST")  # noqa: S310
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:  # noqa: S310 (internal URL from config)
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, None
    except (urllib.error.URLError, TimeoutError):
        return 0, None


def _get_json(url: str):
    with urllib.request.urlopen(url, timeout=5) as r:  # noqa: S310
        return json.loads(r.read())


def run(api: str, bucket: str, rps: float, duration_s: float | None = None) -> dict:
    drift = float(os.getenv("LOADGEN_DRIFT", "0"))
    invalid_rate = float(os.getenv("LOADGEN_INVALID_RATE", "0.01"))
    batch_every = int(os.getenv("LOADGEN_BATCH_EVERY", "20"))
    while True:
        try:
            info = _get_json(f"{api}/model-info")
            break
        except Exception as e:  # API not ready / no champion yet
            log.info("waiting for API model: %s", e)
            time.sleep(5)
    feats = info["features"]["numeric"] + list(info["features"]["categorical"])
    table = get_parquet(bucket, "serving_features.parquet")
    rows = [{k: _clean(r.get(k)) for k in feats} | {"field_id": r["field_id"]} for r in table.to_dict("records")]
    ref = json.loads(s3_client().get_object(Bucket=bucket, Key="drift_reference.json")["Body"].read()) if drift else {}
    shift = {f: drift * ref[f]["std"] for f in info.get("drift_features", []) if f in ref}
    log.info("loadgen: %d rows, %.1f rps, drift=%.1f sd on %s", len(rows), rps, drift, list(shift))
    rng = random.Random(7)
    lat: dict[str, list[float]] = {"/predict": [], "/predict/batch": []}
    n, t_end, stats = 0, (time.time() + duration_s) if duration_s else None, {"ok": 0, "err": 0}
    while t_end is None or time.time() < t_end:
        t0 = time.perf_counter()
        n += 1
        if rng.random() < invalid_rate:
            ep, body = "/predict", {"region": "North", "season": "Spring", "soil_ph": 42.0}  # out of range -> 422
        elif n % batch_every == 0:
            ep, body = "/predict/batch", {"items": [_shifted(rng.choice(rows), shift) for _ in range(rng.randint(5, 50))]}
        else:
            ep, body = "/predict", _shifted(rng.choice(rows), shift)
        status, _ = _post(api + ep, body)
        dt = time.perf_counter() - t0
        LAT.labels(ep).observe(dt)
        if status == 200 and len(lat[ep]) < 200_000:
            lat[ep].append(dt)
        SENT.labels(ep, str(status)).inc()
        stats["ok" if status == 200 else "err"] += 1
        time.sleep(max(0.0, 1.0 / rps - (time.perf_counter() - t0)))
    for ep, v in lat.items():
        if v:
            q = np.percentile(np.asarray(v) * 1000, [50, 95, 99])
            stats[ep] = {"n": len(v), "p50_ms": round(q[0], 2), "p95_ms": round(q[1], 2), "p99_ms": round(q[2], 2)}
    return stats


def _shifted(row: dict, shift: dict) -> dict:
    out = dict(row)
    for f, d in shift.items():
        if out.get(f) is not None:
            out[f] = out[f] + d
    return out
