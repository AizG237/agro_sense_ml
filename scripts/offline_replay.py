"""Offline (no Docker) batch replay of the full pipeline on the real archives.

Same library code as the containers, in the same order:

1. ``simulator catalog``        -> catalog.run(): wheat samples, sensor mapping, simulated NDVI
2. simulator replay + streaming -> faulty_silver() = inject_faults() + process_sensor_batch()
   (silver QC + imputation), then cutoff_features(): the gold 7 d / 30 d windows that end
   exactly at each sample's cutoff (batch twin of the streaming gold, same aggregation code)
3. ``training``                 -> training.app.main(), unchanged, with build_table() fed from (2)

Only the transport differs: no Kafka, and an in-process S3 (moto) replaces MinIO. MLflow uses a
local SQLite store. Use it when Docker is not available; the reference path stays
``make up && make seed && make train``.

    python scripts/offline_replay.py --raw-dir data/raw --out .offline
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "services/simulator/src"), str(ROOT / "services/training/src")]

log = logging.getLogger("offline_replay")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-dir", type=Path, default=ROOT / "data/raw")
    ap.add_argument("--out", type=Path, default=ROOT / ".offline")
    ap.add_argument("--fault-rate", type=float, default=float(os.getenv("FAULT_RATE", "0.05")))
    ap.add_argument("--fault-seed", type=int, default=int(os.getenv("FAULT_SEED", "42")))
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level="INFO", format="%(asctime)s %(levelname)s %(name)s %(message)s", stream=sys.stdout)

    # in-process S3 + local MLflow
    from moto.server import ThreadedMotoServer

    server = ThreadedMotoServer(port=0, verbose=False)
    server.start()
    host, port = server.get_host_and_port()
    os.environ.update(
        S3_ENDPOINT_URL=f"http://{host}:{port}",
        AWS_ACCESS_KEY_ID="offline",
        AWS_SECRET_ACCESS_KEY="offline",  # noqa: S106 — dummy key for the in-process moto S3
        AWS_REGION="us-east-1",
        RAW_DIR=str(a.raw_dir),
        MLFLOW_TRACKING_URI=f"sqlite:///{(a.out / 'mlflow.db').resolve()}",
    )
    os.environ.setdefault("MLFLOW_ARTIFACT_ROOT", str((a.out / "mlartifacts").resolve()))

    import mlflow
    import pandas as pd

    from agrosense.faults import FaultConfig
    from agrosense.features import ndvi_features
    from agrosense.mapping import FEATURE_LOOKBACK_DAYS
    from agrosense.robustness import faulty_silver
    from agrosense.spark_gold import cutoff_features
    from agrosense.storage import get_parquet, s3_client
    from simulator.catalog import run as build_catalog
    from training import app, dataset, robust

    s3 = s3_client()
    for b in ("reference", "silver", "gold"):
        s3.create_bucket(Bucket=b)
    exp = "agrosense-yield"
    if mlflow.get_experiment_by_name(exp) is None:
        mlflow.create_experiment(exp, artifact_location=Path(os.environ["MLFLOW_ARTIFACT_ROOT"]).as_uri())

    t0 = time.time()
    summary = build_catalog(a.raw_dir, "reference", None)
    log.info("catalog: %s (%.0fs)", summary, time.time() - t0)

    def build_table(spark, buckets):
        """dataset.build_table with gold/silver computed in batch instead of read from MinIO."""
        samples = get_parquet(buckets["reference"], "samples.parquet")
        catalog = get_parquet(buckets["reference"], "catalog.parquet")
        keep = ["sample_id", "split", dataset.TARGET, *dataset.STATIC_NUMERIC, *dataset.SEASON_AGGREGATES, *dataset.CATEGORICAL]
        t = catalog.drop(columns=["split"], errors="ignore").merge(samples[[c for c in keep if c in samples]], on="sample_id")
        t["cutoff_caf"] = pd.to_datetime(t["cutoff_caf"]).astype("datetime64[ns]")

        t1 = time.time()
        chunks = robust._raw_chunks(a.raw_dir, t)
        cfg = FaultConfig(rate=a.fault_rate, seed=a.fault_seed)
        slices, qstats = [], []
        for (sid, year), q in chunks.items():
            silver = faulty_silver(q, cfg, qc=True)
            qstats.append(
                {
                    "sensor_id": sid,
                    "caf_year": year,
                    "rows": len(silver),
                    "missing_rate": float(silver["n_missing"].sum() / (len(silver) * 10)),
                    "faults": int(silver["n_faults"].sum()),
                    "imputed_rate": float(silver["n_imputed"].sum() / (len(silver) * 10)),
                    "quality_mean": float(silver["quality_score"].mean()),
                }
            )
            for r in t[(t["sensor_id"] == sid) & (t["caf_year"] == year)].itertuples(index=False):
                lo = r.cutoff_caf - pd.Timedelta(days=FEATURE_LOOKBACK_DAYS)
                s = silver[(silver["event_time"] >= lo) & (silver["event_time"] < r.cutoff_caf)]
                slices.append(s.assign(sample_id=r.sample_id, cutoff_caf=r.cutoff_caf))
        pd.DataFrame(qstats).to_csv(a.out / "silver_quality_by_sensor_year.csv", index=False)
        feats = cutoff_features(spark.createDataFrame(pd.concat(slices, ignore_index=True))).toPandas()
        log.info("silver+gold: %d sensor-years, %d samples with features (%.0fs)", len(chunks), len(feats), time.time() - t1)
        t = t.merge(feats, on="sample_id", how="left")

        nd = get_parquet(buckets["reference"], "ndvi_archive.parquet")[["sample_id", "event_time", "ndvi"]]
        nd["event_time"] = pd.to_datetime(nd["event_time"]).astype("datetime64[ns]")
        t = t.merge(ndvi_features(nd, t[["sample_id", "cutoff_caf"]]), on="sample_id", how="left")
        for c in (*dataset.STATIC_NUMERIC, *dataset.SEASON_AGGREGATES):
            if c in t:
                t[c] = pd.to_numeric(t[c], errors="coerce").astype(float)
        for c in dataset.CATEGORICAL:
            t[c] = t[c].astype(str)
        t.to_parquet(a.out / "training_table.parquet", index=False)
        return t

    app.build_table = build_table
    rc = app.main()

    # copy the run's reports next to the outputs for the docs
    client = mlflow.MlflowClient()
    run = client.search_runs([client.get_experiment_by_name(exp).experiment_id], order_by=["start_time DESC"], max_results=1)[0]
    reports = Path(client.download_artifacts(run.info.run_id, "reports", str(a.out)))
    (a.out / "run.json").write_text(
        json.dumps({"run_id": run.info.run_id, "params": run.data.params, "metrics": run.data.metrics, "tags": run.data.tags}, indent=1)
    )
    log.info("reports in %s, total %.0fs", reports, time.time() - t0)
    server.stop()
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
