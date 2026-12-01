"""AgroSense training job (`make train`).

1. builds the training table at cutoff = harvest - 42 d (gold sensor windows + NDVI + static features);
2. grouped K-fold CV by field (GBT vs. mean baseline) + ablations (no NDVI, no sensors, leaky season aggregates);
3. robustness: RMSE at 0/10/30/50 % injected sensor faults, with / without the QC layer (fold 0 model);
4. fits the final model on all labelled rows, exports it to the portable format and checks parity with Spark;
5. logs everything to MLflow, registers ``agrosense-yield`` and moves the ``champion`` alias if the
   quality gate passes (CV RMSE strictly better than the mean baseline);
6. writes the drift reference + serving feature table to the reference bucket (used by API / loadgen).
"""

from __future__ import annotations

import json
import logging
import os
import sys
import tempfile
import time
from dataclasses import asdict
from pathlib import Path

import mlflow
import numpy as np
import pandas as pd
from mlflow import MlflowClient
from mlflow.models import ModelSignature
from mlflow.types import ColSpec, Schema

import agrosense
from agrosense.features import CATEGORICAL, TARGET, numeric_features
from agrosense.mlflow_model import PortableGBTPyfunc
from agrosense.portable import PortableModel
from agrosense.sparkutil import spark_session
from agrosense.storage import put_bytes, put_parquet
from training import robust
from training.dataset import build_table
from training.model import GBTParams, assign_folds, cross_validate, export_portable, fit, importances, metrics, predict

log = logging.getLogger("training")
MODEL_NAME = os.getenv("MODEL_NAME", "agrosense-yield")
ALIAS = "champion"


def env(k: str, d: str) -> str:
    return os.getenv(k, d)


def data_source(raw_dir: Path) -> str:
    return "fixtures" if (raw_dir / "FIXTURES").exists() or "fixture" in str(raw_dir.resolve()).lower() else "real"


def drift_reference(df: pd.DataFrame, cols: list[str]) -> dict:
    ref = {}
    for c in cols:
        s = df[c].dropna().astype(float)
        if len(s) < 2:
            continue
        ref[c] = {
            "mean": float(s.mean()),
            "std": float(s.std() or 1.0),
            "quantiles": [float(q) for q in s.quantile([0.1, 0.25, 0.5, 0.75, 0.9])],
            "null_rate": float(df[c].isna().mean()),
        }
    return ref


def summarize(folds: pd.DataFrame, prefix: str) -> dict[str, float]:
    out = {}
    for m in ("rmse", "mae", "r2", "baseline_rmse", "baseline_mae", "baseline_r2"):
        out[f"{prefix}{m}"] = float(folds[m].mean())
        out[f"{prefix}{m}_std"] = float(folds[m].std(ddof=0))
    return out


def main() -> int:
    logging.basicConfig(
        level=env("LOG_LEVEL", "INFO"),
        format='{"ts":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","msg":"%(message)s"}',
        stream=sys.stdout,
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)
    t0 = time.time()
    raw_dir = Path(env("RAW_DIR", "/data/raw"))
    buckets = {k: env(f"BUCKET_{k.upper()}", k) for k in ("reference", "silver", "gold")}
    k = int(env("CV_FOLDS", "5"))
    params = GBTParams(
        max_depth=int(env("GBT_MAX_DEPTH", "4")), max_iter=int(env("GBT_MAX_ITER", "80")), step_size=float(env("GBT_STEP_SIZE", "0.08"))
    )
    rates = tuple(float(r) for r in env("ROBUSTNESS_RATES", "0,0.1,0.3,0.5").split(","))

    spark = spark_session("agrosense-training", shuffle_partitions=env("SHUFFLE_PARTITIONS", "4"))
    spark.sparkContext.setLogLevel(env("SPARK_LOG_LEVEL", "WARN"))
    table = build_table(spark, buckets)
    labelled = table[(table["split"] == "train") & table[TARGET].notna()].reset_index(drop=True)
    log.info("table: %d rows (%d labelled, %d fields)", len(table), len(labelled), labelled["field_id"].nunique())
    if len(labelled) < 2 * k:
        raise SystemExit(f"not enough labelled rows ({len(labelled)}) — run `make seed` first")

    feats = numeric_features()
    mlflow.set_experiment(env("MLFLOW_EXPERIMENT", "agrosense-yield"))
    with mlflow.start_run(run_name=f"gbt-{time.strftime('%Y%m%d-%H%M%S')}") as run:
        mlflow.set_tags(
            {
                "data_source": data_source(raw_dir),
                "target": TARGET,
                "crop": "wheat",
                "horizon_days": "42",
                "validation": f"grouped {k}-fold by field_id",
            }
        )
        mlflow.log_params(
            {
                **{f"gbt_{k_}": v for k_, v in asdict(params).items()},
                "n_rows_labelled": len(labelled),
                "n_fields": labelled["field_id"].nunique(),
                "n_features": len(feats) + len(CATEGORICAL),
                "ndvi_yield_coupling": env("NDVI_YIELD_COUPLING", "0.35"),
                "low_coverage_share": round(float(labelled["low_coverage"].mean()), 4),
                "sensor_features_missing_share": round(float(labelled["n_obs_30d"].isna().mean()), 4),
            }
        )
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)

            # ---- 2. main CV + ablations
            folds, oof, fold_models = cross_validate(spark, labelled, feats, params, k)
            mlflow.log_metrics(summarize(folds, "cv_"))
            folds.to_csv(tmp / "cv_folds.csv", index=False)
            labelled.assign(oof_pred=oof, fold=assign_folds(labelled, k))[["sample_id", "field_id", "fold", TARGET, "oof_pred"]].to_csv(
                tmp / "oof_predictions.csv", index=False
            )
            ablations = {
                "no_ndvi": numeric_features(use_ndvi=False),
                "no_sensors": numeric_features(use_sensors=False),
                "static_only": numeric_features(use_sensors=False, use_ndvi=False),
                "with_season_aggregates_leaky": numeric_features(use_season_aggregates=True),
            }
            abl_rows = [{"variant": "main", **summarize(folds, "")}]
            for name, cols in ablations.items():
                cols = [c for c in cols if c in labelled]
                if not cols:
                    continue
                f_abl, _, _ = cross_validate(spark, labelled, cols, params, k)
                s = summarize(f_abl, "")
                abl_rows.append({"variant": name, **s})
                mlflow.log_metrics({f"ablation_{name}_rmse": s["rmse"], f"ablation_{name}_r2": s["r2"]})
            pd.DataFrame(abl_rows).to_csv(tmp / "ablations.csv", index=False)

            # ---- 3. robustness (fold-0 model, fold-0 samples)
            if env("ROBUSTNESS", "1") == "1" and 0 in fold_models:
                hold = labelled[assign_folds(labelled, k) == 0].reset_index(drop=True)
                rob = robust.run(spark, raw_dir, hold, fold_models[0], rates)
                rob.to_csv(tmp / "robustness.csv", index=False)
                for r in rob.itertuples(index=False):
                    mlflow.log_metric(f"robust_rmse_fault{int(round(r.fault_rate * 100)):02d}_{'qc' if r.qc else 'noqc'}", r.rmse)

            # ---- 4. final model + export + parity
            final = fit(spark, labelled, feats, params)
            doc = export_portable(final)
            imp = importances(final)
            imp.to_csv(tmp / "feature_importances.csv", index=False)
            drift_feats = [f for f in imp["feature"] if f in final.numeric][:10]
            doc["reference"] = drift_reference(labelled, final.numeric)
            doc["drift_features"] = drift_feats
            doc["meta"] = {
                "model_name": MODEL_NAME,
                "run_id": run.info.run_id,
                "trained_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "data_source": data_source(raw_dir),
                "horizon_days": 42,
                "cv_rmse": float(folds["rmse"].mean()),
                "baseline_rmse": float(folds["baseline_rmse"].mean()),
                "target": TARGET,
                "unit": "t/ha",
            }
            p_spark = predict(spark, final, labelled)
            portable = PortableModel(doc)
            p_port = portable.predict(labelled.to_dict("records"))
            parity = float(np.max(np.abs(p_spark - p_port)))
            mlflow.log_metrics(
                {
                    "export_parity_max_abs_diff": parity,
                    **{f"train_{m}": v for m, v in metrics(labelled[TARGET].to_numpy(), p_spark).items()},
                }
            )
            log.info("portable export parity max|diff| = %.3g", parity)
            if parity > 1e-6:
                raise SystemExit(f"portable export differs from Spark (max |diff| = {parity})")
            model_path = tmp / "portable_model.json"
            model_path.write_text(json.dumps(doc))
            mlflow.log_artifacts(str(tmp), artifact_path="reports")

            # ---- 5. MLflow model + registry + champion gate
            # explicit signature (mlflow-skinny's infer_signature needs scipy)
            sig = ModelSignature(
                inputs=Schema(
                    [ColSpec("double", c, required=False) for c in portable.numeric] + [ColSpec("string", c) for c in portable.categorical]
                ),
                outputs=Schema([ColSpec("double", "prediction_tpha")]),
            )
            example = labelled[portable.features].head(3)
            mlflow.log_dict(json.loads(example.to_json(orient="records")), "reports/input_example.json")
            info = mlflow.pyfunc.log_model(
                artifact_path="model",
                python_model=PortableGBTPyfunc(),
                artifacts={"portable_model": str(model_path)},
                code_paths=[str(Path(agrosense.__file__).parent)],
                signature=sig,
                pip_requirements=["numpy==1.26.4", "pandas==2.2.3", "mlflow-skinny==2.17.2"],
                registered_model_name=MODEL_NAME,
            )
            client = MlflowClient()
            version = info.registered_model_version
            cv_rmse, base_rmse = float(folds["rmse"].mean()), float(folds["baseline_rmse"].mean())
            gate = cv_rmse < base_rmse
            client.set_model_version_tag(MODEL_NAME, version, "gate_cv_rmse_lt_baseline", str(gate))
            client.set_model_version_tag(MODEL_NAME, version, "data_source", data_source(raw_dir))
            if gate:
                client.set_registered_model_alias(MODEL_NAME, ALIAS, version)
                log.info("registered %s v%s and set @%s (cv_rmse %.3f < baseline %.3f)", MODEL_NAME, version, ALIAS, cv_rmse, base_rmse)
            else:
                log.warning("quality gate failed (cv_rmse %.3f >= baseline %.3f): @%s unchanged", cv_rmse, base_rmse, ALIAS)
            mlflow.log_metric("champion_promoted", float(gate))

        # ---- 6. serving reference tables (drift + load generator)
        serve_cols = ["sample_id", "field_id", "split", "sensor_id", "caf_year", "cutoff_caf", TARGET, *portable.features]
        put_parquet(table[[c for c in serve_cols if c in table]], buckets["reference"], "serving_features.parquet")
        put_bytes(json.dumps(doc["reference"]).encode(), buckets["reference"], "drift_reference.json")
        mlflow.log_metric("duration_seconds", time.time() - t0)
    summary = {"run_id": run.info.run_id, "version": version, "champion": gate, "cv_rmse": cv_rmse, "baseline_rmse": base_rmse}
    print(json.dumps(summary))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
