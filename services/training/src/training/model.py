"""Spark ML pipeline (Imputer -> StringIndexer -> VectorAssembler -> GBTRegressor), grouped CV, export."""

from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np
import pandas as pd
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import Imputer, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import SparkSession

from agrosense.features import CATEGORICAL, GROUP, TARGET
from agrosense.mapping import stable_hash
from agrosense.portable import FORMAT


@dataclass(frozen=True)
class GBTParams:
    max_depth: int = 4
    max_iter: int = 80
    step_size: float = 0.08
    subsampling_rate: float = 0.8
    min_instances_per_node: int = 5
    seed: int = 42


@dataclass
class FitResult:
    model: PipelineModel
    numeric: list[str]
    categorical: list[str] = field(default_factory=lambda: list(CATEGORICAL))


def metrics(y: np.ndarray, p: np.ndarray) -> dict[str, float]:
    err = p - y
    ss_tot = float(((y - y.mean()) ** 2).sum()) or 1.0
    return {
        "rmse": float(np.sqrt((err**2).mean())),
        "mae": float(np.abs(err).mean()),
        "r2": 1.0 - float((err**2).sum()) / ss_tot,
    }


def assign_folds(df: pd.DataFrame, k: int) -> pd.Series:
    """Grouped folds: every season of a field lands in the same fold (no field leakage)."""
    return df[GROUP].map(lambda g: stable_hash(f"fold|{g}") % k)


def _to_spark(spark: SparkSession, df: pd.DataFrame, numeric: list[str], categorical: list[str], extra=()):
    cols = [*numeric, *categorical, *extra] + ([TARGET] if TARGET in df else [])
    pdf = df[cols].copy()
    for c in numeric + ([TARGET] if TARGET in df else []):
        pdf[c] = pdf[c].astype(float)
    return spark.createDataFrame(pdf)


def fit(spark: SparkSession, train: pd.DataFrame, numeric: list[str], params: GBTParams, categorical=CATEGORICAL) -> FitResult:
    numeric = [c for c in numeric if train[c].notna().any()]  # Imputer cannot learn an all-null column
    categorical = list(categorical)
    stages = [
        Imputer(inputCols=numeric, outputCols=[f"{c}__imp" for c in numeric], strategy="median"),
        StringIndexer(
            inputCols=categorical,
            outputCols=[f"{c}__idx" for c in categorical],
            handleInvalid="keep",
            stringOrderType="alphabetAsc",
        ),
        VectorAssembler(inputCols=[f"{c}__imp" for c in numeric] + [f"{c}__idx" for c in categorical], outputCol="features"),
        GBTRegressor(
            labelCol=TARGET,
            featuresCol="features",
            maxDepth=params.max_depth,
            maxIter=params.max_iter,
            stepSize=params.step_size,
            subsamplingRate=params.subsampling_rate,
            minInstancesPerNode=params.min_instances_per_node,
            maxBins=64,
            seed=params.seed,
        ),
    ]
    model = Pipeline(stages=stages).fit(_to_spark(spark, train, numeric, categorical))
    return FitResult(model, numeric, categorical)


def predict(spark: SparkSession, fr: FitResult, df: pd.DataFrame) -> np.ndarray:
    d = df.assign(**{c: df[c] if c in df else np.nan for c in fr.numeric}, _row=np.arange(len(df)))
    out = fr.model.transform(_to_spark(spark, d, fr.numeric, fr.categorical, extra=("_row",))).select("_row", "prediction").toPandas()
    return out.sort_values("_row")["prediction"].to_numpy()


def cross_validate(spark, df: pd.DataFrame, numeric: list[str], params: GBTParams, k: int):
    """Grouped K-fold. Returns (per-fold metrics frame, out-of-fold predictions, fitted fold models)."""
    folds = assign_folds(df, k)
    rows, oof, models = [], np.full(len(df), np.nan), {}
    for f in range(k):
        tr, te = df[folds != f], df[folds == f]
        if te.empty or tr.empty:
            continue
        fr = fit(spark, tr, numeric, params)
        p = predict(spark, fr, te)
        oof[(folds == f).to_numpy()] = p
        base = np.full(len(te), tr[TARGET].mean())
        y = te[TARGET].to_numpy()
        rows.append(
            {"fold": f, "n_train": len(tr), "n_test": len(te), **metrics(y, p), **{f"baseline_{m}": v for m, v in metrics(y, base).items()}}
        )
        models[f] = fr
    return pd.DataFrame(rows), oof, models


# ------------------------------------------------------------------ export to the portable JSON format
def _export_tree(jtree) -> dict:
    feat, thr, left, right, val, cats = [], [], [], [], [], []
    max_depth = 0

    def walk(node, depth: int) -> int:
        nonlocal max_depth
        max_depth = max(max_depth, depth)
        i = len(feat)
        feat.append(-1)
        thr.append(0.0)
        left.append(-1)
        right.append(-1)
        val.append(float(node.prediction()))
        cats.append(None)
        if node.getClass().getSimpleName() == "InternalNode":
            split = node.split()
            feat[i] = int(split.featureIndex())
            if split.getClass().getSimpleName() == "ContinuousSplit":
                thr[i] = float(split.threshold())
            else:
                cats[i] = sorted(int(c) for c in split.leftCategories())
            left[i] = walk(node.leftChild(), depth + 1)
            right[i] = walk(node.rightChild(), depth + 1)
        return i

    walk(jtree.rootNode(), 0)
    return {"feature": feat, "threshold": thr, "left": left, "right": right, "value": val, "cats": cats, "depth": max_depth}


def export_portable(fr: FitResult) -> dict:
    imp_model, idx_model, asm, gbt = fr.model.stages
    surrogate = imp_model.surrogateDF.toPandas().iloc[0].to_dict()
    labels = idx_model.labelsArray
    return {
        "format": FORMAT,
        "numeric": fr.numeric,
        "categorical": {c: list(labels[i]) for i, c in enumerate(fr.categorical)},
        "imputer": {c: float(surrogate[c]) for c in fr.numeric},
        "assembler": [c.removesuffix("__imp").removesuffix("__idx") for c in asm.getInputCols()],
        "weights": [float(w) for w in gbt.treeWeights],
        "trees": [_export_tree(t) for t in gbt._java_obj.trees()],
    }


def importances(fr: FitResult) -> pd.DataFrame:
    asm, gbt = fr.model.stages[2], fr.model.stages[3]
    names = [c.removesuffix("__imp").removesuffix("__idx") for c in asm.getInputCols()]
    imp = gbt.featureImportances.toArray()
    return pd.DataFrame({"feature": names, "importance": imp}).sort_values("importance", ascending=False)
