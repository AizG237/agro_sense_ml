"""Portable (numpy-only) evaluator of the trained Spark ML pipeline: Imputer -> StringIndexer -> GBT.

The training job exports the fitted Spark pipeline to a JSON document (imputer surrogates, indexer
labels, every tree node) and checks that this evaluator reproduces Spark's predictions on the
validation set (max |diff| logged in MLflow). The API therefore serves the *same* model without a
JVM, with sub-millisecond latency.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from typing import Any

import numpy as np

FORMAT = "agrosense-portable-gbt/1"


@dataclass
class _Tree:
    feature: np.ndarray
    threshold: np.ndarray
    left: np.ndarray
    right: np.ndarray
    value: np.ndarray
    is_cat: np.ndarray
    cat_left: np.ndarray  # (n_nodes, max_card) bool
    depth: int


def _tree(d: dict, max_card: int) -> _Tree:
    n = len(d["feature"])
    cat_left = np.zeros((n, max(max_card, 1)), dtype=bool)
    is_cat = np.zeros(n, dtype=bool)
    for i, cats in enumerate(d.get("cats") or [None] * n):
        if cats is not None:
            is_cat[i] = True
            cat_left[i, [int(c) for c in cats if int(c) < cat_left.shape[1]]] = True
    return _Tree(
        np.asarray(d["feature"], dtype=np.int64),
        np.asarray(d["threshold"], dtype=float),
        np.asarray(d["left"], dtype=np.int64),
        np.asarray(d["right"], dtype=np.int64),
        np.asarray(d["value"], dtype=float),
        is_cat,
        cat_left,
        int(d["depth"]),
    )


class PortableModel:
    def __init__(self, doc: dict[str, Any]):
        if doc.get("format") != FORMAT:
            raise ValueError(f"unsupported model format {doc.get('format')!r}")
        self.doc = doc
        self.numeric: list[str] = list(doc["numeric"])
        self.categorical: dict[str, list[str]] = {k: list(v) for k, v in doc["categorical"].items()}
        self.imputer: dict[str, float] = {k: float(v) for k, v in doc["imputer"].items()}
        self.assembler: list[str] = list(doc["assembler"])
        self.weights = np.asarray(doc["weights"], dtype=float)
        max_card = max([len(v) + 1 for v in self.categorical.values()] + [1])
        self.trees = [_tree(t, max_card) for t in doc["trees"]]
        self._cat_index = {k: {lab: i for i, lab in enumerate(v)} for k, v in self.categorical.items()}

    @classmethod
    def from_json(cls, s: str | bytes) -> PortableModel:
        return cls(json.loads(s))

    @property
    def features(self) -> list[str]:
        return self.numeric + list(self.categorical)

    def matrix(self, records: list[dict[str, Any]]) -> np.ndarray:
        """Feature matrix in assembler order (imputation + label indexing, unseen label -> extra bucket)."""
        cols = []
        for name in self.assembler:
            if name in self._cat_index:
                idx, unseen = self._cat_index[name], len(self.categorical[name])
                cols.append(np.array([idx.get(str(r.get(name)), unseen) for r in records], dtype=float))
            else:
                fill = self.imputer[name]
                vals = []
                for r in records:
                    v = r.get(name)
                    v = float("nan") if v is None else float(v)
                    vals.append(fill if math.isnan(v) else v)
                cols.append(np.asarray(vals, dtype=float))
        return np.column_stack(cols) if cols else np.zeros((len(records), 0))

    def predict_matrix(self, x: np.ndarray) -> np.ndarray:
        n = x.shape[0]
        rows = np.arange(n)
        pred = np.zeros(n)
        for w, t in zip(self.weights, self.trees):
            node = np.zeros(n, dtype=np.int64)
            for _ in range(t.depth + 1):
                internal = t.left[node] >= 0
                if not internal.any():
                    break
                f = t.feature[node]
                xv = x[rows, np.clip(f, 0, None)]
                go_cont = xv <= t.threshold[node]
                ci = np.clip(xv.astype(np.int64), 0, t.cat_left.shape[1] - 1)
                go_cat = t.cat_left[node, ci]
                go_left = np.where(t.is_cat[node], go_cat, go_cont)
                nxt = np.where(go_left, t.left[node], t.right[node])
                node = np.where(internal, nxt, node)
            pred += w * t.value[node]
        return pred

    def predict(self, records: list[dict[str, Any]]) -> np.ndarray:
        return self.predict_matrix(self.matrix(records))
