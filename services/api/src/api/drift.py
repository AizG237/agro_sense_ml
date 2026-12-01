"""Lightweight online drift monitor: rolling mean of recent inputs vs. training reference, in reference std units."""

from __future__ import annotations

import math
import threading
from collections import deque


class DriftMonitor:
    def __init__(self, reference: dict, features: list[str], window: int = 500, every: int = 25):
        self.ref = {f: reference[f] for f in features if f in reference}
        self.buf = {f: deque(maxlen=window) for f in self.ref}
        self.every, self.n = every, 0
        self._lock = threading.Lock()

    def observe(self, records: list[dict]) -> dict[str, float] | None:
        """Add records; every ``every`` observations return {feature: |z|} (else None)."""
        with self._lock:
            for r in records:
                for f, b in self.buf.items():
                    v = r.get(f)
                    if v is not None and not (isinstance(v, float) and math.isnan(v)):
                        b.append(float(v))
            self.n += len(records)
            if self.n < self.every:
                return None
            self.n = 0
            out = {}
            for f, b in self.buf.items():
                if len(b) >= 20:
                    ref = self.ref[f]
                    out[f] = abs(sum(b) / len(b) - ref["mean"]) / (ref["std"] or 1.0)
            return out
