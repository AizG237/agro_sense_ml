"""Loads ``models:/<name>@champion`` from MLflow and hot-swaps it when the alias moves."""

from __future__ import annotations

import logging
import os
import threading
import time
from dataclasses import dataclass

import mlflow.pyfunc
from mlflow import MlflowClient

from agrosense.portable import PortableModel

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Loaded:
    model: PortableModel
    name: str
    version: str
    run_id: str
    alias: str
    loaded_at: float


class ModelStore:
    def __init__(self, name: str, alias: str = "champion", poll_seconds: float = 30.0):
        self.name, self.alias, self.poll_seconds = name, alias, poll_seconds
        self._current: Loaded | None = None
        self._lock = threading.Lock()
        self.last_error: str | None = None

    @property
    def current(self) -> Loaded | None:
        return self._current

    def refresh(self) -> bool:
        """Load the alias target if it changed. Returns True when a new version was loaded."""
        try:
            mv = MlflowClient().get_model_version_by_alias(self.name, self.alias)
            if self._current and self._current.version == str(mv.version):
                return False
            pyfunc = mlflow.pyfunc.load_model(f"models:/{self.name}/{mv.version}")
            model = pyfunc.unwrap_python_model().model
            with self._lock:
                self._current = Loaded(model, self.name, str(mv.version), mv.run_id, self.alias, time.time())
            self.last_error = None
            log.info("loaded model %s v%s (run %s)", self.name, mv.version, mv.run_id)
            return True
        except Exception as e:  # registry down / no champion yet: keep serving the previous model
            self.last_error = f"{type(e).__name__}: {e}"[:300]
            log.warning("model refresh failed: %s", self.last_error)
            return False

    def start(self) -> None:
        def loop():
            while True:
                self.refresh()
                time.sleep(self.poll_seconds if self._current else min(self.poll_seconds, 10))

        threading.Thread(target=loop, name="model-refresh", daemon=True).start()


def from_env() -> ModelStore:
    return ModelStore(
        os.getenv("MODEL_NAME", "agrosense-yield"), os.getenv("MODEL_ALIAS", "champion"), float(os.getenv("MODEL_POLL_SECONDS", "30"))
    )
