"""MLflow pyfunc flavour wrapping :class:`agrosense.portable.PortableModel` (registered as ``agrosense-yield``)."""

from __future__ import annotations

import json

import mlflow.pyfunc
import pandas as pd

from agrosense.portable import PortableModel


class PortableGBTPyfunc(mlflow.pyfunc.PythonModel):
    def load_context(self, context):
        with open(context.artifacts["portable_model"], encoding="utf-8") as f:
            self.doc = json.load(f)
        self.model = PortableModel(self.doc)

    def predict(self, context, model_input: pd.DataFrame, params=None):
        records = model_input.astype(object).where(model_input.notna(), None).to_dict("records")
        return self.model.predict(records)
