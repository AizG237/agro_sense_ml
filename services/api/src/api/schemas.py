"""Request/response schemas (pydantic v2). Unknown fields are rejected (422)."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field, create_model

from agrosense.features import NDVI_FEATURES, sensor_feature_cols


class _Static(BaseModel):
    model_config = ConfigDict(extra="forbid")

    field_id: str | None = Field(None, max_length=64, description="Informative only (logs)")
    region: str = Field(..., min_length=1, max_length=32)
    season: str = Field(..., min_length=1, max_length=32)
    soil_ph: float | None = Field(None, ge=0, le=14)
    soil_moisture: float | None = Field(None, ge=0, le=100)
    fertilizer_amount: float | None = Field(None, ge=0, le=2000)
    pesticide_usage: float | None = Field(None, ge=0, le=500)
    nitrogen_content: float | None = Field(None, ge=0, le=1000)
    phosphorus_content: float | None = Field(None, ge=0, le=1000)
    potassium_content: float | None = Field(None, ge=0, le=2000)
    irrigation_frequency: float | None = Field(None, ge=0, le=100)


# Sensor (gold 7 d / 30 d windows at the cutoff) and NDVI features: optional floats, imputed if absent.
Observation = create_model(
    "Observation",
    __base__=_Static,
    **{c: (float | None, Field(None)) for c in [*sensor_feature_cols(), *NDVI_FEATURES]},
)


class BatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    items: list[Observation] = Field(..., min_length=1, max_length=1000)  # type: ignore[valid-type]


class ModelRef(BaseModel):
    name: str
    version: str
    run_id: str
    alias: str


class Prediction(BaseModel):
    prediction_tpha: float
    horizon_days: int
    imputed_features: list[str]
    model: ModelRef
