"""Bronze -> silver: stateful per-sensor QC + imputation with ``applyInPandasWithState``.

The per-sensor function wraps :func:`agrosense.quality.process_sensor_batch` (pure pandas,
unit-tested). Its state (last valid values, stuck run length, cross-depth offsets...) is a JSON
string stored in Spark's state store, so it survives restarts through the checkpoint.
"""

from __future__ import annotations

from collections.abc import Iterator

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout
from pyspark.sql.types import IntegerType

from agrosense.caf import MEASURES
from agrosense.quality import SensorState, process_sensor_batch, row_flags, silver_columns

SILVER_DDL = ", ".join(f"{c} {t}" for c, t in silver_columns())
STATE_DDL = "state string"


@pandas_udf(IntegerType())
def raw_flags_udf(*cols: pd.Series) -> pd.Series:
    """Vectorised stateless UDF: OR of missing / out-of-range bits over the 10 raw measures.

    Used at bronze level for a cheap first quality signal (stateful rules happen in silver).
    """
    out = pd.Series(0, index=cols[0].index, dtype="int32")
    for m, s in zip(MEASURES, cols):
        out |= s.map(lambda v, m=m: row_flags(None if pd.isna(v) else float(v), m)).astype("int32")
    return out


def _qc(key: tuple, pdfs: Iterator[pd.DataFrame], state: GroupState) -> Iterator[pd.DataFrame]:
    st = SensorState.from_json(state.get[0]) if state.exists else SensorState()
    pdf = pd.concat(list(pdfs), ignore_index=True)
    out, st = process_sensor_batch(pdf, st)
    state.update((st.to_json(),))
    if not out.empty:
        yield out[[c for c, _ in silver_columns()]]


def to_silver(parsed: DataFrame) -> DataFrame:
    return (
        parsed.select("sensor_id", "event_time", *MEASURES)
        .groupBy("sensor_id")
        .applyInPandasWithState(
            _qc,
            outputStructType=SILVER_DDL,
            stateStructType=STATE_DDL,
            outputMode="append",
            timeoutConf=GroupStateTimeout.NoTimeout,
        )
    )


def observe_quality(silver: DataFrame) -> DataFrame:
    """Attach observable metrics (exported to Prometheus by the query listener)."""
    return silver.observe(
        "silver_quality",
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.when(F.col("n_faults") > 0, 1).otherwise(0)).alias("rows_faulty"),
        F.sum(F.when(F.col("n_missing") > 0, 1).otherwise(0)).alias("rows_missing"),
        F.sum(F.when(F.col("imputed"), 1).otherwise(0)).alias("rows_imputed"),
        F.sum("n_faults").alias("measure_faults"),
        F.sum("n_missing").alias("measure_missing"),
        *[F.sum(F.when((F.col(f"{m}_flag").bitwiseAND(4)) > 0, 1).otherwise(0)).alias(f"stuck_{m}") for m in ("vw_30", "t_30")],
        F.sum(F.when(F.expr(" OR ".join(f"({m}_flag & 4) > 0" for m in MEASURES)), 1).otherwise(0)).alias("rows_stuck"),
        F.sum(F.when(F.expr(" OR ".join(f"({m}_flag & 8) > 0" for m in MEASURES)), 1).otherwise(0)).alias("rows_spike"),
        F.sum(F.when(F.expr(" OR ".join(f"({m}_flag & 2) > 0" for m in MEASURES)), 1).otherwise(0)).alias("rows_out_of_range"),
        F.avg("quality_score").alias("quality_mean"),
    )
