"""StreamingQueryListener -> Prometheus (served by the driver on :9108)."""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime

from prometheus_client import Counter, Gauge, Histogram
from pyspark.sql.streaming import StreamingQueryListener

log = logging.getLogger(__name__)
L = ["query"]
INPUT_ROWS = Counter("agrosense_stream_input_rows_total", "Rows read by the query", L)
INPUT_RPS = Gauge("agrosense_stream_input_rows_per_second", "Input rate of the last micro-batch", L)
PROC_RPS = Gauge("agrosense_stream_processed_rows_per_second", "Processing rate of the last micro-batch", L)
BATCH_DURATION = Histogram(
    "agrosense_stream_batch_duration_seconds", "Micro-batch duration", L, buckets=(0.5, 1, 2, 5, 10, 20, 30, 60, 120, 300)
)
LAST_BATCH_SECONDS = Gauge("agrosense_stream_last_batch_duration_seconds", "Duration of the last micro-batch", L)
LAST_PROGRESS = Gauge("agrosense_stream_last_progress_timestamp_seconds", "Wall-clock time of the last progress event", L)
BATCH_ID = Gauge("agrosense_stream_batch_id", "Last micro-batch id", L)
MAX_EVENT_TIME = Gauge("agrosense_stream_max_event_time_seconds", "Max event time seen in the last micro-batch", L)
WATERMARK = Gauge("agrosense_stream_watermark_seconds", "Current event-time watermark", L)
EVENT_LAG = Gauge("agrosense_stream_event_time_lag_seconds", "max(event_time) - watermark (event-time lateness budget used)", L)
OFFSETS_BEHIND = Gauge("agrosense_stream_kafka_offsets_behind_latest", "Kafka consumer lag (max over partitions)", L)
STATE_ROWS = Gauge("agrosense_stream_state_rows", "Rows in the state store", L)
ACTIVE = Gauge("agrosense_stream_query_active", "1 if the query is running", L)
QUALITY_ROWS = Counter("agrosense_quality_rows_total", "Silver rows by quality class", ["kind"])
QUALITY_MEAN = Gauge("agrosense_quality_score_mean", "Mean quality score of the last silver micro-batch")
FAULTY_RATIO = Gauge(
    "agrosense_quality_faulty_ratio", "Share of silver rows with >=1 faulty measure (stuck/spike/out-of-range), last batch"
)
MISSING_RATIO = Gauge("agrosense_quality_missing_ratio", "Share of silver rows with >=1 missing measure, last batch")


def _ts(s: str | None) -> float | None:
    if not s:
        return None
    return datetime.strptime(s.replace("Z", "+0000"), "%Y-%m-%dT%H:%M:%S.%f%z").timestamp()


class PrometheusListener(StreamingQueryListener):
    def onQueryStarted(self, event):
        log.info("query started: %s", event.name)

    def onQueryIdle(self, event):  # Spark >= 3.5
        pass

    def onQueryTerminated(self, event):
        log.error("query terminated: %s exception=%s", event.id, event.exception)

    def onQueryProgress(self, event):
        try:
            self._handle(json.loads(event.progress.json))
        except Exception:  # never kill the query because of metrics
            log.exception("metrics listener failure")

    def _handle(self, p: dict) -> None:
        q = p.get("name") or p.get("id")
        n = p.get("numInputRows", 0) or 0
        INPUT_ROWS.labels(q).inc(n)
        INPUT_RPS.labels(q).set(p.get("inputRowsPerSecond") or 0)
        PROC_RPS.labels(q).set(p.get("processedRowsPerSecond") or 0)
        dur = (p.get("durationMs") or {}).get("triggerExecution", 0) / 1000
        BATCH_DURATION.labels(q).observe(dur)
        LAST_BATCH_SECONDS.labels(q).set(dur)
        LAST_PROGRESS.labels(q).set(time.time())
        BATCH_ID.labels(q).set(p.get("batchId", 0))
        et = p.get("eventTime") or {}
        mx, wm = _ts(et.get("max")), _ts(et.get("watermark"))
        if mx:
            MAX_EVENT_TIME.labels(q).set(mx)
        if wm:
            WATERMARK.labels(q).set(wm)
        if mx and wm:
            EVENT_LAG.labels(q).set(max(0.0, mx - wm))
        behind = [
            float(s["metrics"]["maxOffsetsBehindLatest"])
            for s in p.get("sources", [])
            if (s.get("metrics") or {}).get("maxOffsetsBehindLatest")
        ]
        if behind:
            OFFSETS_BEHIND.labels(q).set(max(behind))
        STATE_ROWS.labels(q).set(sum(o.get("numRowsTotal", 0) for o in p.get("stateOperators", [])))
        obs = (p.get("observedMetrics") or {}).get("silver_quality")
        if obs and obs.get("rows"):
            rows = float(obs["rows"])
            for k in ("rows_faulty", "rows_missing", "rows_imputed", "rows_stuck", "rows_spike", "rows_out_of_range"):
                QUALITY_ROWS.labels(k.removeprefix("rows_")).inc(float(obs.get(k) or 0))
            QUALITY_ROWS.labels("all").inc(rows)
            FAULTY_RATIO.set(float(obs.get("rows_faulty") or 0) / rows)
            MISSING_RATIO.set(float(obs.get("rows_missing") or 0) / rows)
            if obs.get("quality_mean") is not None:
                QUALITY_MEAN.set(float(obs["quality_mean"]))
