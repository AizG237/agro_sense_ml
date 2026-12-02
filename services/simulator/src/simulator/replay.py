"""`simulator replay`: publish CAF readings (15 min) and NDVI passes to Kafka/Redpanda.

* ``--mode backfill``: as fast as possible (``make seed``), over the season windows of the catalog;
* ``--mode live``: accelerated real time, ``SIM_DAYS_PER_SEC`` simulated days per wall-clock second.
  With ``SIM_LOOP=1`` (demo) the live range is replayed forever; each lap is shifted forward in event
  time (whole multiples of the range length) and starts after the last published event (persisted in
  ``reference/live_state.json``), so a restarted simulator (``make demo-faults``) never publishes data behind the streaming watermark.
  Shifted event times are later than every training cutoff: they never reach the training set.

Messages are keyed by ``sensor_id`` (sensors.raw) / ``field_id`` (satellite.ndvi) and carry the
``event_time``; event time is what the streaming job windows on, never the arrival time.
"""

from __future__ import annotations

import json
import logging
import math
import time

import pandas as pd
from confluent_kafka import Producer
from prometheus_client import Counter, Gauge

from agrosense.caf import MEASURES
from agrosense.faults import FaultConfig, inject_faults
from agrosense.mapping import FEATURE_LOOKBACK_DAYS
from simulator.datasets import iter_sensor_15min

log = logging.getLogger(__name__)

MSG_SENT = Counter("agrosense_sim_messages_sent_total", "Messages published", ["topic"])
FAULTS = Counter("agrosense_sim_faults_injected_total", "15-min readings altered by an injected fault", ["type"])
REAL_NA = Counter("agrosense_sim_real_missing_values_total", "Measure values missing in the real CAF data")
SIM_TIME = Gauge("agrosense_sim_event_time_seconds", "Event time of the last published reading")
SPEED = Gauge("agrosense_sim_speed_days_per_second", "Replay speed (0 = backfill, as fast as possible)")
FAULT_RATE = Gauge("agrosense_sim_fault_rate", "Configured fault episode probability per sensor-day")


def season_ranges(catalog: pd.DataFrame, margin_days: int = 2) -> list[tuple[pd.Timestamp, pd.Timestamp]]:
    """Per CAF year: [min(cutoff) - lookback, max(cutoff) + margin] — enough to close every window."""
    out = []
    for _, g in catalog.groupby("caf_year"):
        start = g["cutoff_caf"].min().normalize() - pd.Timedelta(days=FEATURE_LOOKBACK_DAYS + 2)
        start = min(start, g["sowing_caf"].min().normalize())
        out.append((start, g["cutoff_caf"].max().normalize() + pd.Timedelta(days=margin_days)))
    out.sort()
    merged: list[list[pd.Timestamp]] = []
    for s, e in out:
        if merged and s <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], e)
        else:
            merged.append([s, e])
    return [(s, e) for s, e in merged]


def _producer(bootstrap: str) -> Producer:
    return Producer(
        {
            "bootstrap.servers": bootstrap,
            "linger.ms": 50,
            "batch.num.messages": 10000,
            "compression.type": "lz4",
            "queue.buffering.max.messages": 500000,
            "acks": "all",
            "enable.idempotence": True,
        }
    )


def _produce(p: Producer, topic: str, key: str, value: dict) -> None:
    while True:
        try:
            p.produce(topic, key=key.encode(), value=json.dumps(value, allow_nan=False).encode())
            break
        except BufferError:
            p.poll(0.1)
    MSG_SENT.labels(topic).inc()


def _clean(v: float):
    return None if (v is None or (isinstance(v, float) and math.isnan(v))) else round(float(v), 4)


def load_range(raw_dir, start, end, fault_cfg: FaultConfig) -> pd.DataFrame:
    frames = []
    for _sid, q in iter_sensor_15min(raw_dir, start, end):
        REAL_NA.inc(int(q[list(MEASURES)].isna().sum().sum()))
        faulty, labels = inject_faults(q, fault_cfg)
        for kind, n in labels[labels != ""].value_counts().items():
            FAULTS.labels(kind).inc(int(n))
        frames.append(faulty.assign(injected_fault=labels.replace("", None)))
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True).sort_values(["event_time", "sensor_id"], kind="stable")


def replay(
    raw_dir,
    bootstrap: str,
    ranges: list[tuple[pd.Timestamp, pd.Timestamp]],
    ndvi: pd.DataFrame,
    fault_cfg: FaultConfig,
    speed_days_per_sec: float = 0.0,
    topic_sensors: str = "sensors.raw",
    topic_ndvi: str = "satellite.ndvi",
    shift: pd.Timedelta = pd.Timedelta(0),
    on_progress=None,
) -> dict:
    p = _producer(bootstrap)
    SPEED.set(speed_days_per_sec)
    FAULT_RATE.set(fault_cfg.rate)
    total = {"sensors": 0, "ndvi": 0}
    step_wall = (1.0 / (96 * speed_days_per_sec)) if speed_days_per_sec > 0 else 0.0
    for start, end in ranges:
        log.info("replaying %s -> %s (shift=%s, speed=%s d/s, fault_rate=%s)", start, end, shift, speed_days_per_sec, fault_cfg.rate)
        data = load_range(raw_dir, start, end, fault_cfg)
        nd = ndvi[(ndvi["event_time"] >= start) & (ndvi["event_time"] < end)].sort_values("event_time")
        nd_rows = nd.to_dict("records")
        j = 0
        if data.empty:
            continue
        cols = ["sensor_id", "event_time", *MEASURES, "injected_fault"]
        t_next = time.monotonic()
        for ts, g in data[cols].groupby("event_time", sort=True):
            while j < len(nd_rows) and nd_rows[j]["event_time"] <= ts:
                r = nd_rows[j]
                _produce(
                    p,
                    topic_ndvi,
                    r["field_id"],
                    {
                        "field_id": r["field_id"],
                        "sample_id": r["sample_id"],
                        "event_time": (r["event_time"] + shift).isoformat(),
                        "ndvi": _clean(r["ndvi"]),
                        "cloud": bool(r["cloud"]),
                    },
                )
                total["ndvi"] += 1
                j += 1
            ts = ts + shift
            iso = ts.isoformat()
            for rec in g.itertuples(index=False):
                msg = {"sensor_id": rec[0], "event_time": iso}
                msg.update({m: _clean(v) for m, v in zip(MEASURES, rec[2:12])})
                msg["injected_fault"] = rec[12]
                _produce(p, topic_sensors, rec[0], msg)
            total["sensors"] += len(g)
            SIM_TIME.set(ts.timestamp())
            p.poll(0)
            if on_progress and ts.hour == 0 and ts.minute == 0:  # once per simulated day
                on_progress(ts)
            if step_wall:
                t_next += step_wall
                delay = t_next - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                elif delay < -5:  # we fell behind: do not try to catch up in a burst
                    t_next = time.monotonic()
        p.flush(60)
        log.info("range done: %s", total)
    p.flush(120)
    return total


def default_live_range(catalog: pd.DataFrame, days: int) -> list[tuple[pd.Timestamp, pd.Timestamp]]:
    """Live demo: continue right after the last seeded window, so the watermark keeps moving forward."""
    last_end = season_ranges(catalog)[-1][1]
    return [(last_end, last_end + pd.Timedelta(days=days))]


def lap_shift(start: pd.Timestamp, end: pd.Timestamp, last: pd.Timestamp | None) -> pd.Timedelta:
    """Smallest shift k * (end - start), k >= 0, such that the shifted lap starts after ``last``."""
    if last is None or last < start:
        return pd.Timedelta(0)
    length = end - start
    return length * (math.floor((last - start) / length) + 1)
