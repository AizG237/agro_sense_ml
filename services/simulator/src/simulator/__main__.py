"""CLI: python -m simulator {catalog,replay,loadgen} [...]"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from pathlib import Path

import pandas as pd
from prometheus_client import start_http_server

from agrosense.faults import FAULT_TYPES, FaultConfig


def _years(s: str | None):
    return [int(y) for y in s.replace(",", " ").split()] if s else None


def main(argv=None) -> int:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format='{"ts":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","msg":"%(message)s"}',
        stream=sys.stdout,
    )
    ap = argparse.ArgumentParser(prog="simulator")
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("catalog")
    c.add_argument("--allowed-years", default=os.getenv("ALLOWED_YEARS"))
    r = sub.add_parser("replay")
    r.add_argument("--mode", choices=["backfill", "live"], default=os.getenv("SIM_MODE", "live"))
    r.add_argument("--speed", type=float, default=float(os.getenv("SIM_DAYS_PER_SEC", "1")))
    r.add_argument("--start", default=os.getenv("SIM_START"))
    r.add_argument("--end", default=os.getenv("SIM_END"))
    r.add_argument("--live-days", type=int, default=int(os.getenv("SIM_LIVE_DAYS", "365")))
    r.add_argument("--loop", action=argparse.BooleanOptionalAction, default=os.getenv("SIM_LOOP", "0") == "1")
    r.add_argument("--fault-rate", type=float, default=float(os.getenv("FAULT_RATE", "0.05")))
    r.add_argument("--fault-types", default=os.getenv("FAULT_TYPES", ",".join(FAULT_TYPES)))
    r.add_argument("--seed", type=int, default=int(os.getenv("FAULT_SEED", "42")))
    lg = sub.add_parser("loadgen")
    lg.add_argument("--api", default=os.getenv("API_URL", "http://api:8000"))
    lg.add_argument("--rps", type=float, default=float(os.getenv("LOADGEN_RPS", "5")))
    lg.add_argument("--duration", type=float, default=float(os.getenv("LOADGEN_DURATION", "0")) or None)
    a = ap.parse_args(argv)

    raw_dir = Path(os.getenv("RAW_DIR", "/data/raw"))
    bucket = os.getenv("BUCKET_REFERENCE", "reference")
    if a.cmd == "catalog":
        from simulator.catalog import run

        print(json.dumps(run(raw_dir, bucket, _years(a.allowed_years)), default=str))
        return 0

    start_http_server(int(os.getenv("METRICS_PORT", "8000")))
    if a.cmd == "loadgen":
        from simulator.loadgen import run as loadgen

        print(json.dumps(loadgen(a.api.rstrip("/"), bucket, a.rps, a.duration)))
        return 0

    from agrosense.storage import get_bytes, get_parquet, put_bytes
    from simulator.replay import default_live_range, lap_shift, replay, season_ranges

    catalog = get_parquet(bucket, "catalog.parquet")
    ndvi = get_parquet(bucket, "ndvi_archive.parquet")
    if a.start and a.end:
        ranges = [(pd.Timestamp(a.start), pd.Timestamp(a.end))]
    elif a.mode == "backfill":
        ranges = season_ranges(catalog)
    else:
        ranges = default_live_range(catalog, a.live_days)
    faults = FaultConfig(rate=a.fault_rate, types=tuple(t.strip() for t in a.fault_types.split(",") if t.strip()), seed=a.seed)
    speed = 0.0 if a.mode == "backfill" else a.speed
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
    topics = (os.getenv("TOPIC_SENSORS", "sensors.raw"), os.getenv("TOPIC_NDVI", "satellite.ndvi"))
    looping = a.loop and a.mode == "live" and len(ranges) == 1
    state_key = "live_state.json"

    def last_published() -> pd.Timestamp | None:
        raw = get_bytes(bucket, state_key)
        return pd.Timestamp(json.loads(raw)["last_event_time"]) if raw else None

    def save_progress(ts: pd.Timestamp) -> None:
        put_bytes(json.dumps({"last_event_time": ts.isoformat()}).encode(), bucket, state_key)

    while True:
        shift = lap_shift(*ranges[0], last_published()) if looping else pd.Timedelta(0)
        total = replay(
            raw_dir, bootstrap, ranges, ndvi, faults, speed, *topics, shift=shift, on_progress=save_progress if looping else None
        )
        if not looping:
            break
    print(json.dumps({"mode": a.mode, "ranges": [(str(s), str(e)) for s, e in ranges], **total}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
