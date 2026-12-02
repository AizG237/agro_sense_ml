"""Query every panel of the provisioned dashboards against Prometheus and report the empty ones.

Usage: python3 scripts/check_dashboards.py [--prom http://localhost:9090]   (exit 1 if a panel is empty)
"""

from __future__ import annotations

import argparse
import json
import urllib.parse
import urllib.request
from pathlib import Path

DASH = Path(__file__).resolve().parents[1] / "infra/observability/grafana/dashboards"


def query(prom: str, expr: str) -> int:
    expr = expr.replace("$__range", "15m")
    url = f"{prom}/api/v1/query?" + urllib.parse.urlencode({"query": expr})
    with urllib.request.urlopen(url, timeout=10) as r:  # noqa: S310 (local Prometheus)
        return len(json.load(r)["data"]["result"])


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--prom", default="http://localhost:9090")
    args = ap.parse_args()
    empty = 0
    for f in sorted(DASH.glob("*.json")):
        d = json.loads(f.read_text())
        print(f"# {d['title']}")
        for p in d["panels"]:
            if p["type"] == "row":
                continue
            n = [query(args.prom, t["expr"]) for t in p["targets"]]
            ok = all(n)
            empty += not ok
            print(f"  {'OK ' if ok else 'EMPTY'} {p['title']:<55} series={n}")
    print(f"empty panels: {empty}")
    return 1 if empty else 0


if __name__ == "__main__":
    raise SystemExit(main())
