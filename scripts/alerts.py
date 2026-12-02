"""List alerts currently held by Alertmanager (`make alerts`). Standard library only."""

import json
import sys
import urllib.request

url = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:9093"
if not url.startswith(("http://", "https://")):
    sys.exit(f"not an http(s) URL: {url}")
with urllib.request.urlopen(f"{url}/api/v2/alerts", timeout=5) as r:  # noqa: S310 (scheme checked above)
    alerts = json.load(r)
for a in sorted(alerts, key=lambda a: a["startsAt"]):
    lb = a["labels"]
    print(f"{lb['alertname']:<26} {lb.get('severity', ''):<9} {a['status']['state']:<11} since {a['startsAt'][:19]}Z")
print(f"{len(alerts)} alert(s)")
