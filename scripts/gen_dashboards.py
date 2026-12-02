"""Generate the 4 provisioned Grafana dashboards (infra/observability/grafana/dashboards/*.json).

Dashboards are code: edit this file, run `python3 scripts/gen_dashboards.py`, commit both.
CI checks the committed JSON is up to date (`--check`).
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "infra/observability/grafana/dashboards"
DS = {"type": "prometheus", "uid": "prometheus"}


class Board:
    def __init__(self, uid: str, title: str, description: str, tags: list[str]):
        self.uid, self.title, self.description, self.tags = uid, title, description, tags
        self.panels: list[dict] = []
        self.y = 0
        self.x = 0
        self.row_h = 0
        self.links: list[dict] = []

    def _place(self, w: int, h: int) -> dict:
        if self.x + w > 24:
            self.x, self.y, self.row_h = 0, self.y + self.row_h, 0
        pos = {"x": self.x, "y": self.y, "w": w, "h": h}
        self.x += w
        self.row_h = max(self.row_h, h)
        return pos

    def row(self, title: str) -> None:
        if self.x:
            self.x, self.y, self.row_h = 0, self.y + self.row_h, 0
        self.panels.append(
            {"type": "row", "title": title, "collapsed": False, "gridPos": {"x": 0, "y": self.y, "w": 24, "h": 1}, "panels": []}
        )
        self.y += 1

    def add(self, kind: str, title: str, targets: list[tuple[str, str]], w: int = 8, h: int = 7, unit: str = "short", **opts) -> None:
        instant = kind in ("stat", "gauge", "bargauge")
        p = {
            "type": kind,
            "title": title,
            "description": opts.pop("description", ""),
            "datasource": DS,
            "gridPos": self._place(w, h),
            "targets": [
                {"refId": chr(65 + i), "datasource": DS, "expr": e, "legendFormat": lg, "instant": instant, "range": not instant}
                for i, (e, lg) in enumerate(targets)
            ],
            "fieldConfig": {"defaults": {"unit": unit, **opts.pop("defaults", {})}, "overrides": opts.pop("overrides", [])},
            "options": opts.pop("options", {}),
        }
        if kind == "timeseries":
            p["fieldConfig"]["defaults"].setdefault("custom", {"lineWidth": 1, "fillOpacity": 10, "showPoints": "never"})
            p["options"] = {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}, **p["options"]}
        if kind == "stat":
            p["options"] = {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "background", "graphMode": "none", **p["options"]}
        p.update(opts)
        self.panels.append(p)

    def json(self) -> dict:
        for i, p in enumerate(self.panels, 1):
            p["id"] = i
        return {
            "uid": self.uid,
            "title": self.title,
            "description": self.description,
            "tags": ["agrosense", *self.tags],
            "timezone": "browser",
            "schemaVersion": 39,
            "version": 1,
            "editable": False,
            "graphTooltip": 1,
            "refresh": "10s",
            "time": {"from": "now-30m", "to": "now"},
            "templating": {"list": []},
            "annotations": {
                "list": [
                    {
                        "name": "Alerts",
                        "datasource": DS,
                        "enable": True,
                        "iconColor": "red",
                        "expr": 'ALERTS{alertstate="firing"}',
                        "titleFormat": "{{alertname}}",
                        "textFormat": "{{summary}}",
                        "step": "30s",
                    }
                ]
            },
            "links": [{"title": "AgroSense", "type": "dashboards", "tags": ["agrosense"], "asDropdown": True}],
            "panels": self.panels,
        }


def th(*steps: tuple[float | None, str]) -> dict:
    return {"thresholds": {"mode": "absolute", "steps": [{"value": v, "color": c} for v, c in steps]}}


UP_MAP = {"mappings": [{"type": "value", "options": {"0": {"text": "DOWN"}, "1": {"text": "UP"}}}], **th((None, "red"), (1, "green"))}


def pipeline() -> Board:
    b = Board(
        "agrosense-pipeline", "AgroSense — Pipeline", "Simulator → Redpanda → Spark Structured Streaming → bronze/silver/gold", ["pipeline"]
    )
    b.row("Santé")
    b.add("stat", "Streaming", [('max(up{job="streaming"})', "")], w=4, h=4, defaults=UP_MAP)
    b.add("stat", "Redpanda", [('max(up{job="redpanda"})', "")], w=4, h=4, defaults=UP_MAP)
    b.add("stat", "MinIO", [('max(up{job="minio"})', "")], w=4, h=4, defaults=UP_MAP)
    b.add("stat", "Simulateur", [('max(up{job="simulator"})', "")], w=4, h=4, defaults=UP_MAP, description="Absent hors `make demo`")
    b.add(
        "stat",
        "Requêtes actives",
        [("sum(agrosense_stream_query_active)", "")],
        w=4,
        h=4,
        defaults=th((None, "red"), (6, "green")),
        description="6 attendues : bronze/silver sensors, bronze/silver ndvi, gold_7d, gold_30d",
    )
    b.add(
        "stat",
        "Alertes pipeline",
        [('count(ALERTS{alertstate="firing",alertname=~"Streaming.*|Kafka.*|TargetDown"}) or vector(0)', "")],
        w=4,
        h=4,
        defaults=th((None, "green"), (1, "red")),
    )
    b.row("Débit")
    b.add(
        "timeseries",
        "Messages publiés (simulateur)",
        [("sum by (topic) (rate(agrosense_sim_messages_sent_total[1m]))", "{{topic}}")],
        w=8,
        unit="msg/s",
    )
    b.add(
        "timeseries",
        "Lignes lues par requête Spark",
        [("sum by (query) (rate(agrosense_stream_input_rows_total[2m]))", "{{query}}")],
        w=8,
        unit="rows/s",
    )
    b.add(
        "timeseries",
        "Débit de traitement (dernier micro-batch)",
        [("agrosense_stream_processed_rows_per_second", "{{query}}")],
        w=8,
        unit="rows/s",
    )
    b.row("Latence & retard")
    b.add(
        "timeseries",
        "Durée des micro-batches (p95)",
        [("histogram_quantile(0.95, sum by (le, query) (rate(agrosense_stream_batch_duration_seconds_bucket[5m])))", "{{query}}")],
        w=8,
        unit="s",
    )
    b.add(
        "timeseries",
        "Retard Kafka (offsets)",
        [("agrosense_stream_kafka_offsets_behind_latest", "{{query}}")],
        w=8,
        defaults=th((None, "green"), (500000, "red")),
    )
    b.add(
        "timeseries",
        "Secondes depuis le dernier progrès",
        [("agrosense:stream_seconds_since_progress", "{{query}}")],
        w=8,
        unit="s",
        defaults=th((None, "green"), (180, "red")),
    )
    b.row("Temps d'évènement")
    b.add(
        "timeseries",
        "Temps simulé vs watermark",
        [
            ("agrosense_sim_event_time_seconds * 1000", "simulateur"),
            ('agrosense_stream_watermark_seconds{query=~"gold.*"} * 1000', "watermark {{query}}"),
        ],
        w=12,
        unit="dateTimeAsIso",
    )
    b.add("timeseries", "Lignes en state store", [("agrosense_stream_state_rows", "{{query}}")], w=12)
    return b


def quality() -> Board:
    b = Board(
        "agrosense-quality", "AgroSense — Qualité capteurs", "Couche QC silver : pannes injectées vs détectées, score qualité", ["quality"]
    )
    b.row("Synthèse")
    b.add(
        "stat",
        "Score qualité moyen",
        [("agrosense_quality_score_mean", "")],
        w=6,
        h=4,
        unit="percentunit",
        defaults={**th((None, "red"), (0.5, "orange"), (0.7, "green")), "min": 0, "max": 1},
    )
    b.add(
        "stat",
        "Lignes en défaut",
        [("agrosense_quality_faulty_ratio", "")],
        w=6,
        h=4,
        unit="percentunit",
        defaults=th((None, "green"), (0.02, "orange"), (0.04, "red")),
    )
    b.add(
        "stat",
        "Lignes incomplètes",
        [("agrosense_quality_missing_ratio", "")],
        w=6,
        h=4,
        unit="percentunit",
        defaults=th((None, "blue")),
        description="≥ 1 mesure manquante : ~0,9 par nature sur CAF (profondeurs non instrumentées) — informatif",
    )
    b.add(
        "stat",
        "Taux de pannes configuré",
        [("max(agrosense_sim_fault_rate)", "")],
        w=6,
        h=4,
        unit="percentunit",
        defaults=th((None, "blue")),
        description="FAULT_RATE du simulateur (probabilité d'épisode par capteur-jour)",
    )
    b.row("Pannes injectées (simulateur) vs détectées (QC silver)")
    b.add(
        "timeseries",
        "Pannes injectées par type",
        [("sum by (type) (rate(agrosense_sim_faults_injected_total[2m]))", "{{type}}")],
        w=12,
        unit="rows/s",
    )
    b.add(
        "timeseries",
        "Lignes silver signalées par type",
        [('sum by (kind) (rate(agrosense_quality_rows_total{kind!~"all"}[2m]))', "{{kind}}")],
        w=12,
        unit="rows/s",
    )
    b.add(
        "timeseries",
        "Ratio lignes en défaut / incomplètes",
        [("agrosense_quality_faulty_ratio", "défaut"), ("agrosense_quality_missing_ratio", "incomplète")],
        w=12,
        unit="percentunit",
        defaults={"min": 0, "max": 1},
    )
    b.add(
        "timeseries",
        "Score qualité moyen (silver)",
        [("agrosense_quality_score_mean", "score")],
        w=12,
        unit="percentunit",
        defaults={"min": 0, "max": 1},
    )
    b.add(
        "timeseries",
        "Valeurs manquantes dans la donnée CAF réelle",
        [("rate(agrosense_sim_real_missing_values_total[2m])", "manquants")],
        w=12,
        unit="short",
    )
    b.add(
        "bargauge",
        "Répartition cumulée des drapeaux QC",
        [('sum by (kind) (increase(agrosense_quality_rows_total{kind!="all"}[$__range]))', "{{kind}}")],
        w=12,
        options={"orientation": "horizontal", "displayMode": "gradient", "reduceOptions": {"calcs": ["lastNotNull"]}},
    )
    return b


def inference() -> Board:
    b = Board(
        "agrosense-inference",
        "AgroSense — Inférence",
        "API Flask/gunicorn : trafic, latence, erreurs, modèle servi, dérive des entrées",
        ["serving", "ml"],
    )
    b.row("Modèle")
    b.add("stat", "API", [('max(up{job="api"})', "")], w=4, h=4, defaults=UP_MAP)
    b.add(
        "stat",
        "Modèle chargé",
        [("max(agrosense_api_model_loaded)", "")],
        w=4,
        h=4,
        defaults={
            "mappings": [{"type": "value", "options": {"0": {"text": "NON"}, "1": {"text": "OUI"}}}],
            **th((None, "red"), (1, "green")),
        },
    )
    b.add("stat", "Version @champion", [("max(agrosense_api_model_version)", "")], w=4, h=4, defaults=th((None, "blue")))
    b.add(
        "stat",
        "Chargé depuis",
        [("time() - max(agrosense_api_model_loaded_timestamp_seconds)", "")],
        w=4,
        h=4,
        unit="s",
        defaults=th((None, "blue")),
    )
    b.add(
        "stat",
        "Prédictions / s",
        [("sum(rate(agrosense_api_predictions_total[1m]))", "")],
        w=4,
        h=4,
        unit="reqps",
        defaults=th((None, "blue")),
    )
    b.add(
        "stat",
        "Taux 5xx (5 min)",
        [("agrosense:api_5xx_ratio:rate5m or vector(0)", "")],
        w=4,
        h=4,
        unit="percentunit",
        defaults=th((None, "green"), (0.01, "orange"), (0.05, "red")),
    )
    b.row("Trafic & latence")
    b.add("timeseries", "Requêtes par endpoint / statut", [("agrosense:api_requests:rate5m", "{{endpoint}} {{status}}")], w=8, unit="reqps")
    b.add(
        "timeseries",
        "Latence serveur p50 / p95 / p99",
        [
            (
                f'histogram_quantile({q}, sum by (le) (rate(agrosense_api_request_duration_seconds_bucket{{endpoint="/predict"}}[2m])))',
                f"p{int(q * 100)} /predict",
            )
            for q in (0.5, 0.95, 0.99)
        ]
        + [
            (
                "histogram_quantile(0.95, sum by (le) ("
                'rate(agrosense_api_request_duration_seconds_bucket{endpoint="/predict/batch"}[2m])))',
                "p95 /predict/batch",
            )
        ],
        w=8,
        unit="s",
        defaults=th((None, "green"), (0.25, "red")),
        description="SLO : p95 /predict < 250 ms",
    )
    b.add(
        "timeseries",
        "Latence client (loadgen) p95",
        [("histogram_quantile(0.95, sum by (le, endpoint) (rate(agrosense_loadgen_latency_seconds_bucket[2m])))", "{{endpoint}}")],
        w=8,
        unit="s",
    )
    b.add("timeseries", "Erreurs par type", [("sum by (type) (rate(agrosense_api_errors_total[2m]))", "{{type}}")], w=8, unit="reqps")
    b.add(
        "timeseries",
        "Features imputées (absentes des requêtes)",
        [("sum by (group) (rate(agrosense_api_imputed_features_total[2m]))", "{{group}}")],
        w=8,
        unit="short",
    )
    b.add(
        "heatmap",
        "Distribution des prédictions (t/ha)",
        [("sum by (le) (increase(agrosense_api_prediction_tpha_bucket[1m]))", "{{le}}")],
        w=8,
        options={"calculate": False, "yAxis": {"unit": "short"}, "color": {"scheme": "Greens"}},
        defaults={},
    )
    b.panels[-1]["targets"][0]["format"] = "heatmap"
    b.row("Dérive des entrées (vs données d'entraînement)")
    b.add(
        "timeseries",
        "Dérive par feature (|Δmoyenne| / écart-type train)",
        [("max by (feature) (agrosense_api_feature_drift_zscore)", "{{feature}}")],
        w=16,
        h=8,
        defaults=th((None, "green"), (1, "red")),
        description="Fenêtre glissante des 500 dernières requêtes ; alerte FeatureDrift au-delà de 1",
    )
    b.add(
        "bargauge",
        "Dérive actuelle",
        [("max by (feature) (agrosense_api_feature_drift_zscore)", "{{feature}}")],
        w=8,
        h=8,
        defaults={**th((None, "green"), (0.5, "orange"), (1, "red")), "min": 0, "max": 2},
        options={"orientation": "horizontal", "displayMode": "lcd", "reduceOptions": {"calcs": ["lastNotNull"]}},
    )
    return b


def infra() -> Board:
    svc = "service"
    b = Board("agrosense-infra", "AgroSense — Infra conteneurs", "cAdvisor (conteneurs) + node-exporter (hôte)", ["infra"])
    b.row("Hôte")
    b.add(
        "stat",
        "CPU hôte",
        [('1 - avg(rate(node_cpu_seconds_total{mode="idle"}[2m]))', "")],
        w=6,
        h=4,
        unit="percentunit",
        defaults=th((None, "green"), (0.8, "orange"), (0.95, "red")),
    )
    b.add(
        "stat",
        "Mémoire hôte utilisée",
        [("1 - node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes", "")],
        w=6,
        h=4,
        unit="percentunit",
        defaults=th((None, "green"), (0.8, "orange"), (0.95, "red")),
    )
    b.add(
        "stat",
        "Conteneurs suivis",
        [(f'count(count by ({svc}) (container_last_seen{{{svc}!=""}}))', "")],
        w=6,
        h=4,
        defaults=th((None, "blue")),
    )
    b.add(
        "stat",
        "Alertes actives",
        [('count(ALERTS{alertstate="firing"}) or vector(0)', "")],
        w=6,
        h=4,
        defaults=th((None, "green"), (1, "red")),
    )
    b.row("Conteneurs")
    b.add(
        "timeseries",
        "CPU par service",
        [(f'sum by ({svc}) (rate(container_cpu_usage_seconds_total{{{svc}!=""}}[2m]))', f"{{{{{svc}}}}}")],
        w=12,
        h=8,
        unit="cores",
    )
    b.add(
        "timeseries",
        "Mémoire (working set) par service",
        [(f'sum by ({svc}) (container_memory_working_set_bytes{{{svc}!=""}})', f"{{{{{svc}}}}}")],
        w=12,
        h=8,
        unit="bytes",
    )
    b.add(
        "bargauge",
        "Mémoire RSS / limite",
        [("agrosense:container_memory_usage_ratio", f"{{{{{svc}}}}}")],
        w=12,
        h=8,
        unit="percentunit",
        defaults={**th((None, "green"), (0.75, "orange"), (0.9, "red")), "min": 0, "max": 1},
        options={"orientation": "horizontal", "displayMode": "gradient", "reduceOptions": {"calcs": ["lastNotNull"]}},
    )
    b.add(
        "timeseries",
        "CPU throttling (part des périodes bridées)",
        [
            (
                f'sum by ({svc}) (rate(container_cpu_cfs_throttled_periods_total{{{svc}!=""}}[2m]))'
                f' / sum by ({svc}) (rate(container_cpu_cfs_periods_total{{{svc}!=""}}[2m]))',
                f"{{{{{svc}}}}}",
            )
        ],
        w=12,
        h=8,
        unit="percentunit",
        description="Part des périodes CFS où le conteneur a atteint sa limite CPU (deploy.resources.limits.cpus)",
    )
    b.row("Stockage")
    b.add(
        "timeseries",
        "Data lake MinIO (octets utilisés)",
        [("sum(minio_cluster_usage_total_bytes) or sum(minio_bucket_usage_total_bytes)", "total")],
        w=12,
        unit="bytes",
    )
    b.add(
        "timeseries",
        "Disque hôte disponible",
        [('node_filesystem_avail_bytes{mountpoint=~"/|/var/lib/docker"}', "{{mountpoint}}")],
        w=12,
        unit="bytes",
    )
    return b


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true", help="fail if committed JSON differs from the generator output")
    args = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    stale = []
    for name, fn in (("pipeline", pipeline), ("quality", quality), ("inference", inference), ("infra", infra)):
        text = json.dumps(fn().json(), indent=2, ensure_ascii=False) + "\n"
        path = OUT / f"{name}.json"
        if args.check:
            if not path.exists() or path.read_text() != text:
                stale.append(str(path))
        else:
            path.write_text(text)
            print(f"wrote {path}")
    if stale:
        print("stale dashboards (run scripts/gen_dashboards.py):", *stale, sep="\n  ", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
