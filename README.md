# AgroSense ML

[![CI](https://github.com/AizG237/agro_sense_ml/actions/workflows/ci.yml/badge.svg)](https://github.com/AizG237/agro_sense_ml/actions/workflows/ci.yml)

Plateforme IoT agricole *cloud-native* (projet M2 INF5049). Des capteurs de sol et un NDVI satellite
sont ingérés en temps réel. Un modèle Spark MLlib prévoit le **rendement du blé 6 semaines avant la
récolte**, une API le sert, et toute la chaîne est observée.

```
simulateur → Redpanda → Spark Structured Streaming → MinIO bronze / silver / gold
           → entraînement MLlib GBT → MLflow (Postgres + MinIO) → API Flask/gunicorn
Prometheus · Grafana (4 dashboards) · Alertmanager · cAdvisor · node-exporter
Terraform AWS (VPC, S3, ECR, EC2 + SSM, CloudWatch, budget) · CI GitHub Actions
```

Schémas, flux, budget mémoire et coûts : [`docs/architecture.md`](docs/architecture.md).

## Prérequis

- Docker Engine ≥ 24 avec Compose v2 et BuildKit ; ≥ 8 Go de RAM pour Docker ; ≈ 20 Go de disque.
- `make`, `openssl`, `curl`, `python3` sur l'hôte. Python 3.11 seulement pour `make test`.
- Premier build : de 4 min (mesuré, machine rapide) à ≈ 25 min (MinIO compilé depuis les sources, image Spark et connecteurs).
- cAdvisor lit les conteneurs via containerd (ADR 0008). `make env` détecte le socket ; sinon
  régler `CADVISOR_CONTAINERD_SOCKET` dans `.env` (le dashboard *Infra conteneurs* reste vide sinon).

## Démarrage rapide

```bash
git clone https://github.com/AizG237/agro_sense_ml.git && cd agro_sense_ml
make env                                  # .env avec des secrets aléatoires (jamais commité)
```

Choisir la source de données :

```bash
# a) données réelles : déposer les deux archives dans data/raw/
cp "archive 1.zip" crop-yield-prediction-challenge.zip data/raw/

# b) sans les données : fixtures synthétiques au même format
make fixtures
sed -i 's#^RAW_DATA_DIR=.*#RAW_DATA_DIR=./data/fixtures#' .env
```

Puis :

```bash
make up        # build + démarrage, attend que tout soit healthy
make seed      # catalogue + NDVI, rejeu des saisons, attend les tables gold 7 j / 30 j
make train     # GBT + CV + robustesse → MLflow, alias agrosense-yield@champion
make predict   # appel d'exemple à /predict
make demo      # simulateur live + générateur de charge → Grafana http://localhost:3000
```

| UI (liée à 127.0.0.1) | URL | Identifiants |
|---|---|---|
| Grafana | http://localhost:3000 | `GRAFANA_ADMIN_*` dans `.env` |
| Prometheus / Alertmanager | http://localhost:9090 / :9093 | — |
| MLflow | http://localhost:5000 | — |
| API | http://localhost:8000 | — |
| Console Redpanda / MinIO | http://localhost:8080 / :9001 | `MINIO_ROOT_*` dans `.env` |

`make help` liste toutes les cibles ; les opérations et la réponse à chaque alerte sont dans le
[runbook](docs/runbook.md).

## API

| Méthode | Chemin | Rôle |
|---|---|---|
| GET | `/health` | vivacité |
| GET | `/ready` | 503 tant qu'aucun modèle n'est chargé |
| GET | `/model-info` | nom, version, alias, run MLflow, liste des features |
| POST | `/predict` | une observation → rendement (t/ha) |
| POST | `/predict/batch` | `{"items": [...]}`, jusqu'à 1 000 observations |
| GET | `/metrics` | métriques Prometheus |

```bash
curl -s -X POST localhost:8000/predict -H 'Content-Type: application/json' \
  -d '{"field_id":"demo","region":"North","season":"Spring","soil_ph":6.4,"nitrogen_content":45,"fertilizer_amount":150}'
```

`region` et `season` sont obligatoires. Les autres features (statiques, gold 7 j / 30 j, NDVI) sont
optionnelles : celles qui manquent sont imputées et listées dans `imputed_features`. Un champ
inconnu renvoie 422. Le modèle `champion` est relu toutes les 30 s, sans redémarrage.

## Démonstration de l'observabilité

```bash
make demo          # dashboards Pipeline, Qualité capteurs, Inférence, Infra conteneurs
make demo-faults   # 60 % de pannes capteurs → SensorFaultRateHigh en ≈ 2–3 min
make alerts        # alertes en cours dans Alertmanager
make demo          # retour au nominal, l'alerte se résout en ≈ 2 min
```

Captures : [`docs/img/`](docs/img).

## Structure du dépôt

```
libs/agrosense/        bibliothèque partagée : parsing CAF, QC/imputation, pannes, NDVI,
                       features gold, export portable du modèle (+ tests)
services/simulator/    catalogue, rejeu Kafka (backfill / live), générateur de charge
services/spark-base/   image apache/spark 3.5.6 + connecteurs Kafka/S3A vérifiés
services/streaming/    Structured Streaming bronze → silver → gold, métriques Prometheus
services/training/     table au cutoff, GBT, CV groupée, ablations, robustesse, MLflow
services/mlflow/       serveur MLflow (artefacts proxifiés)
services/api/          Flask + gunicorn, schémas pydantic, dérive en ligne
infra/minio/           MinIO et mc compilés depuis les sources
infra/init/            création des topics, buckets et du compte applicatif
infra/observability/   Prometheus (règles), Alertmanager, Grafana (dashboards générés)
infra/terraform/       modules AWS + environnement dev
scripts/               fixtures, génération/vérification des dashboards, utilitaires
docs/                  architecture, données, runbook, ADR, journal d'avancement
```

## Qualité et CI

```bash
make test   # ruff + pytest dans un venv local
```

La CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) exécute à chaque push :

- ruff et les tests ;
- promtool, amtool et `docker compose config` ;
- `terraform fmt` et `validate` ;
- Trivy sur l'IaC et les Dockerfiles ;
- le build de toutes les images, avec une barrière Trivy sur `api` et `simulator` ;
- sur `main` uniquement, le push des images vers GHCR.

## Déploiement AWS

`infra/terraform/envs/dev` décrit une EC2 t3.large sans port entrant, accessible par SSM, avec S3,
ECR, CloudWatch et un budget. Le coût est estimé à ≈ 78 USD/mois en continu, ≈ 0,10 USD par heure de
démo. Mode d'emploi : [runbook § Déploiement AWS](docs/runbook.md#déploiement-aws). **Rien n'a été
appliqué** : seul `terraform validate` tourne en CI.

## Documentation

| Document | Contenu |
|---|---|
| [`docs/architecture.md`](docs/architecture.md) | schémas Mermaid, flux, sécurité, mémoire, cible AWS, coûts |
| [`docs/data.md`](docs/data.md) | sources, hypothèses de modélisation, QC, schémas, protocole d'évaluation |
| [`docs/runbook.md`](docs/runbook.md) | opérations et une procédure par alerte |
| [`docs/adr/`](docs/adr) | 10 décisions d'architecture |
| [`docs/PROGRESS.md`](docs/PROGRESS.md) | journal des phases P0–P4, mesures, écarts |

## Limites connues

- Les résultats publiés ont été obtenus sur **fixtures synthétiques** : les données réelles restent
  à rejouer ([`docs/data.md` § 9](docs/data.md#9-rejouer-sur-données-réelles)).
- L'association Kaggle ↔ CAF et le NDVI sont des **hypothèses de simulation** explicites.
- Le déploiement est mono-hôte, sans haute disponibilité (ADR 0004).
- MLflow 2.17.2 porte des CVE connues, corrigées seulement en 3.x (ADR 0010).

## Données et licences

Les données brutes ne sont jamais commitées (`data/` est git-ignoré). CAF : données publiques
USDA-ARS / WSU ; Kaggle : selon les conditions du challenge. MinIO est sous AGPLv3, utilisé sans
modification.
