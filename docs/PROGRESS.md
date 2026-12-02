# Suivi d'avancement — AgroSense ML

| Phase | Statut | Preuve principale |
|---|---|---|
| P0 Squelette + pipeline streaming | ✅ (sur fixtures) — à rejouer sur données réelles | gold 7 j / 30 j + colonnes qualité dans MinIO |
| P1 Training, MLflow, API | ✅ (sur fixtures) | `agrosense-yield` v1 @champion, `/predict` p95 = 10 ms |
| P2 Observabilité | ✅ (sur fixtures) | 4 dashboards, 0 panneau vide ; `SensorFaultRateHigh` déclenchée puis résolue |
| P3 Terraform + CI | ✅ | `terraform validate` OK (racine + 6 modules) ; CI verte, run 46805482529 (5/5 jobs) |
| P4 Docs + test clone vierge | ✅ | README, architecture, data, 10 ADR ; clone vierge → P0, P1, P2 rejoués sans intervention |

## Journal

### P0 — 2026-12-01
- Dépôt initialement vide → squelette complet créé.
- Image Spark : `apache/spark:3.5.6-scala2.12-java17-python3-ubuntu` (3.5.3 = Python 3.8, trop ancien).
  Jars Kafka + S3A téléchargés **au build** avec vérification SHA-1 et reprises (rate-limit Maven Central).
- **MinIO n'est plus distribué en image** (Docker Hub `minio/minio` supprimé) → build depuis les sources
  au tag `RELEASE.2025-04-22T22-12-26Z`, runtime distroless non-root (ADR 0006). Surchargeable via `MINIO_IMAGE`.
- Parquet (et non Delta) pour bronze/silver/gold : sink fichier Spark exactly-once via `_spark_metadata` (ADR 0002).
- Silver = `applyInPandasWithState` par capteur (état JSON dans le state store, checkpoint S3A) ;
  la logique QC/imputation est du pandas pur, testée unitairement, réutilisée en batch par le training.
- Données réelles **absentes** au moment de P0 → validation sur fixtures au format identique
  (`scripts/make_fixtures.py`, 6 capteurs, 2012-2013). À rejouer dès réception des archives.

### P1 — 2026-12-01
- Table d'entraînement : 1 ligne / saison-parcelle de blé, features **au cutoff = récolte − 42 j** :
  gold 7 j / 30 j dont la fenêtre se termine exactement au cutoff, NDVI strictement avant le cutoff
  (silver), statiques Kaggle connues au semis. Les agrégats saisonniers Kaggle (`avg_temperature`,
  `total_rainfall`, `sunlight_hours`) sont **exclus** (fuite temporelle) et testés en ablation.
- Pipeline Spark ML : `Imputer(median) → StringIndexer(keep) → VectorAssembler → GBTRegressor`.
  Validation **groupée par field_id** (5 folds, hash stable) + baseline moyenne ; ablations
  sans NDVI / sans capteurs / statiques seules / avec agrégats « fuyants ».
- Robustesse : modèle du fold 0, features capteurs des échantillons du fold 0 recalculées depuis le
  CAF brut avec 0/10/30/50 % de pannes injectées, avec et sans couche QC (mêmes fonctions que la prod).
- Export : le pipeline Spark est exporté en JSON (`agrosense.portable`) et rejoué en numpy ;
  parité vérifiée à chaque run (max |diff| = 4,4e-15) → l'API sert le même modèle sans JVM.
- MLflow 2.17.2 : backend Postgres 16, artefacts MinIO **proxifiés** par le serveur (`--serve-artifacts`) :
  l'API n'a aucun identifiant objet. Modèle pyfunc `agrosense-yield`, alias `champion` posé seulement si
  CV RMSE < baseline. L'API recharge l'alias à chaud (poll 30 s).
- Correctifs : SQLAlchemy 2.1 casse MLflow 2.17 → pin `sqlalchemy==2.0.36`, `alembic==1.13.3` ;
  `infer_signature` (skinny) requiert scipy → signature explicite ; OOM JVM → driver 1 g, limite 2,5 g, Arrow activé.

Résultats **sur fixtures** (sans valeur scientifique — rendement synthétique, capteurs aléatoires) :

| Variante | RMSE CV | R² |
|---|---|---|
| Baseline moyenne | 0,763 | −0,09 |
| GBT principal | 0,345 | 0,77 |
| Sans NDVI | 0,717 | −0,02 |
| Sans capteurs | 0,331 | 0,79 |
| Avec agrégats saisonniers (fuite) | 0,351 | 0,77 |

Lecture honnête : sur fixtures tout le signal vient du NDVI, qui porte le rendement **par construction**
(`NDVI_YIELD_COUPLING`) ; les capteurs n'apportent rien et la courbe de robustesse est donc plate
(RMSE 0,336 → 0,345 de 0 à 50 % de pannes). À refaire sur données réelles.

API : 2 workers × 4 threads gunicorn ; bench 60 s à 50 req/s → `/predict` p50 6,8 ms, **p95 10,3 ms**, p99 16,3 ms ;
`/predict/batch` p95 15,8 ms ; 0 erreur 5xx (les 422 = 1 % de requêtes invalides volontaires).

### P2 — Observabilité

- Prometheus v2.55.1 (10 cibles, toutes UP pendant `make demo`), 5 règles d'enregistrement + 12 alertes,
  chacune liée à une section du runbook ; Alertmanager v0.27.0 (receiver local, inhibition `TargetDown`).
- Grafana 11.3.0 : 4 dashboards provisionnés **générés par code** (`scripts/gen_dashboards.py`, `--check` en CI) :
  Pipeline, Qualité capteurs, Inférence, Infra conteneurs. `scripts/check_dashboards.py` exécute chaque requête
  de panneau contre Prometheus : **0 panneau vide sur 48** pendant `make demo`. Captures : `docs/img/grafana-*.png`.
- cAdvisor v0.52.1 lit les conteneurs **via containerd** (namespace `moby`) : la factory Docker de cAdvisor échoue
  avec le *containerd image store* (Docker récent / Docker Desktop). Le label `service` est dérivé dans Prometheus
  (label compose s'il existe, sinon nom d'image ; simulateur et loadgen partagent l'image). Pas de compteurs réseau
  par conteneur dans ce mode → panneau remplacé par le throttling CPU.
- Simulateur `live` en boucle (`SIM_LOOP=1`) : chaque tour est décalé en temps d'évènement et reprend après le
  dernier évènement publié (`reference/live_state.json`), donc `make demo-faults` ne republie jamais sous le
  watermark. Dates décalées > tous les cutoffs : aucun impact sur l'entraînement.
- Calibrage sur la démo (pas de seuil arbitraire) :
  - ratio de lignes en défaut ≈ 0,006 à `FAULT_RATE=0.05`, 0,06–0,10 à 0,6 → `SensorFaultRateHigh` =
    `avg_over_time(ratio[2m]) > 0.04` pendant 1 min (le ratio brut oscillait et remettait le `for` à zéro) ;
  - « ≥ 1 mesure manquante » ≈ 0,94 **par nature** sur CAF → pas d'alerte dessus, remplacée par `SensorQualityLow`
    (score qualité < 0,5 ; nominal 0,6–0,7) ;
  - alerte mémoire sur le **RSS** / limite (le cache de pages de MinIO la rendait permanente) ; MinIO 512m + `GOMEMLIMIT`.
  - `HostDiskAlmostFull` restreinte à `/` et `/var/lib/docker` (un montage propre au sandbox était plein).

Alerte volontaire (`make demo-faults`, FAULT_RATE=0.6) :

| Étape | Heure (UTC) |
|---|---|
| Pannes 60 % injectées | 01:17 (recalibrage), puis 01:34 après redémarrage du conteneur |
| `SensorFaultRateHigh` reçue par Alertmanager | 01:27:19 (ratio 7,98 %), puis 01:36 |
| Retour à FAULT_RATE=0.05 | 01:37:50 |
| Alerte résolue (Alertmanager vide) | 01:39:41 |

### P3 — Terraform + CI

**Terraform** (`infra/terraform`) : 6 modules (`network`, `storage`, `ecr`, `compute`,
`monitoring`, `budget`) assemblés par `envs/dev`. `terraform fmt -check` et `terraform validate`
passent sur la racine et sur chaque module (Terraform 1.9.8, provider AWS 5.82.2). **Aucun
`plan` ni `apply`** : pas de compte AWS, conformément à la consigne.

Choix structurants (ADR 0004) : une EC2 t3.large + Docker Compose, aucune règle entrante,
accès SSM uniquement, pas de NAT (≈ 33 USD/mois évités), endpoint S3 gratuit, IMDSv2, disque
chiffré, rôle IAM limité aux deux buckets, aux dépôts ECR et au groupe de logs. Coût estimé
≈ 78 USD/mois en continu à Paris (IPv4 publique comprise, corrigé en P4) → budget par défaut 80 USD avec alertes à 80 % (réel) et
100 % (prévision).

**CI** (`.github/workflows/ci.yml`, actions épinglées par SHA) :

| Job | Contenu |
|---|---|
| lint + tests | ruff check/format, pytest (27), `gen_dashboards.py --check` |
| configs | promtool (17 règles), amtool, chaque alerte a sa section dans `docs/runbook.md`, `docker compose config` |
| terraform | fmt + init sans backend + validate, racine et modules |
| trivy config | IaC + Dockerfiles, HIGH/CRITICAL bloquants, exceptions justifiées dans `.trivyignore` |
| images | build identique à `make build`, barrière Trivy (CRITICAL corrigibles) sur `api`/`simulator`, tableau par image dans le résumé, push GHCR sur `main` |

**Vulnérabilités** (ADR 0010) : le premier scan trouvait 7 CRITICAL corrigibles dans `api` et
`simulator` (paquets Debian bookworm). Passage à `python:3.11.16-slim-trixie` → 0. Restent hors
barrière : MLflow 2.17.2 (6 CVE, correctifs uniquement en 3.x) et les images Spark (JARs amont).
Non-régression vérifiée après le changement de base : stack *healthy*, `/predict` sert
`agrosense-yield@champion`, simulateur ≈ 576 msg/s.

### P4 — Documentation et test de clone vierge

**Docs** : `README.md`, `docs/architecture.md` (Mermaid : flux, réseaux, cible AWS ; budget mémoire ;
coûts), `docs/data.md` (sources, hypothèses H1–H7, QC, schémas, protocole), ADR 0001–0010.
Estimation AWS corrigée : l'IPv4 publique (≈ 3,6 USD/mois) manquait → ≈ 78 USD/mois en continu.

**Test de clone vierge** (2026-12-02, commit `7fe1f04` cloné depuis GitHub, projet compose distinct
`agroclean`, cache de build et images `agrosense/*` supprimés → toutes les images du projet
reconstruites ; images amont déjà présentes). Étapes exactes du README, voie « fixtures » :

| Étape | Durée | Résultat |
|---|---|---|
| `make env` | < 1 s | secrets aléatoires, aucun `change-me` restant |
| `make fixtures` | 40 s | identiques aux fixtures de P0–P2 (`diff -r` vide) |
| `make up` | 3 min 27 s | 12 services *healthy* |
| `make seed` | 1 min 02 s | 225 216 lectures + 4 344 NDVI ; gold 7 j (2 370 fenêtres) et 30 j (2 508), 6 parcelles, colonnes qualité présentes (`make inspect`) |
| `make train` | 4 min 52 s | `agrosense-yield` v1 @champion, CV RMSE 0,353 < baseline 0,763, parité export 8e-15 |
| `make predict` | — | 4,27 t/ha, features imputées listées, modèle v1 champion |
| `make demo` | ≈ 8 min | 10/10 cibles UP, **48/48 panneaux non vides** (`check_dashboards.py`) |
| `make demo-faults` → `make alerts` | 2 min 52 s | `SensorFaultRateHigh` active à 06:05:19 |
| `make demo` | 1 min 43 s | alerte résolue, Alertmanager vide |

Défauts trouvés par ce test et corrigés :
1. `make fixtures` exigeait numpy/pandas sur l'hôte → exécuté dans l'image du simulateur.
2. `scripts/inspect_lake.py` appelait une ancienne signature de `spark_session` → corrigé ; cible `make inspect` ajoutée.
3. cAdvisor restait *healthy* avec un mauvais socket containerd (dashboard *Infra conteneurs* vide) →
   `make env` détecte le containerd géré par dockerd.

Écarts propres au sandbox (non commités) : `docker-compose.override.yml` (proxy de build) et
`EXTRA_CA_FILE` pointant vers le CA du proxy. Le CV RMSE diffère légèrement de P1 (0,353 vs 0,345) :
cause non investiguée (piste : découpage des micro-lots du streaming, qui fait varier l'état QC
aux frontières) ; écart faible, la promotion `champion` reste acquise.
