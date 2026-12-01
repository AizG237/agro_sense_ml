# Suivi d'avancement — AgroSense ML

| Phase | Statut | Preuve principale |
|---|---|---|
| P0 Squelette + pipeline streaming | ✅ (sur fixtures) — à rejouer sur données réelles | gold 7 j / 30 j + colonnes qualité dans MinIO |
| P1 Training, MLflow, API | ✅ (sur fixtures) | `agrosense-yield` v1 @champion, `/predict` p95 = 10 ms |
| P2 Observabilité | ⏳ | |
| P3 Terraform + CI | ⏳ | |
| P4 Docs + test clone vierge | ⏳ | |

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
