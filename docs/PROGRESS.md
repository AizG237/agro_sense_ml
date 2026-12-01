# Suivi d'avancement — AgroSense ML

| Phase | Statut | Preuve principale |
|---|---|---|
| P0 Squelette + pipeline streaming | ✅ (sur fixtures) — à rejouer sur données réelles | gold 7 j / 30 j + colonnes qualité dans MinIO |
| P1 Training, MLflow, API | ⏳ | |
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
