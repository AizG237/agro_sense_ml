# ADR 0002 — Parquet (sink fichier Spark) plutôt que Delta Lake

- Statut : accepté
- Date : 2026-12-01

## Contexte

Les couches bronze, silver et gold vivent dans MinIO (S3 en cloud). Il faut l'exactly-once de bout
en bout, une lecture simple par pandas/pyarrow (entraînement, API, scripts) et une image Spark
officielle sans dépendance exotique (ADR 0003).

## Options

| Option | Pour | Contre |
|---|---|---|
| **Parquet + sink fichier Spark** | exactly-once natif grâce au journal `_spark_metadata` ; lisible par n'importe quel outil ; aucun JAR en plus | pas de MERGE/UPDATE ni de time-travel ; petits fichiers ; un lecteur hors Spark doit ignorer les fichiers non validés |
| Delta Lake | ACID, MERGE, time-travel, compaction | JAR `delta-spark` aligné sur la version Spark ; lecture hors Spark via `deltalake` (Rust) en plus ; lourdeur injustifiée pour des tables en ajout seul |
| Apache Iceberg | format ouvert, catalogue | catalogue à opérer (REST/Hive/Glue) ; complexité hors périmètre |

## Décision

Parquet en **ajout seul** pour toutes les couches, écrit par le sink fichier de Structured
Streaming avec checkpoint dans `s3a://checkpoints`. Gold est calculé par fenêtres glissantes avec
*watermark* (`WATERMARK_DELAY` = 1 jour) : une fenêtre n'est émise qu'une fois, quand elle est close.

## Conséquences

- Pas de mise à jour en place : une correction de données passe par un recalcul de la couche.
- Tous les lecteurs du lac (entraînement, `scripts/inspect_lake.py`) passent par Spark, qui
  respecte `_spark_metadata` : un fichier partiellement écrit n'est jamais lu. Un lecteur pyarrow
  direct devrait filtrer sur ce journal.
- Évolution possible vers Delta ou Iceberg sans changer les transformations (même DataFrame en sortie).
