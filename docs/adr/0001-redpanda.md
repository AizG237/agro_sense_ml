# ADR 0001 — Redpanda comme bus d'évènements (API Kafka)

- Statut : accepté
- Date : 2026-12-01

## Contexte

Le simulateur publie environ 10 mesures par capteur toutes les 15 minutes (temps d'évènement), plus
un passage NDVI tous les 5 jours par parcelle, et rejoue des saisons entières en accéléré
(`make seed`). Spark Structured Streaming lit le bus avec des offsets rejouables pour garantir
l'exactly-once côté puits. Tout doit tenir sur un poste de 8 Go.

## Options

| Option | Pour | Contre |
|---|---|---|
| **Redpanda** (API Kafka) | un seul binaire, sans ZooKeeper ni JVM ; ≈ 640 Mo suffisent (`--memory=640M --smp=1`) ; console web légère ; compatible avec le connecteur Kafka de Spark | licence BSL (usage interne autorisé) ; moins répandu en production que Kafka |
| Apache Kafka (KRaft) | standard ; MSK disponible sur AWS | JVM, ≥ 1 Go de heap en pratique ; plus lourd à régler sur 8 Go |
| MQTT (Mosquitto) | protocole IoT natif | pas de rétention ni de relecture par offset ; pas de source Spark officielle |

## Décision

Redpanda `v24.2.7` en mode `dev-container`, deux topics créés par `redpanda-init` :

| Topic | Partitions | Rétention | Clé |
|---|---|---|---|
| `sensors.raw` | 6 | 7 jours | `sensor_id` (ordre garanti par capteur, requis par l'état silver) |
| `satellite.ndvi` | 1 | 30 jours | `field_id` |

## Conséquences

- Le code n'utilise que l'API Kafka (`confluent-kafka`, `spark-sql-kafka`) : passer à Kafka ou à
  MSK ne change que `KAFKA_BOOTSTRAP`.
- La rétention de 7 jours borne la relecture possible après la perte d'un checkpoint (voir runbook,
  `StreamingQueryInactive`).
- Réplication 1 : aucune tolérance à la perte du disque, acceptable pour une démo mono-hôte.
