# ADR 0003 — Image Spark officielle `apache/spark`, connecteurs embarqués au build

- Statut : accepté
- Date : 2026-12-01

## Contexte

La spécification impose l'image officielle `apache/spark:3.5.x` (pas Bitnami, dont le catalogue
gratuit a été retiré). Spark doit lire Kafka et écrire sur S3A ; le streaming, l'entraînement et
les outils partagent la bibliothèque `agrosense` (Python 3.10+, pandas, pyarrow).

## Options

| Option | Pour | Contre |
|---|---|---|
| **`apache/spark:3.5.6-scala2.12-java17-python3-ubuntu` + JARs téléchargés au build** | image officielle à jour ; Python 3.10 ; démarrage hors ligne et reproductible | build plus long ; versions des JARs à aligner manuellement |
| `apache/spark:3.5.3` | version citée en exemple | Python 3.8, incompatible avec pandas 2.2 / pyarrow 17 |
| `--packages` à l'exécution | Dockerfile plus court | téléchargement Maven à chaque démarrage ; dépendance réseau ; non reproductible |

## Décision

Une image `spark-base` (profil `build`) dérivée de `apache/spark:3.5.6-...-python3-ubuntu`. Les JARs
Kafka et S3A listés dans `services/spark-base/jars.txt` sont téléchargés **au build**, avec somme
SHA-1 vérifiée et nouvelles tentatives (limitation de débit de Maven Central). `streaming` et
`training` en héritent (`additional_contexts: base: service:spark-base`) et tournent sous
l'utilisateur `spark`.

## Conséquences

- Aucun accès réseau au démarrage ; même image en local, en CI et sur EC2.
- Les CVE des JARs amont (Hadoop, Netty…) sont hors de notre contrôle : rapport Trivy sans
  blocage (ADR 0010).
- Monter de version Spark implique de mettre à jour `jars.txt` (Scala 2.12, même version Spark).
