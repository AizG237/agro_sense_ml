# Architecture — AgroSense ML

Plateforme IoT agricole : des capteurs de sol (humidité volumique et température à 5 profondeurs)
et un NDVI satellite alimentent un lac de données en temps réel ; un modèle MLlib prévoit le
rendement du blé **6 semaines avant la récolte** ; l'API sert ce modèle ; tout est observé.

## Vue d'ensemble

```mermaid
flowchart LR
  subgraph src["Sources (rejouées)"]
    CAF["CAF : capteurs de sol<br/>horaire → 15 min"]
    KAG["Kaggle : parcelles,<br/>sol, rendement"]
  end

  SIM["simulator<br/>catalog · replay · pannes"]
  RP[("Redpanda<br/>sensors.raw · satellite.ndvi")]

  subgraph spark["Spark Structured Streaming"]
    BR["bronze"] --> SV["silver<br/>QC + imputation<br/>(état par capteur)"] --> GD["gold<br/>fenêtres 7 j / 30 j"]
  end

  subgraph lake["MinIO (S3)"]
    LB[("bronze/")]:::b
    LS[("silver/")]:::b
    LG[("gold/")]:::b
    LR[("reference/")]:::b
  end

  TR["training<br/>Spark MLlib GBT<br/>CV groupée + robustesse"]
  ML["MLflow 2.17<br/>Postgres + artefacts proxifiés"]
  API["API Flask + gunicorn<br/>/predict · /predict/batch"]
  LG2["loadgen"]

  CAF --> SIM
  KAG --> SIM
  SIM -- "JSON, clé sensor_id / field_id" --> RP
  SIM -- "catalogue, NDVI archivé" --> LR
  RP --> BR
  BR --> LB
  SV --> LS
  GD --> LG
  LS --> TR
  LR --> TR
  TR -- "runs, modèle pyfunc,<br/>alias champion" --> ML
  ML -- "models:/agrosense-yield@champion<br/>(relu toutes les 30 s)" --> API
  LG2 -- HTTP --> API

  subgraph obs["Observabilité (réseau monitoring)"]
    PR["Prometheus<br/>17 règles"] --> AM["Alertmanager"]
    PR --> GF["Grafana<br/>4 dashboards"]
    CA["cAdvisor"] --> PR
    NE["node-exporter"] --> PR
  end
  SIM -. métriques .-> PR
  spark -. métriques .-> PR
  API -. métriques .-> PR
  RP -. métriques .-> PR
  lake -. métriques .-> PR

  classDef b fill:#eef,stroke:#88a
```

### Flux de données

| Étape | Composant | Entrée → sortie | Garantie |
|---|---|---|---|
| 1 | `simulator catalog` | archives brutes → `reference/{samples,catalog,sensor_daily,ndvi_archive}.parquet` | déterministe (hash SHA-256) |
| 2 | `simulator replay` | CAF 15 min + pannes injectées → `sensors.raw` ; NDVI → `satellite.ndvi` | temps d'évènement dans chaque message |
| 3 | `bronze_sensors`, `bronze_ndvi` | Kafka → Parquet brut + métadonnées Kafka | exactly-once (checkpoint + `_spark_metadata`) |
| 4 | `silver_sensors` | QC (manquant, hors bornes, bloqué, pic) + imputation hiérarchique, état JSON par capteur (`applyInPandasWithState`) | état restauré depuis le checkpoint |
| 5 | `silver_ndvi` | contrôle de plage et nuages | — |
| 6 | `gold_7d`, `gold_30d` | fenêtres glissantes (pas 1 j) par parcelle : moyenne, écart-type, min, max, pente, degrés-jours, taux de manquants / pannes / imputations, score qualité | *watermark* 1 j, fenêtre émise une seule fois |
| 7 | `training` | table au cutoff = récolte − 42 j → GBT, CV groupée par parcelle, ablations, robustesse → MLflow | alias `champion` déplacé seulement si RMSE CV < baseline |
| 8 | `api` | JSON → prédiction (t/ha), features imputées listées, version du modèle | schéma strict (422), modèle relu à chaud |

Les fonctions de QC et d'agrégation sont **les mêmes** en streaming et en batch (`libs/agrosense`) :
une feature calculée pour l'entraînement est identique à celle produite par gold.

### Réseaux et sécurité

```mermaid
flowchart TB
  subgraph data["réseau data"]
    redpanda; minio; postgres; mlflow; console; streaming; api; training; simulator; loadgen
  end
  subgraph monitoring["réseau monitoring"]
    prometheus; alertmanager; grafana; cadvisor; node-exporter
  end
  redpanda --- monitoring
  minio --- monitoring
  streaming --- monitoring
  api --- monitoring
  simulator --- monitoring
```

- Deux réseaux : Postgres, MLflow et la console Redpanda ne sont pas joignables depuis la pile
  d'observabilité ; seuls les services exposant des métriques sont sur les deux.
- Tous les ports publiés sont liés à `127.0.0.1`.
- Images du projet non-root (UID 10001, `spark`, distroless 65532) ; images amont avec leur utilisateur dédié ; seule exception : cAdvisor, root en lecture seule sur l'hôte (ADR 0008).
- MinIO : compte root réservé au job d'init ; les services utilisent un compte applicatif limité aux
  6 buckets. MLflow est le seul à détenir les identifiants des artefacts (ADR 0007).
- Secrets uniquement dans `.env` (git-ignoré), générés aléatoirement par `make env`.

### Budget mémoire (poste de 8 Go)

| Service | Limite | Service | Limite |
|---|---|---|---|
| streaming (Spark, driver 1,4 Go) | 2 560 Mo | training (profil `jobs`, ponctuel) | 2 560 Mo |
| redpanda | 768 Mo | simulator | 768 Mo |
| mlflow | 640 Mo | minio (`GOMEMLIMIT` 400 Mo) | 512 Mo |
| api | 512 Mo | prometheus | 384 Mo |
| postgres, grafana, loadgen | 256 Mo chacun | cadvisor | 192 Mo |
| console | 128 Mo | alertmanager, node-exporter | 64 Mo chacun |

Le training n'est lancé qu'à la demande ; en régime de démo la somme des limites actives reste
sous 7,5 Go et la consommation réelle mesurée est nettement inférieure.

## Cible AWS

```mermaid
flowchart LR
  OP["Opérateur"] -- "SSM Session Manager<br/>(aucun port entrant)" --> EC2
  subgraph vpc["VPC 10.42.0.0/16 — eu-west-3"]
    subgraph pub["sous-réseau public"]
      EC2["EC2 t3.large<br/>Docker Compose<br/>IMDSv2, EBS chiffré"]
    end
    EP["Endpoint S3<br/>(Gateway, gratuit)"]
  end
  EC2 --> EP --> S3[("S3<br/>lake · mlflow")]
  EC2 -- pull --> ECR[("ECR<br/>6 dépôts")]
  EC2 -- "awslogs" --> CW["CloudWatch Logs<br/>+ alarmes"]
  CW --> SNS["SNS → e-mail"]
  BUD["AWS Budgets"] --> SNS
  GH["GitHub Actions"] -- "images (GHCR)" --> ECR
```

Décrite par `infra/terraform` (6 modules, `envs/dev`) ; choix et alternatives dans l'ADR 0004.
**Aucun `terraform apply` n'a été exécuté** : seul `terraform validate` tourne en CI.

## Coûts

### Local

Gratuit : 8 Go de RAM, ≈ 15 Go de disque pour les images et ≈ 2 Go pour les volumes après `make seed`.

### AWS (`envs/dev`, eu-west-3 Paris, prix publics à la demande, hors taxes)

| Poste | Hypothèse | USD / mois (24/7) |
|---|---|---|
| EC2 t3.large | 0,0944 USD/h × 730 h | ≈ 68,9 |
| EBS gp3 | 40 Go × 0,0928 USD | ≈ 3,7 |
| IPv4 publique | 0,005 USD/h × 730 h | ≈ 3,6 |
| S3 (lake + mlflow) | < 10 Go, requêtes du streaming | ≈ 0,5 |
| ECR | ≈ 5 Go d'images (Spark ≈ 1,5 Go chacune) | ≈ 0,5 |
| CloudWatch | ≈ 1 Go de logs/mois, 5 alarmes | ≈ 1,0 |
| VPC endpoint S3, SSM, SNS e-mail, budget | gratuits (2 budgets gratuits) | 0 |
| **Total** | | **≈ 78** |
| *Évités par conception* | NAT Gateway ≈ 33 ; ALB ≈ 18 ; plan de contrôle EKS ≈ 73 | |

- **Démo de quelques heures** : ≈ 0,10 USD/h de calcul et d'IPv4 ; arrêter l'instance coupe l'essentiel
  (EBS et S3 restent facturés, ≈ 4 USD/mois).
- `create_instance = false` provisionne stockage, ECR, monitoring et budget pour quelques centimes.
- Budget par défaut **80 USD/mois**, alertes à 80 % du réel et 100 % de la prévision : un
  fonctionnement 24/7 sur un mois complet frôle donc la limite, ce qui est voulu (signal d'oubli).
- Chiffres à confirmer dans l'AWS Pricing Calculator avant tout `apply` ; aucune ressource n'a été créée.

## Décisions d'architecture

| ADR | Décision |
|---|---|
| [0001](adr/0001-redpanda.md) | Redpanda comme bus (API Kafka) |
| [0002](adr/0002-parquet-vs-delta.md) | Parquet + sink fichier Spark plutôt que Delta |
| [0003](adr/0003-official-spark-image.md) | Image `apache/spark` officielle, JARs vérifiés au build |
| [0004](adr/0004-ec2-vs-ecs.md) | Une EC2 + Compose plutôt qu'ECS/EKS |
| [0005](adr/0005-portable-model-export.md) | Export portable du modèle, API sans JVM |
| [0006](adr/0006-minio-from-source.md) | MinIO compilé depuis les sources |
| [0007](adr/0007-mlflow-artifact-proxy.md) | MLflow mandataire des artefacts |
| [0008](adr/0008-cadvisor-containerd.md) | cAdvisor via containerd |
| [0009](adr/0009-simulator-loop-state.md) | État persistant de la boucle du simulateur |
| [0010](adr/0010-image-vulnerability-policy.md) | Politique de vulnérabilités des images |
