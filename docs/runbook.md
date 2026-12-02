# Runbook — AgroSense ML

Procédures d'exploitation. Chaque alerte Prometheus pointe ici via son annotation `runbook`
(`docs/runbook.md#<nom-de-l-alerte-en-minuscules>`). La CI vérifie que chaque alerte a sa section.

- [Opérations courantes](#opérations-courantes)
- [Alertes](#alertes)
- [Déploiement AWS](#déploiement-aws)

## Opérations courantes

| Besoin | Commande |
|---|---|
| Démarrer / arrêter (volumes conservés) | `make up` / `make down` |
| Charger les données et produire gold | `make seed` |
| Réentraîner et promouvoir `champion` | `make train` (l'API recharge l'alias en ≤ 30 s) |
| Démo live / panne capteurs | `make demo` / `make demo-faults` (60 % de pannes) |
| Retour au nominal après `demo-faults` | `make demo` *(recrée le simulateur avec `FAULT_RATE` de `.env`)* |
| Logs d'un service | `make logs S=streaming` |
| Contenu du lac | `make ls-lake` |
| Tout effacer (lac, topics, MLflow) | `make clean` — **destructif** |

UIs (liées à 127.0.0.1) : Grafana :3000, Prometheus :9090, Alertmanager :9093, MLflow :5000,
console Redpanda :8080, console MinIO :9001, API :8000.

État rapide :

```bash
docker compose ps --format 'table {{.Service}}\t{{.Status}}'
curl -s localhost:8000/ready && curl -s localhost:8000/model-info
```

## Alertes

Sévérité : **critical** = le service rendu est cassé, agir tout de suite ; **warning** = dégradé, agir dans la journée.
`TargetDown` inhibe les alertes *warning* du même job (Alertmanager), pour ne traiter que la cause.

### TargetDown

**Signal** : `up == 0` pendant 1 min pour `api`, `streaming`, `redpanda` ou `minio`.
**Impact** : selon le job — plus d'inférence, plus d'ingestion, ou lac indisponible.

1. `docker compose ps <service>` : état et healthcheck. `make logs S=<service>`.
2. Conteneur arrêté (`Exited 137`) : manque de mémoire → voir [ContainerMemoryNearLimit](#containermemorynearlimit), puis `docker compose up -d <service>`.
3. Conteneur *healthy* mais cible DOWN : vérifier le réseau `monitoring` (`docker network inspect agrosense_monitoring`) et la cible dans Prometheus → *Status / Targets*.

### StreamingQueryInactive

**Signal** : une requête Spark Structured Streaming (`bronze_sensors`, `silver_sensors`, `bronze_ndvi`, `silver_ndvi`, `gold_7d`, `gold_30d`) n'est plus active.
**Impact** : la couche correspondante n'est plus alimentée ; les features gold vieillissent.

1. `make logs S=streaming` : chercher l'exception de la requête (`StreamingQueryException`).
2. Erreur S3/MinIO → vérifier `minio` ; erreur Kafka → vérifier `redpanda`.
3. Redémarrer : `docker compose restart streaming`. Les checkpoints (`s3a://checkpoints`) garantissent la reprise sans doublon.
4. Checkpoint corrompu (rare, après un changement de schéma) : arrêter `streaming`, supprimer le préfixe de la requête dans le bucket `checkpoints`, redémarrer. La couche est rejouée depuis Kafka (rétention du topic) — à éviter si la rétention est dépassée.

### StreamingStalled

**Signal** : aucune progression d'une requête depuis plus de 3 min.
**Impact** : ingestion figée sans erreur visible.

1. Le simulateur publie-t-il ? Dashboard *Pipeline*, panneau « Messages publiés (simulateur) ». Si 0 : `make demo` ; ce n'est alors pas une panne du streaming.
2. Si des messages arrivent : `make logs S=streaming`, chercher un GC long ou un `OutOfMemoryError` ; voir [ContainerMemoryNearLimit](#containermemorynearlimit).
3. `docker compose restart streaming`.

### KafkaConsumerLagHigh

**Signal** : plus de 500 000 offsets de retard pendant 5 min.
**Impact** : features gold en retard sur le temps réel.

1. Pic ponctuel après `make seed` ou un redémarrage : normal, le retard doit décroître (panneau « Retard Kafka (offsets) »).
2. Retard croissant : le débit Spark est insuffisant. Réduire la vitesse du simulateur (`SIM_DAYS_PER_SEC` dans `.env`) ou augmenter `MAX_OFFSETS_PER_TRIGGER` et la mémoire de `streaming` (`docker-compose.yml`).

### SensorFaultRateHigh

**Signal** : plus de 4 % des lignes silver marquées en défaut (bloqué, pic, hors bornes), en moyenne sur 2 min.
**Calibrage** : ≈ 0,6 % au nominal (`FAULT_RATE=0.05`), 6 à 10 % avec `make demo-faults`.
**Impact** : les lignes en défaut sont exclues/imputées ; la qualité des features baisse.

1. Dashboard *Qualité capteurs*, panneaux « Lignes silver signalées par type » et « Pannes injectées par type » : quel type de défaut ?
2. Démo : `FAULT_RATE` est-il élevé ? (`docker compose exec simulator env | grep FAULT`). `make demo` rétablit le nominal ; l'alerte se résout en ≈ 2 min.
3. Données réelles : isoler les capteurs concernés dans la table silver (`sensor_id` avec `n_faults > 0`) et les signaler au terrain.

### SensorQualityLow

**Signal** : score qualité moyen silver < 0,5 pendant 5 min (nominal CAF ≈ 0,6–0,72).
**Impact** : les prédictions reposent sur beaucoup de valeurs imputées.

1. Même diagnostic que [SensorFaultRateHigh](#sensorfaultratehigh).
2. Vérifier les valeurs manquantes (panneau « Ratio lignes en défaut / incomplètes ») : une hausse brutale signale une perte de capteurs plutôt que des défauts.

### ModelNotLoaded

**Signal** : aucun worker de l'API n'a de modèle chargé pendant 2 min ; `/ready` renvoie 503.
**Impact** : `/predict` renvoie 503.

1. `curl localhost:5000/health` : MLflow est-il joignable ?
2. Le modèle `agrosense-yield` a-t-il l'alias `champion` ? UI MLflow → *Models*. Sinon : `make train`.
3. `make logs S=api` : erreur de téléchargement de l'artefact → vérifier `mlflow` puis `minio`.
4. L'API relit l'alias toutes les 30 s (`MODEL_POLL_SECONDS`) : aucun redémarrage nécessaire une fois la cause corrigée.

### ApiHighErrorRate

**Signal** : plus de 5 % de réponses 5xx sur 5 min.
**Impact** : clients en erreur.

1. Coïncide avec [ModelNotLoaded](#modelnotloaded) ? Traiter celle-ci d'abord (503).
2. Sinon `make logs S=api` : trace Python. Un modèle promu récemment est le suspect n°1 → rétablir l'alias `champion` sur la version précédente dans MLflow (l'API suit en ≤ 30 s).

### ApiHighLatency

**Signal** : p95 de `/predict*` > 250 ms pendant 5 min (référence mesurée : voir `make bench`).
**Impact** : SLO de latence non tenu.

1. Dashboard *Infra conteneurs* : CPU de `api` bridé (panneau « CPU throttling ») ? → augmenter `cpus` ou le nombre de workers gunicorn.
2. Gros lots sur `/predict/batch` : comparer les débits par endpoint (panneau « Requêtes par endpoint / statut »).
3. Hôte saturé par Spark : voir [ContainerMemoryNearLimit](#containermemorynearlimit) et le CPU hôte.

### FeatureDrift

**Signal** : pour une feature, |Δmoyenne| entre les 500 dernières requêtes et l'entraînement > 1 écart-type d'entraînement, pendant 3 min.
**Impact** : le modèle extrapole ; l'erreur réelle risque d'augmenter.

1. Dashboard *Inférence* : quelle feature dérive ? Dérive simulée (`LOADGEN_DRIFT=1`) ou réelle ?
2. Dérive réelle et durable : réentraîner sur les données récentes (`make train`) puis comparer le RMSE au `champion` avant promotion.
3. Dérive due à un capteur (une seule feature capteur) : traiter comme un problème de qualité, pas de modèle.

### ContainerMemoryNearLimit

**Signal** : la mémoire RSS d'un service dépasse 90 % de sa limite pendant 5 min (le cache disque est exclu).
**Impact** : risque d'arrêt par l'OOM-killer (`Exited 137`).

1. Dashboard *Infra conteneurs* → « Mémoire RSS / limite » : quel service ?
2. Spark (`streaming`, `training`) : ajuster `--driver-memory` (`PYSPARK_SUBMIT_ARGS`) ou `deploy.resources.limits.memory` dans `docker-compose.yml` (somme des limites ≈ 7,5 Go pour 8 Go).
3. Fuite (croissance continue) : `docker compose restart <service>` en palliatif et ouvrir un ticket.

### HostDiskAlmostFull

**Signal** : moins de 10 % d'espace libre sur `/` ou `/var/lib/docker` pendant 10 min.
**Impact** : MinIO, Redpanda et Postgres échouent en écriture.

1. `docker system df` : images et cache de build sont souvent les plus gros → `docker builder prune -f`, `docker image prune -f`.
2. Lac : `make ls-lake`. Bronze est rejouable depuis la source ; sur AWS une règle de cycle de vie l'archive puis l'expire.
3. Rétention Prometheus : 7 jours (`--storage.tsdb.retention.time`).

## Déploiement AWS

Infrastructure décrite dans `infra/terraform` (VPC, S3, ECR, EC2 + SSM, CloudWatch, budget) — voir
`docs/adr/0004-ec2-vs-ecs.md`. **Aucun `terraform apply` sans accord explicite** : le dépôt n'est
validé que par `terraform validate` en CI.

```bash
cd infra/terraform/envs/dev
cp terraform.tfvars.example terraform.tfvars   # adapter region, e-mails, budget
terraform init
terraform plan -out tfplan                       # relire avant tout apply
```

Accès à l'hôte, sans SSH ni port ouvert : `terraform output -raw ssm_shell`.
Grafana en local : `terraform output -raw grafana_tunnel` puis http://localhost:3000.
Les logs des conteneurs partent dans CloudWatch (`/agrosense-dev/containers`), les alarmes
CloudWatch (hôte, exceptions Python) et le budget notifient les adresses de `alert_emails`.
