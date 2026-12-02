# ADR 0004 — Une instance EC2 (Docker Compose) plutôt qu'ECS/EKS

- Statut : accepté
- Date : 2026-12-02

## Contexte

La cible AWS doit héberger la même pile que le poste local : Redpanda, Spark Structured Streaming,
MinIO ou S3, MLflow avec Postgres, l'API et l'observabilité. Le budget est celui d'un projet
étudiant (alerte budget à 80 USD/mois), l'équipe est réduite, et la démonstration doit être
identique en local et sur le cloud.

## Options

| Option | Pour | Contre |
|---|---|---|
| **EC2 + Docker Compose** | même `docker-compose.yml` qu'en local ; un seul hôte à surveiller ; ≈ 78 USD/mois en continu à Paris (t3.large ≈ 69 + 40 Go gp3 ≈ 4 + IPv4 publique ≈ 3,6 + S3/ECR/CloudWatch ≈ 2, détail dans `docs/architecture.md`), ≈ 0,10 USD par heure de démo | pas de haute disponibilité ; mise à l'échelle verticale uniquement |
| ECS Fargate | pas d'hôte à gérer ; mise à l'échelle par service | réécriture en task definitions ; Spark et Redpanda (stateful) mal adaptés à Fargate ; Fargate plus cher à mémoire égale ; ALB ≈ 18 USD/mois |
| EKS | standard industriel | plan de contrôle seul ≈ 73 USD/mois ; complexité sans rapport avec le périmètre |

## Décision

Une instance **EC2 t3.large** (8 Go, la mémoire mesurée nécessaire à la pile) dans un sous-réseau
public **sans aucune règle entrante**. Administration par **SSM Session Manager** (pas de clé SSH,
pas de bastion), accès aux UIs par tunnel SSM. Pas de passerelle NAT (≈ 33 USD/mois) : l'instance
sort par l'Internet Gateway, et le trafic S3 passe par un endpoint Gateway (gratuit).

Les services gérés remplacent ce qui est sans état ou coûteux à opérer : S3 au lieu de MinIO pour
le lac et les artefacts, ECR pour les images, CloudWatch Logs pour les journaux des conteneurs
(driver `awslogs`), un budget AWS pour la dépense.

## Conséquences

- Point unique de défaillance accepté ; atténué par l'alarme `StatusCheckFailed_System` qui
  déclenche la récupération automatique EC2, et par des données durables hors de l'hôte (S3).
- `create_instance = false` permet de provisionner stockage, registre, monitoring et budget sans
  coût de calcul.
- Trivy signale l'IP publique (AWS-0164) et la sortie 0.0.0.0/0 sur 80/443 (AWS-0104) : risques
  acceptés et documentés dans `.trivyignore`.
- Évolution naturelle : managed Kafka (MSK Serverless) et EMR Serverless pour Spark si la charge
  dépasse un hôte.
