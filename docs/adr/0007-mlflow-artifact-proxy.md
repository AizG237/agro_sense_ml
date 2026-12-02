# ADR 0007 — Serveur MLflow mandataire des artefacts (`--serve-artifacts`)

- Statut : accepté
- Date : 2026-12-01

## Contexte

MLflow 2.17.2 stocke les runs et le registre dans Postgres 16 et les artefacts dans un objet
S3/MinIO. L'entraînement écrit des artefacts ; l'API télécharge le modèle `champion`. Par défaut,
chaque client MLflow accède directement au stockage objet et doit donc en avoir les identifiants.

## Options

| Option | Pour | Contre |
|---|---|---|
| **Proxy d'artefacts** (`--serve-artifacts --artifacts-destination s3://mlflow/artifacts`) | seul le serveur MLflow a les identifiants objet ; l'API et le training ne connaissent que `MLFLOW_TRACKING_URI` | tout le trafic d'artefacts passe par le serveur (sans importance aux volumes du projet) |
| Accès direct à S3 | moins de sauts | identifiants objet distribués à l'API exposée ; surface d'attaque plus large |

## Décision

Serveur MLflow mandataire, 2 workers, non-root (UID 10001), healthcheck sur `/health`. L'API n'a
**aucun** identifiant de stockage. Le modèle est référencé par alias (`models:/agrosense-yield@champion`),
relu toutes les 30 s (`MODEL_POLL_SECONDS`) ; l'alias n'est déplacé que si le RMSE de validation
croisée bat la baseline moyenne.

## Conséquences

- Promotion et retour arrière se font en déplaçant l'alias dans MLflow, sans redéploiement.
- Dépendances épinglées (`sqlalchemy==2.0.36`, `alembic==1.13.3`) : SQLAlchemy 2.1 casse MLflow 2.17.
- MLflow 2.17.2 porte des CVE corrigées seulement en 3.x : service non exposé hors de 127.0.0.1,
  montée de version suivie dans l'ADR 0010.
