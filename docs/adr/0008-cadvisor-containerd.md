# ADR 0008 — cAdvisor lit les conteneurs via containerd

- Statut : accepté
- Date : 2026-12-02

## Contexte

Le dashboard *Infra conteneurs* et l'alerte `ContainerMemoryNearLimit` ont besoin de la mémoire et
du CPU par service. Avec le *containerd image store* (activé par défaut dans Docker Engine récent et
Docker Desktop), la factory Docker de cAdvisor ne trouve plus les couches et ne remonte aucun
conteneur.

## Options

| Option | Pour | Contre |
|---|---|---|
| **cAdvisor `v0.52.1` en mode containerd** (namespace `moby`) | fonctionne avec les deux stores d'images ; aucune dépendance au socket Docker | pas de labels Docker ni de compteurs réseau par conteneur ; chemin du socket containerd variable selon l'hôte |
| cAdvisor en mode Docker | labels natifs | ne fonctionne pas avec le containerd image store |
| `docker stats` exporté par un script | simple | outil maison, échantillonnage coûteux |

## Décision

cAdvisor avec `--docker=unix:///dev/null --containerd=<socket> --containerd-namespace=moby`,
métriques inutiles désactivées. Le socket se règle par `CADVISOR_CONTAINERD_SOCKET` (`.env`). Le
label `service` est reconstruit par Prometheus (*relabeling*) : label compose s'il est présent,
sinon nom de l'image. Le panneau réseau par conteneur est remplacé par le *throttling* CPU.

## Conséquences

- cAdvisor tourne en root avec l'hôte monté en lecture seule : exception documentée à la règle non-root.
- Le simulateur et `loadgen` partagent une image : leurs séries sont distinguées par le label compose quand il existe.
