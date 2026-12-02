# ADR 0006 — MinIO compilé depuis les sources

- Statut : accepté
- Date : 2026-12-01

## Contexte

Le lac local doit être compatible S3 pour que le code soit identique en local et sur AWS. Fin 2025,
MinIO a cessé de distribuer des images de l'édition communautaire (`minio/minio` retiré de Docker
Hub, plus de binaires publiés). La spécification exige des images épinglées et non-root.

## Options

| Option | Pour | Contre |
|---|---|---|
| **Build depuis le tag `RELEASE.2025-04-22T22-12-26Z`** | version connue et épinglée ; runtime distroless non-root ; aucune dépendance à un registre tiers | build Go de quelques minutes ; plus de correctifs amont pour cette édition |
| Image d'un registre tiers ou miroir | rapide | provenance invérifiable, contraire à la politique de sécurité |
| SeaweedFS / Garage | maintenus | autre outil à apprendre ; compatibilité S3A et `mc` à revalider |
| LocalStack S3 | émule AWS | pas pensé pour des volumes persistants ; licence/limites selon les versions |

## Décision

`infra/minio/Dockerfile` (multi-étapes) clone et compile `minio` et `mc` aux tags épinglés avec
`golang:1.24.2-bookworm`. Deux cibles : `server` (distroless `static-debian12:nonroot`, UID 65532,
sans shell) et `mc` (Debian slim, UID 1000, pour le job `minio-init`). Le job crée les buckets et un
compte applicatif à privilèges minimaux (`infra/init/minio-app-policy.json`) ; les services
n'utilisent jamais le compte root.

## Conséquences

- `MINIO_IMAGE` dans `.env` permet de pointer vers une image fournie par ailleurs.
- MinIO reste purement local : sur AWS, S3 le remplace (seul `S3_ENDPOINT_URL` change).
- Licence AGPLv3 inchangée (binaire non modifié, usage interne).
