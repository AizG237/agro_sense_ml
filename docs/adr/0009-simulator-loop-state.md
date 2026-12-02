# ADR 0009 — Fichier d'état pour la boucle du simulateur live

- Statut : accepté
- Date : 2026-12-02

## Contexte

`make demo` rejoue en accéléré (`SIM_DAYS_PER_SEC`) une plage CAF finie, en boucle (`SIM_LOOP=1`)
pour que les dashboards restent vivants. Spark applique un *watermark* sur le temps d'évènement :
toute donnée plus ancienne que le watermark est ignorée. Or `make demo-faults` recrée le conteneur
du simulateur ; sans mémoire, il recommencerait au début de la plage, sous le watermark, et le
pipeline n'afficherait plus rien.

## Options

| Option | Pour | Contre |
|---|---|---|
| **État persistant `reference/live_state.json` + décalage par tour** | reprise exacte après redémarrage ; temps d'évènement toujours croissant | fichier d'état à gérer ; dates « futures » dans le lac |
| Réinitialiser les checkpoints Spark à chaque démo | simple | perte de l'exactly-once ; incompatible avec une démo continue |
| Horodater en temps réel de réception | trivial | contredit le traitement en temps d'évènement exigé |

## Décision

Chaque tour est décalé en temps d'évènement d'un multiple entier de la longueur de la plage, et le
simulateur reprend après le dernier évènement publié, enregistré dans le bucket `reference`
(`live_state.json`). `make clean` efface cet état avec le reste.

## Conséquences

- Redémarrer ou changer `FAULT_RATE` ne republie jamais sous le watermark.
- Les dates décalées sont postérieures à toutes les dates de coupure de l'entraînement : elles
  n'entrent jamais dans la table d'entraînement (vérifié par la jointure catalogue ↔ gold).
- Après une longue démo, le décalage devient grand (≈ 19 000 jours observés après 2 h) : sans effet
  fonctionnel, mais visible dans les dates du lac.
