# Données — AgroSense ML

> **État** : le pipeline a été validé de bout en bout sur des **fixtures synthétiques au format
> identique** (`make fixtures`). Les archives réelles (`archive 1.zip` = CAF,
> `crop-yield-prediction-challenge.zip` = Kaggle) n'ont pas encore été traitées ; les seuils marqués
> *à recalibrer* devront l'être sur ces données. Aucun résultat sur fixtures n'a de valeur scientifique.

## 1. Sources

| Source | Contenu utilisé | Format brut | Rôle |
|---|---|---|---|
| **CAF** — Cook Agronomy Farm (WSU / USDA-ARS, Pullman, WA) | fichiers `Hourly/CAF*.txt` : humidité volumique `VW_{30,60,90,120,150}cm` (m³/m³) et température `T_{…}cm` (°C), une ligne par heure, `NA` = manquant | TSV : `Location, Date (MM/DD/YYYY), Time (H:00), VW_*, T_*` | flux capteurs temps réel |
| **Kaggle** — *Crop Yield Prediction Challenge* | `crop_yield_train.csv` (avec `yield_tpha`), `crop_yield_test.csv` (sans) | CSV : `soil_ph, soil_moisture, avg_temperature, total_rainfall, fertilizer_amount, pesticide_usage, sunlight_hours, nitrogen_content, phosphorus_content, potassium_content, irrigation_frequency, crop_type, region, season, harvest_date, field_id[, yield_tpha]` | parcelles, pratiques, cible |
| **NDVI** (simulé) | un passage tous les 5 jours par parcelle, 20 % de passages nuageux | généré par `agrosense.ndvi` | substitut de Sentinel-2 |

- Les archives se déposent dans `data/raw/` (git-ignoré, jamais commitées) ; le code lit soit
  l'arborescence extraite (`make data`), soit directement les `.zip`.
- Aucune donnée personnelle : identifiants de capteurs et de parcelles uniquement.

## 2. Hypothèses de modélisation

Les deux jeux de données ne partagent ni lieu ni date : leur association est une **hypothèse de
simulation explicite**, déterministe et documentée ici (`libs/agrosense/src/agrosense/mapping.py`).

| # | Hypothèse | Mise en œuvre |
|---|---|---|
| H1 | **Blé uniquement** | `crop_type == "Wheat"` (`simulator/datasets.py`) |
| H2 | Une parcelle = un capteur CAF | `sha256(field_id) mod n_capteurs` sur la liste triée : stable d'une exécution à l'autre |
| H3 | La saison Kaggle (2021) est projetée sur une **année CAF** | jour et mois conservés ; année tirée par hash parmi celles où le capteur a ≥ 50 % de données sur `[cutoff − 30 j, cutoff]`, sinon la mieux couverte (`low_coverage = true`) |
| H4 | Saison de 150 jours | `sowing = harvest − 150 j` |
| H5 | **Horizon de prévision 42 jours** | `cutoff = harvest − 42 j` : aucune feature n'utilise de donnée ≥ cutoff |
| H6 | NDVI logistique, revisite 5 j | montée logistique centrée à semis + 45 j, sénescence centrée à récolte − 20 j ; amplitude modulée par l'humidité (14 j), le stress thermique (T > 22 °C) et l'anomalie de rendement |
| H7 | Couplage NDVI ↔ rendement | `NDVI_YIELD_COUPLING` = 0,35 (`.env`) : la vigueur réelle est corrélée au rendement ; une **ablation sans NDVI** est journalisée à chaque entraînement pour mesurer ce que le modèle doit à cette hypothèse |

Conséquence : les performances mesurent la capacité de la chaîne à exploiter des signaux
plausibles, pas une validité agronomique de terrain.

## 3. Prétraitement CAF

1. **Parsing** (`caf.parse_hourly`) : renommage `VW_30cm → vw_30`, horodatage local naïf, doublons supprimés.
2. **Passage à 15 min** (`caf.upsample_15min`) : interpolation linéaire **uniquement entre deux
   heures valides consécutives** ; un trou horaire reste un trou (on n'invente pas de données).
3. **Pannes synthétiques** (`agrosense.faults`), en plus des manquants réels, tirées par
   (capteur, jour) avec la probabilité `FAULT_RATE` (0,05 par défaut, 0,6 avec `make demo-faults`) ;
   générateur à graine fixe, donc reproductible :

| Type | Effet | Durée |
|---|---|---|
| `stuck` | valeur figée | 1–3 j |
| `drift` | dérive d'étalonnage linéaire | 2–5 j |
| `spike` | valeur aberrante isolée (± 0,25 m³/m³ ou ± 15 °C) | 15 min |
| `gap` | perte de transmission, toutes mesures | 6–48 h |
| `out_of_range` | valeurs sentinelles (−999, 9,99, 99,9) | 1–12 h |

Chaque message porte le type injecté (`injected_fault`), ce qui permet de mesurer le rappel du QC
(dashboard *Qualité capteurs*).

## 4. Contrôle qualité et imputation (silver)

Même code en streaming (état JSON par capteur dans le state store Spark) et en batch
(`agrosense.quality.process_sensor_batch`).

**Drapeaux** (masque de bits par mesure, colonne `<m>_flag`) :

| Bit | Drapeau | Règle (valeurs par défaut de `QCConfig`) |
|---|---|---|
| 1 | `missing` | valeur absente |
| 2 | `out_of_range` | VW hors [0 ; 0,60] m³/m³, T hors [−30 ; 50] °C |
| 4 | `stuck` | même valeur répétée ≥ N pas de 15 min ; N croît avec la profondeur (VW : 96 → 192, T : 48 → 192) car les couches profondes sont naturellement plates — *à recalibrer sur CAF réel* |
| 8 | `spike` | saut > 0,08 m³/m³ ou > 6 °C par rapport à la dernière valeur valide de moins d'1 h |

**Imputation** (colonne `<m>_imp`, première règle applicable) :

| Code | Méthode | Condition |
|---|---|---|
| 1 | report de la dernière valeur | trou ≤ 1 h |
| 2 | interpolation linéaire | deux voisins connus, trou ≤ 6 h |
| 3 | inter-profondeurs | moyenne des autres profondeurs valides + décalage par profondeur appris (EWMA, α = 0,05) |
| 0 | aucune | laissé manquant : compté dans `missing_rate`, imputé par l'`Imputer` du modèle |

`quality_score` = 1 − (mesures drapeautées / 10) par ligne. Calibrage des alertes sur la démo : voir
`docs/PROGRESS.md` (P2) et `docs/runbook.md`.

## 5. Schémas

### Topics (JSON, une valeur = un évènement)

| Topic | Clé | Champs |
|---|---|---|
| `sensors.raw` | `sensor_id` | `sensor_id`, `event_time` (ISO), `vw_30 … vw_150`, `t_30 … t_150` (null = manquant), `injected_fault` |
| `satellite.ndvi` | `field_id` | `field_id`, `sample_id`, `event_time`, `ndvi` (null si nuage), `cloud` |

### Lac (Parquet, MinIO / S3)

| Chemin | Grain | Colonnes principales |
|---|---|---|
| `bronze/sensors` (partitionné par `event_date`) | 1 message | champs bruts + `kafka_partition`, `kafka_offset`, `ingest_time`, `raw_flags` (manquant / hors bornes, sans état) |
| `bronze/ndvi` | 1 message | champs bruts + `ingest_time` |
| `silver/sensors` | 1 capteur × 15 min | `<m>_raw`, `<m>` (nettoyée/imputée), `<m>_flag`, `<m>_imp` pour les 10 mesures ; `n_missing`, `n_faults`, `n_imputed`, `imputed`, `quality_score` |
| `silver/ndvi` | 1 passage | `ndvi` validé, `cloud` |
| `gold/features_7d`, `gold/features_30d` | 1 parcelle (`parcel_id` = capteur) × fenêtre glissante (pas 1 j) | `window_start`, `window_end` ; pour `vw_30`, `vw_60`, `t_30`, `vw_profile` : `mean`, `std`, `min`, `max`, `slope` ; **colonnes qualité** `gdd_t30`, `missing_rate`, `fault_count`, `imputed_rate`, `quality_mean`, `n_obs` |
| `reference/samples.parquet` | 1 saison-parcelle de blé | features Kaggle, `yield_tpha`, `split`, `sample_id` (hash stable) |
| `reference/catalog.parquet` | idem | `sensor_id`, `caf_year`, `sowing_caf`, `cutoff_caf`, `harvest_caf`, `coverage`, `low_coverage` |
| `reference/sensor_daily.parquet` | capteur × jour | moyennes `vw_30`, `t_30`, disponibilité |
| `reference/ndvi_archive.parquet` | passage NDVI | rejoué sur `satellite.ndvi` |
| `reference/drift_reference.json` | feature | moyenne et écart-type d'entraînement (dérive en ligne) |
| `reference/serving_features.parquet` | saison-parcelle | features au cutoff, utilisées par `loadgen` |

## 6. Table d'entraînement

Une ligne par saison-parcelle de blé labellisée, observée au **cutoff** :

| Groupe | Colonnes | Disponibilité au cutoff |
|---|---|---|
| Statiques Kaggle | `soil_ph`, `soil_moisture`, `fertilizer_amount`, `pesticide_usage`, `nitrogen_content`, `phosphorus_content`, `potassium_content`, `irrigation_frequency` ; catégorielles `region`, `season` | connues au semis |
| Capteurs | 2 × 26 colonnes gold : fenêtres 7 j et 30 j dont `window_end` = cutoff | strictement avant le cutoff |
| NDVI | `ndvi_last`, `ndvi_max`, `ndvi_mean`, `ndvi_slope_20d`, `ndvi_n_valid`, `ndvi_days_since_last` | passages strictement avant le cutoff |
| **Exclues** | `avg_temperature`, `total_rainfall`, `sunlight_hours` | agrégats de toute la saison = **fuite temporelle** ; seulement testées en ablation |

Cible : `yield_tpha` (t/ha). Les manquants sont imputés par la médiane (`Imputer`) ; l'API accepte
des features absentes et renvoie la liste de celles qu'elle a imputées.

## 7. Protocole d'évaluation

- **Validation croisée groupée par `field_id`** (5 plis, hash stable) : une parcelle n'est jamais
  à la fois en entraînement et en validation.
- **Baseline** : moyenne de la cible du pli d'entraînement. L'alias `champion` n'est posé que si le
  RMSE CV du GBT est strictement inférieur.
- **Ablations** journalisées : sans NDVI, sans capteurs, statiques seules, avec agrégats « fuyants ».
- **Robustesse** : modèle du pli 0, features capteurs de ses échantillons recalculées depuis le CAF
  brut avec 0 / 10 / 30 / 50 % de pannes injectées, avec et sans couche QC ; courbe RMSE journalisée.
- **Dérive** : `drift_reference.json` conserve moyenne et écart-type d'entraînement ; l'API compare
  les 500 dernières requêtes (alerte `FeatureDrift` si |Δ| > 1 écart-type).

## 8. Fixtures

`scripts/make_fixtures.py` génère 6 capteurs CAF (2012–2013, ≈ 46 % de manquants comme CAF) et un
CSV Kaggle multi-cultures au format exact. Utilisées par la CI et pour tester sans les données
réelles : `make fixtures` puis `RAW_DATA_DIR=./data/fixtures` dans `.env`.

## 9. Rejouer sur données réelles

```bash
cp ~/Téléchargements/"archive 1.zip" ~/Téléchargements/crop-yield-prediction-challenge.zip data/raw/
sed -i 's#^RAW_DATA_DIR=.*#RAW_DATA_DIR=./data/raw#' .env
make clean && make up && make seed && make train
```

Puis recalibrer les seuils `stuck` (section 4) et les seuils d'alerte qualité à partir du
dashboard *Qualité capteurs* avec `FAULT_RATE=0`.
