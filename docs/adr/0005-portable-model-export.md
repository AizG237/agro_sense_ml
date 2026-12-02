# ADR 0005 — Export portable du modèle Spark ML, servi sans JVM

- Statut : accepté
- Date : 2026-12-01

## Contexte

Le modèle est un pipeline Spark ML (`Imputer → StringIndexer → VectorAssembler → GBTRegressor`)
entraîné avec MLlib. L'API doit répondre en quelques millisecondes, tenir dans 512 Mo et démarrer
vite. Charger un `PipelineModel` impose une JVM et une SparkSession dans chaque worker.

## Options

| Option | Pour | Contre |
|---|---|---|
| **Export JSON maison + évaluateur numpy** | aucune JVM ; p95 ≈ 10 ms mesuré ; image API légère ; même modèle exactement | code à maintenir ; limité aux étapes exportées |
| `mlflow.spark` dans l'API | standard MLflow | JVM par worker (≥ 1 Go) ; démarrage lent ; latence de la SparkSession |
| ONNX (`onnxmltools`) | format standard | conversion des GBT Spark partielle ; pas d'Imputer/StringIndexer ; dépendances lourdes |
| Réentraîner avec scikit-learn/LightGBM | serving trivial | contredit la stack imposée (MLlib) ; deux modèles à garder cohérents |

## Décision

Le job d'entraînement exporte le pipeline ajusté au format `agrosense-portable-gbt/1` (valeurs de
substitution de l'Imputer, libellés du StringIndexer, tous les nœuds des arbres, poids). Le module
`agrosense.portable` l'évalue en numpy. **La parité est vérifiée à chaque entraînement** sur le jeu
de validation (max |diff| journalisé dans MLflow, 4,4e-15 mesuré) et l'enregistrement échoue si
elle dépasse la tolérance. Le document est empaqueté en modèle `pyfunc` MLflow (`agrosense-yield`).

## Conséquences

- L'API n'importe ni pyspark ni Java ; 2 workers × 4 threads tiennent dans 512 Mo.
- Toute nouvelle étape du pipeline Spark doit être ajoutée à l'export et à l'évaluateur, sinon le
  test de parité échoue (c'est voulu).
