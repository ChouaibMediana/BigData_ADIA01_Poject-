# Salah's Spark processing module

This module owns Spark configuration, Kafka consumption, transaction cleaning,
MLlib training/evaluation, streaming scores, and fraud-alert publication. It
does not implement the producer, MinIO service, Airflow, or dashboard.

## Contract

- Input: JSON messages from Kafka topic `transactions`, matching
  `ingestion/schemas/transaction_schema.json`.
- Output: Hudi upserts keyed by `transaction_id` at `HUDI_BASE_PATH`, and JSON
  alerts to Kafka topic `alertes`.
- `isFraud` is the training label only. `isFraud`, `isFlaggedFraud`, and account
  names are excluded from model features and from scored output.
- The fraud decision threshold is selected on the validation split to maximize
  F1, then stored in the model used by streaming. Risk levels are `HIGH` for a
  score at least `0.8`, `MEDIUM` for another predicted fraud, and `LOW`
  otherwise. Predicted frauds are published as alerts.
- The evaluation report compares Random Forest and Gradient-Boosted Trees and
  selects using validation fraud recall, then F1 and precision. It retains a
  naturally imbalanced, held-out test set for final metrics and reports
  training/validation recall and ROC-AUC gaps as overfitting checks. The
  training split targets 10 non-fraud examples per fraud example and applies
  class weights; validation and test retain the original class distribution.

## Lancement Docker (de bout en bout)

Prérequis : Docker Desktop. Placer le CSV PaySim dans `data/paysim.csv`
(ou générer un jeu synthétique de test : `python data/generate_sample_data.py 50000`).

```bash
# 1. Infrastructure : Kafka (+ création des topics) et cluster Spark
docker compose up -d --build

# 2. Entraînement RF + GBT -> modèle + rapport (une seule fois)
docker compose --profile train run --rm spark-train
#    rapport : volume spark_results -> /opt/adia/output/reports/evaluation.json

# 3. Scoring streaming Kafka -> Hudi + alertes (reste actif)
docker compose --profile streaming up -d spark-streaming
docker compose logs -f spark-streaming

# 4. Envoyer des transactions (500 par défaut, PRODUCER_LIMIT=2000 pour changer)
docker compose --profile producer run --rm producer

# 5. Voir les alertes publiées dans le topic `alertes`
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic alertes --from-beginning

# 6. Analytique Spark SQL sur les scores Hudi
docker compose --profile analytics run --rm spark-analytics

# Lire le rapport d'évaluation
docker compose run --rm --no-deps spark-master cat /opt/adia/output/reports/evaluation.json
```

## Structure du module (`processing/`)

- `spark_config/` : configuration Spark, dépendances Kafka/Hudi/S3A (`spark-defaults.conf`, `spark_session.py`).
- `cleaning/` : validation du schéma, déduplication, isolation des lignes invalides et ingénierie de features (`transformations.py`).
- `training/` : entraînement et comparaison Random Forest vs GBT (`train_model.py`).
- `prediction/` : scoring partagé, formatage des alertes, fenêtres temporelles, scoring batch (`scorer.py`) et requêtes Spark SQL (`spark_sql_analytics.py`).
- `streaming/` : consommation Kafka, détection en streaming, upsert Hudi, métriques fenêtrées, dead-letter et publication sur `alertes` (`score_transactions.py`).
- `tests/` : tests unitaires PySpark (`test_transformations.py`).

Tests unitaires :

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit --master 'local[2]' /opt/adia/processing/tests/test_transformations.py
```

Interfaces : Spark master http://localhost:8080 - Kafka hôte `localhost:9092`,
conteneurs `kafka:29092`. Le premier lancement télécharge les packages
Kafka/Hudi/S3A (cache dans le volume `spark_results`), prévoir quelques minutes.
Pour MinIO (Rida) : définir `S3_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY` et
`HUDI_BASE_PATH=s3a://<bucket>/<prefix>`.
Arrêt : `docker compose --profile streaming --profile train --profile producer down`.

## Qualité du modèle (vérifié sur PaySim réel)

Contrôle sur-/sous-apprentissage (échantillon aléatoire de 250k lignes du vrai PaySim) :
train ≈ validation ≈ test (écart de recall < 0.01, écart ROC-AUC ≈ 0), donc pas de
sur-apprentissage visible ni de sous-apprentissage. Features finales : montants/soldes,
variations de solde, `error_balance_orig/dest` (incohérences de solde, très
discriminantes sur PaySim) et `type`. `step` est retiré (proxy temporel de la simulation).
Relancer l'entraînement sur les 6,3 M de lignes via Docker pour les métriques finales du rapport.
