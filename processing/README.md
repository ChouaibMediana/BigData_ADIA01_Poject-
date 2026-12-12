# Salah's Spark processing module

This module owns Spark configuration, Kafka consumption, transaction cleaning,
MLlib training/evaluation, streaming scores, Spark SQL analytics, and
fraud-alert publication. It does not implement the producer, MinIO service,
Airflow, or dashboard.

## Contract

- Input: JSON messages from Kafka topic `transactions`, matching
  `ingestion/schemas/transaction_schema.json`, and raw PaySim CSV at
  `data/paysim.csv`.
- Host output folder: all generated files are written outside Docker in `./output/`:
  - `output/clean_data/paysim_clean/` (cleaned Parquet partitioned by `type`)
  - `output/clean_data/paysim_clean_preview.csv` (readable preview)
  - `output/reports/data_quality.json` (before/after data quality metrics)
  - `output/models/fraud/` (selected Spark MLlib `PipelineModel`)
  - `output/reports/evaluation.json` (Random Forest vs GBT metrics)
  - `output/fraud_scores/` (Apache Hudi upsert table keyed by `transaction_id`)
  - `output/window_metrics/` (tumbling 1-minute window fraud metrics)
  - `output/dead_letter/` (isolated malformed JSON and invalid transactions)
  - `output/reports/spark_sql_analytics.json` (Spark SQL KPI report)
- Kafka alerts: predicted frauds are published to topic `alertes` with
  `transaction_id`, `fraud_score`, `prediction` (`1`), `risk_level`
  (`HIGH` >= `0.8`, `MEDIUM` otherwise), and UTC ISO-8601 `detection_timestamp`.
- `isFraud` is the training label only. `isFraud`, `isFlaggedFraud`, and account
  names are excluded from model features and from scored output.

## Lancement Docker (de bout en bout)

Prérequis : Docker Desktop (worker configuré avec **4 cores / 4G RAM**).
Placer le CSV PaySim dans `data/paysim.csv`.

```bash
# 1. Infrastructure : Kafka (+ création des topics) et cluster Spark (4 cores / 4G)
docker compose up -d --build

# 2. Nettoyage du dataset PaySim -> ./output/clean_data + ./output/reports/data_quality.json
docker compose --profile clean run --rm spark-clean

# 3. Entraînement RF + GBT -> ./output/models/fraud + ./output/reports/evaluation.json
docker compose --profile train run --rm spark-train

# 4. Scoring streaming Kafka -> ./output/fraud_scores (Hudi) + topic alertes
docker compose --profile streaming up -d spark-streaming
docker compose logs -f spark-streaming

# 5. Envoyer des transactions (500 par défaut, PRODUCER_LIMIT=2000 pour changer)
docker compose --profile producer run --rm producer

# 6. Voir les alertes publiées dans le topic `alertes`
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic alertes --from-beginning

# 7. Analytique Spark SQL sur les scores Hudi -> ./output/reports/spark_sql_analytics.json
docker compose --profile analytics run --rm spark-analytics
```

## Structure du module (`processing/`)

- `spark_config/` : configuration Spark, connecteurs Kafka/Hudi/S3A pré-intégrés (`spark-defaults.conf`, `spark_session.py`).
- `cleaning/` : normalisation, validation typée avec raisons de rejet, drapeaux de qualité, déduplication et job batch (`transformations.py`, `clean_dataset.py`).
- `training/` : entraînement et comparaison Random Forest vs GBT (`train_model.py`).
- `prediction/` : scoring partagé, formatage des alertes, fenêtres temporelles, scoring batch (`scorer.py`) et requêtes Spark SQL (`spark_sql_analytics.py`).
- `streaming/` : consommation Kafka, détection en streaming, upsert Hudi, métriques fenêtrées, dead-letter et publication sur `alertes` (`score_transactions.py`).
- `tests/` : tests unitaires PySpark (`test_transformations.py`).

Tests unitaires :

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit --master 'local[2]' /opt/adia/processing/tests/test_transformations.py
```

Interfaces : Spark master http://localhost:8080, Spark worker http://localhost:8081,
Kafka hôte `localhost:9092`, conteneurs `kafka:29092`.
Pour MinIO (Rida) : définir `S3_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY` et
`HUDI_BASE_PATH=s3a://<bucket>/<prefix>`.
Arrêt : `docker compose --profile clean --profile train --profile streaming --profile analytics --profile producer down`.
