# ADIA-01 — Storage & Lakehouse Layer (MinIO + PySpark + Apache Hudi)

**Owner:** Rida Mellouki  
**Scope:** Object Storage Infrastructure (MinIO), Medallion Architecture (Bronze / Silver / Gold), ACID Table Management (Apache Hudi), Data Quality & Quarantine, and Pre-Computed BI KPIs.

---

## 1. Architecture Overview

This module implements a **Medallion Lakehouse Architecture** on S3-compatible object storage (**MinIO**), powered by **Apache Spark 3.5.3** and **Apache Hudi 0.15.0**.

```text
Raw Data (Kafka / PaySim CSV)
        │
        ▼
┌──────────────────────────────────────────────────────────┐
│ BRONZE LAYER  (s3a://bronze/transactions/)               │
│ • Format: Raw Parquet (Append-Only, Immutable)           │
│ • Purpose: Full audit trail + bronze_loaded_at metadata  │
└───────────────────────────┬──────────────────────────────┘
                            │
                            ▼
┌──────────────────────────────────────────────────────────┐
│ SILVER LAYER  (s3a://silver/transactions_hudi/)          │
│ • Format: Apache Hudi — Merge-on-Read (MoR)              │
│ • Operations: Upsert & Deduplication (transaction_id)    │
│ • Partitioning: Hive-style by `type`                     │
│ • Data Quality: Invalid rows → s3a://silver/quarantine/  │
└───────────────────────────┬──────────────────────────────┘
                            │
                            ▼
┌──────────────────────────────────────────────────────────┐
│ GOLD LAYER  (s3a://gold/*)                               │
│ • Format: Apache Hudi — Copy-on-Write (CoW)              │
│ • Tables: fraud_summary, fraud_by_type,                  │
│           time_series, risk_levels                       │
│ • Purpose: Fast columnar reads for BI dashboards         │
└──────────────────────────────────────────────────────────┘
```

### Why Two Hudi Table Types?
* **Silver (`MERGE_ON_READ`)**: Optimized for frequent streaming/micro-batch upserts and record-level deduplication (`recordkey = transaction_id`, `precombine = ingestion_timestamp`) with low write latency and inline compaction every 3 commits.
* **Gold (`COPY_ON_WRITE`)**: Optimized for read-heavy BI dashboards (Grafana / Superset) that need fast columnar Parquet scans without merge overhead at query time.

---

## 2. Project Structure

```text
storage/
├── data/                         # Local datasets (gitignored, e.g., paysimdataset.csv)
├── hudi/
│   ├── spark_s3a_session.py      # SparkSession configured for MinIO (S3A) + Hudi
│   ├── schemas.py                # Enforced PySpark schemas (Bronze, Silver, Quarantine)
│   └── hudi_config.py            # Centralized Hudi MoR/CoW options & S3A paths
├── minio/
│   ├── docker-compose.minio.yml  # MinIO server, bucket initializer, and Spark runner
│   ├── .env.example              # Environment variable template
│   └── bucket_policies/          # MinIO bucket configuration
├── scripts/
│   ├── 01_bronze.py              # Raw ingestion into Bronze Parquet
│   ├── 02_silver.py              # Validation, Quarantine routing, and Hudi MoR upserts
│   └── 03_gold.py                # 4 BI KPI aggregations into Gold Hudi CoW tables
└── README.md
```

---

## 3. Quick Start (Infrastructure)

### Step 1: Configure Environment & Start Containers
From the `storage/minio` directory:

```bash
# 1. Create your local .env file (first time only)
cp .env.example .env

# 2. Start MinIO and the Spark runner container
docker compose -f docker-compose.minio.yml up -d
```

* **MinIO Web Console:** `http://localhost:9001`
* **S3A API Endpoint (inside Docker network):** `http://minio:9000`
* **Default Credentials:** `minioadmin` / `minioadmin123` *(defined in `.env`)*

*(Note: The first `spark-submit` downloads Hudi and Hadoop-AWS JARs into a persistent Docker volume `spark_ivy_cache`. All subsequent runs start in ~1 second.)*

### Step 2: Stop Containers Safely
```bash
docker compose -f docker-compose.minio.yml down
```
> **Important:** Do **not** pass `-v` to `docker compose down`, or Docker will delete your `minio_data` and `spark_ivy_cache` volumes.

---

## 4. Running the Medallion Pipeline

*(Optional: Place `paysimdataset.csv` inside `storage/data/` for real data. If not present, `01_bronze.py` automatically falls back to a synthetic mock batch.)*

Execute the three stages in order from `storage/minio`:

### 1. Bronze Layer (Raw Ingestion)
```bash
docker exec -it adia01-spark-runner /opt/spark/bin/spark-submit \
  --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  storage/scripts/01_bronze.py
```

### 2. Silver Layer (Cleaning, Quarantine & Hudi MoR Upsert)
```bash
docker exec -it adia01-spark-runner /opt/spark/bin/spark-submit \
  --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  storage/scripts/02_silver.py
```
*Validates data quality rules, routes invalid rows to Quarantine, upserts clean rows into Hudi MoR, and verifies in-place deduplication on `transaction_id`.*

### 3. Gold Layer (BI KPI Aggregations — Hudi CoW)
```bash
docker exec -it adia01-spark-runner /opt/spark/bin/spark-submit \
  --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  storage/scripts/03_gold.py
```

---

## 5. Teammate Integration Guide (ML, Streaming & BI)

### Lakehouse Paths Contract
| Layer | Table / Purpose | Format | S3A Path | Primary Consumer |
| :--- | :--- | :--- | :--- | :--- |
| **Bronze** | Raw Transactions | Parquet (Append) | `s3a://bronze/transactions/` | Audit / Replay |
| **Silver** | Clean Transactions | Hudi MoR (Upsert) | `s3a://silver/transactions_hudi/` | **ML & Feature Engineering** |
| **Silver** | Dead-Letter / Invalid | Parquet (Append) | `s3a://silver/quarantine/` | Data Quality Monitoring |
| **Gold** | Global Fraud Summary | Hudi CoW | `s3a://gold/fraud_summary/` | **BI Dashboards** |
| **Gold** | Fraud by Type | Hudi CoW | `s3a://gold/fraud_by_type/` | **BI Dashboards** |
| **Gold** | Hourly Time Series | Hudi CoW | `s3a://gold/time_series/` | **BI Dashboards** |
| **Gold** | Amount Risk Tiers | Hudi CoW | `s3a://gold/risk_levels/` | **BI Dashboards** |

### How to Read Silver / Gold in Python (ML & Analytics)
No manual S3A or Hudi configuration is needed—import the pre-configured session and paths directly:

```python
from storage.hudi.spark_s3a_session import get_spark_session
from storage.hudi.hudi_config import PATHS

spark = get_spark_session("ADIA01-ML-Pipeline")

# Read clean, deduplicated Silver table (Hudi MoR)
silver_df = spark.read.format("hudi").load(PATHS["silver_transactions"])
silver_df.show(5)

# Read Gold KPIs (Hudi CoW)
gold_summary = spark.read.format("hudi").load(PATHS["gold_fraud_summary"])
```

### How to Run Your Own Script Inside the Spark Container
Use the same `adia01-spark-runner` container so you reuse the cached Hudi + S3A JARs:

```bash
docker exec -it adia01-spark-runner /opt/spark/bin/spark-submit \
  --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  path/to/your_script.py
```

### Important Notes for Teammates
* **Class Imbalance (ML):** Silver preserves the true real-world PaySim fraud distribution (~0.13% fraud) so Gold BI KPIs remain accurate. Apply class weights or undersampling strictly inside the ML training split (after chronological train/test splitting).
* **Schema Contract (Kafka Producer):** Incoming JSON records must include `transaction_id` (unique string, used as Hudi record key) and `ingestion_timestamp` (ISO-8601 string, used as Hudi precombine key) alongside the standard PaySim columns (`step`, `type`, `amount`, `nameOrig`, `oldbalanceOrg`, `newbalanceOrig`, `nameDest`, `oldbalanceDest`, `newbalanceDest`, `isFraud`, `isFlaggedFraud`).