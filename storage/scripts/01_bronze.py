import os
from typing import Optional
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    concat,
    concat_ws,
    current_timestamp,
    date_format,
    lit,
    sha2,
    substring,
)
from storage.hudi.spark_s3a_session import get_spark_session
from storage.hudi.schemas import TRANSACTION_SCHEMA
from storage.hudi.hudi_config import PATHS

def write_to_bronze(df: DataFrame, mode: str = "append") -> None:
    bronze_df = df.withColumn("bronze_loaded_at", current_timestamp())
    (
        bronze_df.write
        .mode(mode)
        .parquet(PATHS["bronze_transactions"])
    )
    print(f"[BRONZE] Wrote raw batch (mode={mode}) to {PATHS['bronze_transactions']}")

def load_paysim_csv(
    spark: SparkSession,
    csv_path: str = "/opt/adia/data/paysim.csv",
    limit_rows: Optional[int] = None,
) -> DataFrame:
    raw_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(csv_path)
    )

    if limit_rows:
        raw_df = raw_df.limit(limit_rows)

    # Deterministic, collision-free ID across all partitions and re-runs
    row_hash = sha2(
        concat_ws(
            "|",
            col("step").cast("string"),
            col("type").cast("string"),
            col("amount").cast("string"),
            col("nameOrig").cast("string"),
            col("oldbalanceOrg").cast("string"),
            col("newbalanceOrig").cast("string"),
            col("nameDest").cast("string"),
            col("oldbalanceDest").cast("string"),
            col("newbalanceDest").cast("string"),
            col("isFraud").cast("string"),
            col("isFlaggedFraud").cast("string"),
        ),
        256,
    )

    enriched_df = (
        raw_df
        .withColumn("step", col("step").cast("long"))
        .withColumn("transaction_id", concat(lit("TXN_"), substring(row_hash, 1, 24)))
        .withColumn(
            "ingestion_timestamp",
            date_format(current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
        )
    )

    ordered_cols = [field.name for field in TRANSACTION_SCHEMA.fields]
    return enriched_df.select(*ordered_cols)


def create_mock_paysim_batch(spark: SparkSession) -> DataFrame:
    """Fallback synthetic batch (includes 2 invalid rows for Quarantine testing)."""
    data = [
        ("TXN_00000001", 1, "TRANSFER", 5000.0,  "C12345", 8000.0,  3000.0, "M45678", 1000.0, 6000.0,  "2026-12-18T10:00:00Z", 1, 0),
        ("TXN_00000002", 1, "CASH_OUT", 1250.5,  "C22222", 2000.0,  749.5,  "C33333", 500.0,  1750.5,  "2026-12-18T10:01:00Z", 0, 0),
        ("TXN_00000003", 2, "PAYMENT",  320.0,   "C44444", 1000.0,  680.0,  "M55555", 0.0,    0.0,     "2026-12-18T10:02:00Z", 0, 0),
        ("TXN_00000004", 2, "TRANSFER", 95000.0, "C66666", 95000.0, 0.0,    "C77777", 0.0,    95000.0, "2026-12-18T10:03:00Z", 1, 1),
        # Invalid rows (will be quarantined in Silver)
        ("TXN_BAD_0001", 2, "TRANSFER", -100.0,  "C88888", 500.0,   600.0,  "C99999", 0.0,    0.0,     "2026-12-18T10:04:00Z", 0, 0),
        ("TXN_BAD_0002", 3, None,       450.0,   "C11111", 500.0,   50.0,   "M11111", 0.0,    0.0,     "2026-12-18T10:05:00Z", 0, 0),
    ]
    return spark.createDataFrame(data, schema=TRANSACTION_SCHEMA)

if __name__ == "__main__":
    spark = get_spark_session("ADIA01-Bronze-Writer")
    try:
        csv_path = os.getenv("PAYSIM_PATH", "/opt/adia/data/paysim.csv")
        if not os.path.exists(csv_path):
            raise FileNotFoundError(
                f"[BRONZE] Dataset not found at {csv_path}. Place paysim.csv in ./data/."
            )
        limit_env = os.getenv("BRONZE_LIMIT_ROWS")
        limit_rows = int(limit_env) if limit_env else None
        write_mode = os.getenv("BRONZE_WRITE_MODE", "overwrite")
        print(f"[BRONZE] Loading {csv_path} (limit_rows={limit_rows})...")
        df = load_paysim_csv(spark, csv_path=csv_path, limit_rows=limit_rows)
        write_to_bronze(df, mode=write_mode)
    finally:
        spark.stop()