from pyspark.sql import DataFrame
from pyspark.sql.functions import col, current_timestamp, lit, when
from storage.hudi.spark_s3a_session import get_spark_session
from storage.hudi.schemas import TRANSACTION_SCHEMA
from storage.hudi.hudi_config import get_silver_mor_options, PATHS
from typing import Tuple

def split_valid_and_quarantine(df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Separates clean transactions from invalid rows with an explicit error_reason"""
    error_cond = (
        when(col("transaction_id").isNull(), lit("NULL_TRANSACTION_ID"))
        .when(col("amount").isNull() | (col("amount") <= 0), lit("INVALID_AMOUNT"))
        .when(col("type").isNull(), lit("NULL_TRANSACTION_TYPE"))
    )
    tagged_df = df.withColumn("error_reason", error_cond)
    valid_df = (
        tagged_df.filter(col("error_reason").isNull())
        .drop("error_reason")
        .withColumn("silver_processed_at", current_timestamp())
    )
    quarantine_df = (
        tagged_df.filter(col("error_reason").isNotNull())
        .withColumn("quarantined_at", current_timestamp())
    )
    return valid_df, quarantine_df


def upsert_to_silver(df: DataFrame) -> None:
    """Routes invalid rows to Quarantine and upserts valid rows into Hudi MoR Silver."""
    valid_df, quarantine_df = split_valid_and_quarantine(df)
    bad_count = quarantine_df.count()
    if bad_count > 0:
        quarantine_df.write.mode("append").parquet(PATHS["silver_quarantine"])
        print(f"[QUARANTINE] Isolated {bad_count} invalid rows to {PATHS['silver_quarantine']}")
    good_count = valid_df.count()
    if good_count > 0:
        hudi_options = get_silver_mor_options("silver_transactions")
        (
            valid_df.write
            .format("hudi")
            .options(**hudi_options)
            .mode("append")
            .save(PATHS["silver_transactions"])
        )
        print(f"[SILVER HUDI MoR] Upserted {good_count} valid rows to {PATHS['silver_transactions']}")


if __name__ == "__main__":
    spark = get_spark_session("ADIA01-Silver-Hudi-Upsert")

    bronze_df = spark.read.parquet(PATHS["bronze_transactions"])
    upsert_to_silver(bronze_df)
    silver_v1 = spark.read.format("hudi").load(PATHS["silver_transactions"])
    count_v1 = silver_v1.count()
    print(f"\n--- Silver Count after Batch 1: {count_v1} ---")
    silver_v1.select("transaction_id", "type", "amount", "ingestion_timestamp").show(5, truncate=False)
    # 2. Test Hudi Upsert & Deduplication:
    duplicate_row = (
        silver_v1.select(*[f.name for f in TRANSACTION_SCHEMA.fields], "bronze_loaded_at")
        .limit(1)
        .withColumn("amount", lit(99999.99))
        .withColumn("ingestion_timestamp", lit("2026-12-31T23:59:59Z"))
    )
    updated_txn_id = duplicate_row.collect()[0]["transaction_id"]

    new_row = spark.createDataFrame([
        ("TXN_NEW_9999", 3, "DEBIT", 150.0, "C55555", 500.0, 350.0, "C10101", 200.0, 350.0, "2026-12-31T23:59:59Z", 0, 0),
    ], schema=TRANSACTION_SCHEMA).withColumn("bronze_loaded_at", current_timestamp())

    update_batch = duplicate_row.unionByName(new_row)
    upsert_to_silver(update_batch)

    silver_v2 = spark.read.format("hudi").load(PATHS["silver_transactions"])
    count_v2 = silver_v2.count()
    print(f"\n--- Silver Count after Batch 2 (Expected {count_v1 + 1}, NOT {count_v1 + 2}): {count_v2} ---")
    (
        silver_v2.filter(col("transaction_id").isin(updated_txn_id, "TXN_NEW_9999"))
        .select("transaction_id", "type", "amount", "ingestion_timestamp")
        .show(truncate=False)
    )

    spark.stop()