from typing import Tuple
from pyspark.sql import DataFrame
from pyspark.sql.functions import current_timestamp
from processing.cleaning.transformations import partition_transactions
from storage.hudi.spark_s3a_session import get_spark_session
from storage.hudi.hudi_config import get_silver_mor_options, PATHS


def split_valid_and_quarantine(df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Validates transactions with the shared PaySim rules and tags rejected rows."""
    valid_df, invalid_df = partition_transactions(df, require_event_fields=True)
    valid_df = valid_df.withColumn("silver_processed_at", current_timestamp())
    quarantine_df = (
        invalid_df
        .withColumnRenamed("rejection_reason", "error_reason")
        .withColumn("quarantined_at", current_timestamp())
    )
    return valid_df, quarantine_df


def upsert_to_silver(df: DataFrame) -> None:
    """Routes invalid rows to Quarantine and upserts valid rows into Hudi MoR Silver."""
    valid_df, quarantine_df = split_valid_and_quarantine(df)
    valid_df = valid_df.cache()
    quarantine_df = quarantine_df.cache()

    try:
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
    finally:
        valid_df.unpersist()
        quarantine_df.unpersist()


if __name__ == "__main__":
    spark = get_spark_session("ADIA01-Silver-Hudi-Upsert")
    try:
        bronze_df = spark.read.parquet(PATHS["bronze_transactions"])
        upsert_to_silver(bronze_df)
        silver_df = spark.read.format("hudi").load(PATHS["silver_transactions"])
        print(f"[SILVER] Total clean rows in Hudi MoR: {silver_df.count()}")
    finally:
        spark.stop()