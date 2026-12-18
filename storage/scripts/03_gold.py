from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    avg,
    col,
    count,
    current_timestamp,
    lit,
    round as spark_round,
    sum as spark_sum,
    when,
)
from storage.hudi.spark_s3a_session import get_spark_session
from storage.hudi.hudi_config import get_gold_cow_options, PATHS


def write_gold_table(df: DataFrame, table_name: str, record_key: str, path: str) -> None:
    """Writes an aggregated KPI DataFrame to MinIO Gold as a Hudi Copy-on-Write table."""
    hudi_options = get_gold_cow_options(
        table_name=table_name,
        record_key=record_key,
        precombine_field="computed_at",
    )
    (
        df.write
        .format("hudi")
        .options(**hudi_options)
        .mode("overwrite")
        .save(path)
    )
    print(f"[GOLD HUDI CoW] Wrote {df.count()} rows to {path}")


def build_fraud_summary(silver_df: DataFrame) -> DataFrame:
    """KPI 1: Global executive summary (1 row)."""
    return (
        silver_df.agg(
            count("*").alias("total_transactions"),
            spark_sum(when(col("isFraud") == 1, 1).otherwise(0)).alias("total_fraud"),
            spark_round(spark_sum("amount"), 2).alias("total_volume"),
            spark_round(
                spark_sum(when(col("isFraud") == 1, col("amount")).otherwise(0.0)), 2
            ).alias("fraud_volume"),
            spark_round(avg("amount"), 2).alias("avg_amount"),
        )
        .withColumn("summary_id", lit("GLOBAL_SUMMARY"))
        .withColumn(
            "fraud_rate_pct",
            spark_round((col("total_fraud") / col("total_transactions")) * 100, 4),
        )
        .withColumn("computed_at", current_timestamp())
    )


def build_fraud_by_type(silver_df: DataFrame) -> DataFrame:
    """KPI 2: Fraud breakdown by transaction type (TRANSFER, CASH_OUT, etc.)."""
    return (
        silver_df.groupBy("type")
        .agg(
            count("*").alias("total_transactions"),
            spark_sum(when(col("isFraud") == 1, 1).otherwise(0)).alias("fraud_count"),
            spark_round(spark_sum("amount"), 2).alias("total_volume"),
            spark_round(
                spark_sum(when(col("isFraud") == 1, col("amount")).otherwise(0.0)), 2
            ).alias("fraud_volume"),
            spark_round(avg("amount"), 2).alias("avg_amount"),
        )
        .withColumn(
            "fraud_rate_pct",
            spark_round((col("fraud_count") / col("total_transactions")) * 100, 4),
        )
        .withColumn("computed_at", current_timestamp())
    )


def build_time_series(silver_df: DataFrame) -> DataFrame:
    """KPI 3: Hourly time-series trend grouped by PaySim `step`."""
    return (
        silver_df.groupBy("step")
        .agg(
            count("*").alias("total_transactions"),
            spark_sum(when(col("isFraud") == 1, 1).otherwise(0)).alias("fraud_count"),
            spark_round(spark_sum("amount"), 2).alias("total_volume"),
        )
        .withColumn(
            "fraud_rate_pct",
            spark_round((col("fraud_count") / col("total_transactions")) * 100, 4),
        )
        .withColumn("computed_at", current_timestamp())
    )


def build_risk_levels(silver_df: DataFrame) -> DataFrame:
    """KPI 4: Transaction volume and fraud rate segmented by amount risk tier."""
    tiered_df = silver_df.withColumn(
        "risk_level",
        when(col("amount") >= 200000, lit("CRITICAL"))
        .when(col("amount") >= 50000, lit("HIGH"))
        .when(col("amount") >= 10000, lit("MEDIUM"))
        .otherwise(lit("LOW")),
    )
    return (
        tiered_df.groupBy("risk_level")
        .agg(
            count("*").alias("total_transactions"),
            spark_sum(when(col("isFraud") == 1, 1).otherwise(0)).alias("fraud_count"),
            spark_round(spark_sum("amount"), 2).alias("total_volume"),
        )
        .withColumn(
            "fraud_rate_pct",
            spark_round((col("fraud_count") / col("total_transactions")) * 100, 4),
        )
        .withColumn("computed_at", current_timestamp())
    )


if __name__ == "__main__":
    spark = get_spark_session("ADIA01-Gold-Aggregations")

    silver_df = spark.read.format("hudi").load(PATHS["silver_transactions"])
    print(f"[GOLD] Loaded {silver_df.count()} clean rows from Silver Hudi MoR.")

    summary_df = build_fraud_summary(silver_df)
    write_gold_table(summary_df, "gold_fraud_summary", "summary_id", PATHS["gold_fraud_summary"])
    summary_df.show(truncate=False)

    by_type_df = build_fraud_by_type(silver_df)
    write_gold_table(by_type_df, "gold_fraud_by_type", "type", PATHS["gold_fraud_by_type"])
    by_type_df.orderBy(col("fraud_count").desc()).show(truncate=False)

    ts_df = build_time_series(silver_df)
    write_gold_table(ts_df, "gold_time_series", "step", PATHS["gold_time_series"])
    ts_df.orderBy("step").show(10, truncate=False)

    risk_df = build_risk_levels(silver_df)
    write_gold_table(risk_df, "gold_risk_levels", "risk_level", PATHS["gold_risk_levels"])
    risk_df.show(truncate=False)

    spark.stop()