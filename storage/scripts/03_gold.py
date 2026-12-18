import logging
from pyspark.sql import Column, DataFrame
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

LOGGER = logging.getLogger("adia.gold")


def _fraud_flag(df: DataFrame) -> Column:
    """Use ML model `prediction` when present; fall back to ground-truth `isFraud`."""
    return (col("prediction") == 1) if "prediction" in df.columns else (col("isFraud") == 1)


def _safe_fraud_rate_pct(fraud_col_name: str, total_col_name: str = "total_transactions") -> Column:
    return when(
        col(total_col_name) > 0,
        spark_round((col(fraud_col_name) / col(total_col_name)) * 100, 4),
    ).otherwise(lit(0.0))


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
    print(f"[GOLD HUDI CoW] Wrote {table_name} to {path}")


def build_fraud_summary(df: DataFrame) -> DataFrame:
    """KPI 1: Global executive summary (1 row) from ML predictions."""
    is_fraud = _fraud_flag(df)
    return (
        df.agg(
            count("*").alias("total_transactions"),
            spark_sum(when(is_fraud, 1).otherwise(0)).alias("total_fraud"),
            spark_round(spark_sum("amount"), 2).alias("total_volume"),
            spark_round(spark_sum(when(is_fraud, col("amount")).otherwise(0.0)), 2).alias("fraud_volume"),
            spark_round(avg("amount"), 2).alias("avg_amount"),
        )
        .withColumn("summary_id", lit("GLOBAL_SUMMARY"))
        .withColumn("fraud_rate_pct", _safe_fraud_rate_pct("total_fraud"))
        .withColumn("computed_at", current_timestamp())
    )


def build_fraud_by_type(df: DataFrame) -> DataFrame:
    """KPI 2: Fraud breakdown by transaction type (TRANSFER, CASH_OUT, etc.)."""
    is_fraud = _fraud_flag(df)
    return (
        df.groupBy("type")
        .agg(
            count("*").alias("total_transactions"),
            spark_sum(when(is_fraud, 1).otherwise(0)).alias("fraud_count"),
            spark_round(spark_sum("amount"), 2).alias("total_volume"),
            spark_round(spark_sum(when(is_fraud, col("amount")).otherwise(0.0)), 2).alias("fraud_volume"),
            spark_round(avg("amount"), 2).alias("avg_amount"),
        )
        .withColumn("fraud_rate_pct", _safe_fraud_rate_pct("fraud_count"))
        .withColumn("computed_at", current_timestamp())
    )


def build_time_series(df: DataFrame) -> DataFrame:
    """KPI 3: Hourly time-series trend grouped by PaySim `step`."""
    is_fraud = _fraud_flag(df)
    return (
        df.groupBy("step")
        .agg(
            count("*").alias("total_transactions"),
            spark_sum(when(is_fraud, 1).otherwise(0)).alias("fraud_count"),
            spark_round(spark_sum("amount"), 2).alias("total_volume"),
        )
        .withColumn("fraud_rate_pct", _safe_fraud_rate_pct("fraud_count"))
        .withColumn("computed_at", current_timestamp())
    )


def build_risk_levels(df: DataFrame) -> DataFrame:
    """KPI 4: Risk tiers based on ML `fraud_score` (falls back to amount tiers if unscored)."""
    is_fraud = _fraud_flag(df)
    has_ml_score = "fraud_score" in df.columns

    if has_ml_score:
        risk_col = (
            when(col("fraud_score") >= 0.80, lit("CRITICAL"))
            .when(col("fraud_score") >= 0.50, lit("HIGH"))
            .when(col("fraud_score") >= 0.20, lit("MEDIUM"))
            .otherwise(lit("LOW"))
        )
    else:
        risk_col = (
            when(col("amount") >= 200000, lit("CRITICAL"))
            .when(col("amount") >= 50000, lit("HIGH"))
            .when(col("amount") >= 10000, lit("MEDIUM"))
            .otherwise(lit("LOW"))
        )

    aggs = [
        count("*").alias("total_transactions"),
        spark_sum(when(is_fraud, 1).otherwise(0)).alias("fraud_count"),
        spark_round(spark_sum("amount"), 2).alias("total_volume"),
    ]
    if has_ml_score:
        aggs.append(spark_round(avg("fraud_score"), 4).alias("avg_fraud_score"))

    return (
        df.withColumn("risk_level", risk_col)
        .groupBy("risk_level")
        .agg(*aggs)
        .withColumn("fraud_rate_pct", _safe_fraud_rate_pct("fraud_count"))
        .withColumn("computed_at", current_timestamp())
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    spark = get_spark_session("ADIA01-Gold-Aggregations")
    source_df = None

    try:
        scored_path = PATHS["silver_fraud_scores"]
        try:
            source_df = spark.read.format("hudi").load(scored_path).cache()
            print(f"[GOLD] Loaded {source_df.count()} ML-scored rows from {scored_path}")
        except Exception as exc:
            LOGGER.warning(
                "Could not load ML-scored table at %s (%s). Falling back to %s.",
                scored_path,
                exc,
                PATHS["silver_transactions"],
            )
            source_df = spark.read.format("hudi").load(PATHS["silver_transactions"]).cache()
            print(f"[GOLD] Loaded {source_df.count()} unscored rows from {PATHS['silver_transactions']}")

        summary_df = build_fraud_summary(source_df)
        write_gold_table(summary_df, "gold_fraud_summary", "summary_id", PATHS["gold_fraud_summary"])
        summary_df.show(truncate=False)

        by_type_df = build_fraud_by_type(source_df)
        write_gold_table(by_type_df, "gold_fraud_by_type", "type", PATHS["gold_fraud_by_type"])
        by_type_df.orderBy(col("fraud_count").desc()).show(truncate=False)

        ts_df = build_time_series(source_df)
        write_gold_table(ts_df, "gold_time_series", "step", PATHS["gold_time_series"])
        ts_df.orderBy("step").show(10, truncate=False)

        risk_df = build_risk_levels(source_df)
        write_gold_table(risk_df, "gold_risk_levels", "risk_level", PATHS["gold_risk_levels"])
        risk_df.show(truncate=False)
    finally:
        if source_df is not None:
            source_df.unpersist()
        spark.stop()