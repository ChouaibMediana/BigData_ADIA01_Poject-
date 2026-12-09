import argparse
import logging
import os

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.cleaning.transformations import add_model_features, clean_transactions
from processing.spark_config.spark_session import create_spark_session


LOGGER = logging.getLogger("adia.prediction")
HIGH_RISK_THRESHOLD = float(os.getenv("HIGH_RISK_THRESHOLD", "0.8"))


def score_dataframe(
    dataframe: DataFrame,
    model: PipelineModel,
    high_risk_threshold: float = HIGH_RISK_THRESHOLD,
) -> DataFrame:
    """Apply feature engineering, MLlib scoring, and risk-level classification."""
    model_input = add_model_features(dataframe).drop("isFraud", "isFlaggedFraud")
    predictions = model.transform(model_input)
    return (
        predictions.withColumn(
            "fraud_score",
            vector_to_array("probability")[1],
        )
        .withColumn(
            "risk_level",
            F.when(F.col("fraud_score") >= high_risk_threshold, F.lit("HIGH"))
            .when(F.col("prediction") == 1, F.lit("MEDIUM"))
            .otherwise(F.lit("LOW")),
        )
        .withColumn("detection_timestamp", F.current_timestamp())
        .withColumn("risk_date", F.date_format("detection_timestamp", "yyyy-MM-dd"))
    )


def format_alert_records(scored: DataFrame) -> DataFrame:
    """Format predicted fraud events into Kafka alert key/value JSON records."""
    return scored.filter(F.col("prediction") == 1).select(
        F.col("transaction_id").cast("string").alias("key"),
        F.to_json(
            F.struct(
                F.col("transaction_id").cast("string").alias("transaction_id"),
                F.round(F.col("fraud_score"), 6).alias("fraud_score"),
                F.col("prediction").cast("int").alias("prediction"),
                F.col("risk_level").cast("string").alias("risk_level"),
                F.date_format(
                    F.col("detection_timestamp"),
                    "yyyy-MM-dd'T'HH:mm:ss'Z'",
                ).alias("detection_timestamp"),
            )
        ).alias("value"),
    )


def compute_windowed_metrics(
    scored: DataFrame,
    window_duration: str = "1 minute",
) -> DataFrame:
    """Aggregate scored transactions by tumbling event-time window and type."""
    return (
        scored.filter(F.col("event_timestamp").isNotNull())
        .groupBy(F.window("event_timestamp", window_duration).alias("time_window"), F.col("type"))
        .agg(
            F.count("*").alias("transaction_count"),
            F.sum(F.when(F.col("prediction") == 1, 1).otherwise(0)).alias("fraud_count"),
            F.sum(F.when(F.col("risk_level") == "HIGH", 1).otherwise(0)).alias("high_risk_count"),
            F.sum(F.when(F.col("risk_level") == "MEDIUM", 1).otherwise(0)).alias("medium_risk_count"),
            F.sum(F.col("amount")).alias("total_amount"),
            F.sum(F.when(F.col("prediction") == 1, F.col("amount")).otherwise(0.0)).alias(
                "suspect_amount"
            ),
        )
        .select(
            F.col("time_window.start").alias("window_start"),
            F.col("time_window.end").alias("window_end"),
            F.col("type"),
            F.col("transaction_count"),
            F.col("fraud_count"),
            F.col("high_risk_count"),
            F.col("medium_risk_count"),
            F.round(F.col("total_amount"), 2).alias("total_amount"),
            F.round(F.col("suspect_amount"), 2).alias("suspect_amount"),
            F.when(
                F.col("transaction_count") > 0,
                F.round(F.col("fraud_count") / F.col("transaction_count"), 6),
            )
            .otherwise(F.lit(0.0))
            .alias("fraud_rate"),
        )
    )


def score_batch_file(
    input_path: str,
    output_path: str,
    model_path: str,
    input_format: str = "csv",
) -> int:
    """Score a batch file using the trained MLlib model and write scored Parquet output."""
    if not os.path.exists(model_path):
        raise FileNotFoundError(f"Trained model not found at {model_path}")

    spark = create_spark_session("adia-fraud-batch-scoring")
    try:
        model = PipelineModel.load(model_path)
        reader = spark.read
        if input_format == "csv":
            raw = reader.option("header", True).csv(input_path)
        else:
            raw = reader.format(input_format).load(input_path)

        if "transaction_id" not in raw.columns:
            raw = raw.withColumn("transaction_id", F.expr("uuid()"))

        cleaned = clean_transactions(raw, require_event_fields=False)
        scored = score_dataframe(cleaned, model).drop(
            "isFraud",
            "isFlaggedFraud",
            "rawPrediction",
            "probability",
            "features",
            "type_index",
            "type_vector",
        )
        count = scored.count()
        scored.write.mode("overwrite").parquet(output_path)
        LOGGER.info("Batch scored %s transaction(s) to %s", count, output_path)
        return count
    finally:
        spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Score batch transactions with the trained fraud model.")
    parser.add_argument("--input", required=True, help="Input dataset path.")
    parser.add_argument("--output", required=True, help="Output Parquet path.")
    parser.add_argument(
        "--model-path",
        default=os.getenv("MODEL_PATH", "/opt/adia/output/models/fraud"),
        help="Path to the saved PipelineModel.",
    )
    parser.add_argument(
        "--format",
        default="csv",
        choices=("csv", "parquet", "json"),
        help="Input file format.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    args = parse_args()
    score_batch_file(args.input, args.output, args.model_path, input_format=args.format)
