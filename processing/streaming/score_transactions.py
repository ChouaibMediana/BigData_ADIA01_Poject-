import logging
import os

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.cleaning.transformations import (
    TRANSACTION_SCHEMA,
    partition_transactions,
)
from processing.prediction.scorer import (
    compute_windowed_metrics,
    format_alert_records,
    score_dataframe,
)
from processing.spark_config.spark_session import create_spark_session


LOGGER = logging.getLogger("adia.streaming")
HUDI_SHUFFLE_PARALLELISM = os.getenv("HUDI_SHUFFLE_PARALLELISM", "4")
WINDOW_DURATION = os.getenv("WINDOW_DURATION", "1 minute")


def write_hudi_scores(scored: DataFrame, base_path: str) -> None:
    output = scored.drop(
        "isFraud",
        "isFlaggedFraud",
        "rawPrediction",
        "probability",
        "features",
        "type_index",
        "type_vector",
    )
    (
        output.write.format("hudi")
        .options(
            **{
                "hoodie.table.name": "fraud_scores",
                "hoodie.datasource.write.operation": "upsert",
                "hoodie.datasource.write.recordkey.field": "transaction_id",
                "hoodie.datasource.write.precombine.field": "detection_timestamp",
                "hoodie.datasource.write.partitionpath.field": "risk_date",
                "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
                "hoodie.datasource.write.hive_style_partitioning": "true",
                "hoodie.insert.shuffle.parallelism": HUDI_SHUFFLE_PARALLELISM,
                "hoodie.upsert.shuffle.parallelism": HUDI_SHUFFLE_PARALLELISM,
                "hoodie.bulkinsert.shuffle.parallelism": HUDI_SHUFFLE_PARALLELISM,
                "hoodie.delete.shuffle.parallelism": HUDI_SHUFFLE_PARALLELISM,
                # The metadata table adds many small files and minutes of latency
                # on a single-node demo; keep it optional.
                "hoodie.metadata.enable": os.getenv("HUDI_METADATA_ENABLED", "false"),
            }
        )
        .mode("append")
        .save(base_path)
    )


def write_alerts(scored: DataFrame, bootstrap_servers: str, topic: str) -> None:
    alerts = format_alert_records(scored)
    (
        alerts.select(
            F.col("key").cast("binary").alias("key"),
            F.col("value").cast("binary").alias("value"),
        )
        .write.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", topic)
        .save()
    )


def write_window_metrics(
    scored: DataFrame,
    window_metrics_path: str,
    window_duration: str = WINDOW_DURATION,
) -> None:
    if not window_metrics_path:
        return
    windowed = compute_windowed_metrics(scored, window_duration=window_duration)
    windowed.write.mode("append").parquet(window_metrics_path)


def write_dead_letter(
    malformed: DataFrame,
    invalid: DataFrame,
    dead_letter_path: str,
    batch_id: int,
) -> None:
    if not dead_letter_path:
        return
    malformed_rows = malformed.select(
        F.lit(batch_id).alias("batch_id"),
        F.lit("MALFORMED_JSON").alias("error_reason"),
        F.col("raw_value").alias("payload"),
        F.current_timestamp().alias("recorded_at"),
    )
    invalid_rows = invalid.select(
        F.lit(batch_id).alias("batch_id"),
        F.col("rejection_reason").alias("error_reason"),
        F.to_json(F.struct(*[column for column in invalid.columns if column != "rejection_reason"])).alias("payload"),
        F.current_timestamp().alias("recorded_at"),
    )
    malformed_rows.unionByName(invalid_rows).write.mode("append").parquet(dead_letter_path)


def score_batch(
    batch: DataFrame,
    batch_id: int,
    model: PipelineModel,
    bootstrap_servers: str,
    alerts_topic: str,
    hudi_base_path: str,
    window_metrics_path: str = "",
    dead_letter_path: str = "",
) -> None:
    raw = batch.select(
        F.col("value").cast("string").alias("raw_value"),
        F.from_json(F.col("value").cast("string"), TRANSACTION_SCHEMA).alias("transaction"),
    ).cache()

    raw_stats = raw.agg(
        F.count("*").alias("total_count"),
        F.sum(F.when(F.col("transaction").isNull(), 1).otherwise(0)).alias("malformed_count"),
    ).first()
    total = int(raw_stats["total_count"] or 0)
    malformed_count = int(raw_stats["malformed_count"] or 0)
    if total == 0:
        raw.unpersist()
        return

    malformed = raw.filter(F.col("transaction").isNull()).select("raw_value")
    parsed = raw.filter(F.col("transaction").isNotNull()).select("transaction.*")

    cleaned, invalid = partition_transactions(parsed, require_event_fields=True)
    cleaned = cleaned.cache()
    invalid = invalid.cache()

    valid_count = cleaned.count()
    invalid_count = invalid.count()
    duplicate_count = max(0, total - malformed_count - valid_count - invalid_count)

    if malformed_count > 0 or invalid_count > 0 or duplicate_count > 0:
        LOGGER.warning(
            "Batch %s isolated %s malformed JSON, %s invalid, and %s duplicate transaction(s)",
            batch_id,
            malformed_count,
            invalid_count,
            duplicate_count,
        )
        if malformed_count > 0 or invalid_count > 0:
            write_dead_letter(malformed, invalid, dead_letter_path, batch_id)

    invalid.unpersist()
    raw.unpersist()

    if valid_count == 0:
        cleaned.unpersist()
        return

    scored = score_dataframe(cleaned, model).cache()
    alert_count = int(
        scored.agg(
            F.sum(F.when(F.col("prediction") == 1, 1).otherwise(0)).alias("alert_count")
        ).first()["alert_count"]
        or 0
    )

    write_hudi_scores(scored, hudi_base_path)
    write_window_metrics(scored, window_metrics_path)
    if alert_count > 0:
        write_alerts(scored, bootstrap_servers, alerts_topic)

    LOGGER.info(
        "Batch %s scored %s transaction(s); %s alert(s) published",
        batch_id,
        valid_count,
        alert_count,
    )
    scored.unpersist()
    cleaned.unpersist()


def start_scoring(
    spark: SparkSession,
    model_path: str,
    transactions_topic: str,
    alerts_topic: str,
    bootstrap_servers: str,
    checkpoint_path: str,
    hudi_base_path: str,
    window_metrics_path: str = "",
    dead_letter_path: str = "",
) -> None:
    if not os.path.exists(model_path):
        raise FileNotFoundError(
            f"Trained model not found at {model_path}; run the training job first."
        )
    model = PipelineModel.load(model_path)
    transactions = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", transactions_topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", os.getenv("MAX_OFFSETS_PER_TRIGGER", "5000"))
        .option("kafkaConsumer.pollTimeoutMs", os.getenv("KAFKA_POLL_TIMEOUT_MS", "10000"))
        .option("failOnDataLoss", "false")
        .load()
    )
    query = (
        transactions.writeStream.foreachBatch(
            lambda batch, batch_id: score_batch(
                batch,
                batch_id,
                model,
                bootstrap_servers,
                alerts_topic,
                hudi_base_path,
                window_metrics_path=window_metrics_path,
                dead_letter_path=dead_letter_path,
            )
        )
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime=os.getenv("TRIGGER_INTERVAL", "10 seconds"))
        .start()
    )
    LOGGER.info(
        "Scoring topic %s and publishing alerts to %s",
        transactions_topic,
        alerts_topic,
    )
    query.awaitTermination()


def main() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    spark = create_spark_session("adia-fraud-streaming")
    try:
        start_scoring(
            spark=spark,
            model_path=os.getenv("MODEL_PATH", "/opt/adia/output/models/fraud"),
            transactions_topic=os.getenv("TRANSACTIONS_TOPIC", "transactions"),
            alerts_topic=os.getenv("ALERTS_TOPIC", "alertes"),
            bootstrap_servers=bootstrap_servers,
            checkpoint_path=os.getenv(
                "CHECKPOINT_PATH",
                "/opt/adia/output/checkpoints/fraud-scoring",
            ),
            hudi_base_path=os.getenv(
                "HUDI_BASE_PATH",
                "/opt/adia/output/fraud_scores",
            ),
            window_metrics_path=os.getenv(
                "WINDOW_METRICS_PATH",
                "/opt/adia/output/window_metrics",
            ),
            dead_letter_path=os.getenv(
                "DEAD_LETTER_PATH",
                "/opt/adia/output/dead_letter",
            ),
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
