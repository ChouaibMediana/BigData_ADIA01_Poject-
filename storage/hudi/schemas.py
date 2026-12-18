from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("step", LongType(), True),
    StructField("type", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("nameOrig", StringType(), True),
    StructField("oldbalanceOrg", DoubleType(), True),
    StructField("newbalanceOrig", DoubleType(), True),
    StructField("nameDest", StringType(), True),
    StructField("oldbalanceDest", DoubleType(), True),
    StructField("newbalanceDest", DoubleType(), True),
    StructField("ingestion_timestamp", StringType(), True),
    StructField("isFraud", IntegerType(), True),
    StructField("isFlaggedFraud", IntegerType(), True),
])

# audit + timestamps
SILVER_SCHEMA = StructType(
    TRANSACTION_SCHEMA.fields + [
        StructField("bronze_loaded_at", TimestampType(), True),
        StructField("event_timestamp", TimestampType(), True),
        StructField("silver_processed_at", TimestampType(), True),
    ]
)

QUARANTINE_SCHEMA = StructType(
    TRANSACTION_SCHEMA.fields + [
        StructField("bronze_loaded_at", TimestampType(), True),
        StructField("error_reason", StringType(), True),
        StructField("quarantined_at", TimestampType(), True),
    ]
)