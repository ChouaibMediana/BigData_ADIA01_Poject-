from functools import reduce
from operator import and_
from typing import Tuple

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


TRANSACTION_TYPES = ("CASH_OUT", "PAYMENT", "CASH_IN", "TRANSFER", "DEBIT")
NUMERIC_COLUMNS = (
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
)
REQUIRED_COLUMNS = (
    "step",
    "type",
    "amount",
    "nameOrig",
    "oldbalanceOrg",
    "newbalanceOrig",
    "nameDest",
    "oldbalanceDest",
    "newbalanceDest",
)
FEATURE_COLUMNS = (
    "amount",
    "oldbalanceOrg",
    "newbalanceOrig",
    "oldbalanceDest",
    "newbalanceDest",
    "origin_balance_change",
    "destination_balance_change",
    "error_balance_orig",
    "error_balance_dest",
    "amount_to_origin_balance_ratio",
    "amount_to_destination_balance_ratio",
)

TRANSACTION_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), True),
        StructField("step", LongType(), True),
        StructField("type", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("nameOrig", StringType(), True),
        StructField("oldbalanceOrg", DoubleType(), True),
        StructField("newbalanceOrig", DoubleType(), True),
        StructField("nameDest", StringType(), True),
        StructField("oldbalanceDest", DoubleType(), True),
        StructField("newbalanceDest", DoubleType(), True),
        StructField("isFraud", IntegerType(), True),
        StructField("isFlaggedFraud", IntegerType(), True),
        StructField("ingestion_timestamp", StringType(), True),
    ]
)


def _prepare_transactions(
    dataframe: DataFrame,
    require_event_fields: bool = False,
    require_label: bool = False,
) -> Tuple[DataFrame, Column]:
    """Validate required columns, cast types, and build the row validity predicate."""
    missing_columns = sorted(set(REQUIRED_COLUMNS) - set(dataframe.columns))
    if require_label and "isFraud" not in dataframe.columns:
        missing_columns.append("isFraud")
    if require_event_fields:
        missing_columns.extend(
            column
            for column in ("transaction_id", "ingestion_timestamp")
            if column not in dataframe.columns
        )
    if missing_columns:
        raise ValueError(f"Transaction data is missing columns: {', '.join(missing_columns)}")

    prepared = dataframe.withColumn("step", F.col("step").cast("long"))
    for column in NUMERIC_COLUMNS:
        prepared = prepared.withColumn(column, F.col(column).cast("double"))
    if "isFraud" in prepared.columns:
        prepared = prepared.withColumn("isFraud", F.col("isFraud").cast("int"))
    if "isFlaggedFraud" in prepared.columns:
        prepared = prepared.withColumn("isFlaggedFraud", F.col("isFlaggedFraud").cast("int"))

    checks = [
        F.col("step").isNotNull() & (F.col("step") >= 0),
        F.col("type").isin(*TRANSACTION_TYPES),
        F.col("nameOrig").isNotNull() & (F.length(F.trim("nameOrig")) > 0),
        F.col("nameDest").isNotNull() & (F.length(F.trim("nameDest")) > 0),
    ]
    for column in NUMERIC_COLUMNS:
        checks.append(
            F.col(column).isNotNull()
            & ~F.isnan(F.col(column))
            & (F.col(column) >= 0)
            & (F.col(column) < float("inf"))
        )
    if require_label:
        checks.append(F.col("isFraud").isin(0, 1))

    if require_event_fields:
        prepared = prepared.withColumn(
            "event_timestamp",
            F.to_timestamp("ingestion_timestamp"),
        )
        checks.extend(
            [
                F.col("transaction_id").isNotNull(),
                F.length(F.trim("transaction_id")) > 0,
                F.col("event_timestamp").isNotNull(),
            ]
        )

    return prepared, reduce(and_, checks)


def clean_transactions(
    dataframe: DataFrame,
    require_event_fields: bool = False,
    require_label: bool = False,
) -> DataFrame:
    """Cast and filter invalid PaySim events; labels remain separate from features."""
    prepared, valid_condition = _prepare_transactions(
        dataframe,
        require_event_fields=require_event_fields,
        require_label=require_label,
    )
    cleaned = prepared.filter(valid_condition)
    if "transaction_id" in cleaned.columns:
        cleaned = cleaned.dropDuplicates(["transaction_id"])
    return cleaned


def partition_transactions(
    dataframe: DataFrame,
    require_event_fields: bool = False,
    require_label: bool = False,
) -> Tuple[DataFrame, DataFrame]:
    """Split transactions into deduplicated valid rows and isolated invalid rows."""
    prepared, valid_condition = _prepare_transactions(
        dataframe,
        require_event_fields=require_event_fields,
        require_label=require_label,
    )
    valid = prepared.filter(valid_condition)
    if "transaction_id" in valid.columns:
        valid = valid.dropDuplicates(["transaction_id"])
    invalid = prepared.filter(~valid_condition)
    return valid, invalid


def add_model_features(dataframe: DataFrame) -> DataFrame:
    """Derive model inputs without using fraud labels or the dataset flag."""
    return (
        dataframe.withColumn(
            "origin_balance_change",
            F.col("oldbalanceOrg") - F.col("newbalanceOrig"),
        )
        .withColumn(
            "destination_balance_change",
            F.col("newbalanceDest") - F.col("oldbalanceDest"),
        )
        .withColumn(
            "error_balance_orig",
            F.col("newbalanceOrig") + F.col("amount") - F.col("oldbalanceOrg"),
        )
        .withColumn(
            "error_balance_dest",
            F.col("oldbalanceDest") + F.col("amount") - F.col("newbalanceDest"),
        )
        .withColumn(
            "amount_to_origin_balance_ratio",
            F.when(
                F.col("oldbalanceOrg") > 0,
                F.col("amount") / F.col("oldbalanceOrg"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "amount_to_destination_balance_ratio",
            F.when(
                F.col("oldbalanceDest") > 0,
                F.col("amount") / F.col("oldbalanceDest"),
            ).otherwise(F.lit(0.0)),
        )
    )
