from functools import reduce
from operator import and_
from typing import List, Tuple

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
# PaySim account ids: "C" (customer) or "M" (merchant) followed by digits.
ACCOUNT_ID_PATTERN = r"^[CM][0-9]+$"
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
# Absolute tolerance (currency units) used to flag inconsistent balances.
BALANCE_TOLERANCE = 0.01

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


def _check_required_columns(
    dataframe: DataFrame,
    require_event_fields: bool,
    require_label: bool,
) -> None:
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


def normalize_transactions(dataframe: DataFrame, require_event_fields: bool = False) -> DataFrame:
    """Trim text, upper-case the transaction type, and cast numeric columns."""
    normalized = (
        dataframe.withColumn("type", F.upper(F.trim(F.col("type").cast("string"))))
        .withColumn("nameOrig", F.trim(F.col("nameOrig").cast("string")))
        .withColumn("nameDest", F.trim(F.col("nameDest").cast("string")))
        .withColumn("step", F.col("step").cast("long"))
    )
    for column in NUMERIC_COLUMNS:
        normalized = normalized.withColumn(column, F.col(column).cast("double"))
    for column in ("isFraud", "isFlaggedFraud"):
        if column in normalized.columns:
            normalized = normalized.withColumn(column, F.col(column).cast("int"))
    if "transaction_id" in normalized.columns:
        normalized = normalized.withColumn(
            "transaction_id", F.trim(F.col("transaction_id").cast("string"))
        )
    if require_event_fields:
        normalized = normalized.withColumn(
            "event_timestamp", F.to_timestamp("ingestion_timestamp")
        )
    return normalized


def validation_rules(
    require_event_fields: bool = False,
    require_label: bool = False,
) -> List[Tuple[str, Column]]:
    """Named, null-safe row checks; a row is valid only if every rule is true."""
    rules: List[Tuple[str, Column]] = [
        ("INVALID_STEP", F.col("step").isNotNull() & (F.col("step") >= 0)),
        ("INVALID_TYPE", F.col("type").isin(*TRANSACTION_TYPES)),
        ("INVALID_NAME_ORIG", F.col("nameOrig").rlike(ACCOUNT_ID_PATTERN)),
        ("INVALID_NAME_DEST", F.col("nameDest").rlike(ACCOUNT_ID_PATTERN)),
    ]
    for column in NUMERIC_COLUMNS:
        rules.append(
            (
                f"INVALID_{column.upper()}",
                F.col(column).isNotNull()
                & ~F.isnan(F.col(column))
                & (F.col(column) >= 0)
                & (F.col(column) < float("inf")),
            )
        )
    if require_label:
        rules.append(("INVALID_LABEL", F.col("isFraud").isin(0, 1)))
    if require_event_fields:
        rules.append(
            (
                "MISSING_TRANSACTION_ID",
                F.col("transaction_id").isNotNull() & (F.length("transaction_id") > 0),
            )
        )
        rules.append(("INVALID_TIMESTAMP", F.col("event_timestamp").isNotNull()))
    # NULL inputs make a predicate NULL; treat NULL as a failed check.
    return [(name, F.coalesce(condition, F.lit(False))) for name, condition in rules]


def _prepare_transactions(
    dataframe: DataFrame,
    require_event_fields: bool = False,
    require_label: bool = False,
) -> Tuple[DataFrame, Column, Column]:
    _check_required_columns(dataframe, require_event_fields, require_label)
    prepared = normalize_transactions(dataframe, require_event_fields=require_event_fields)
    rules = validation_rules(require_event_fields, require_label)
    valid_condition = reduce(and_, [condition for _, condition in rules])
    rejection_reason = F.coalesce(
        *[F.when(~condition, F.lit(name)) for name, condition in rules]
    )
    return prepared, valid_condition, rejection_reason


def clean_transactions(
    dataframe: DataFrame,
    require_event_fields: bool = False,
    require_label: bool = False,
    deduplicate_all_columns: bool = False,
) -> DataFrame:
    """Normalize, validate, and deduplicate PaySim events; labels stay out of features."""
    cleaned, _ = partition_transactions(
        dataframe,
        require_event_fields=require_event_fields,
        require_label=require_label,
        deduplicate_all_columns=deduplicate_all_columns,
    )
    return cleaned


def partition_transactions(
    dataframe: DataFrame,
    require_event_fields: bool = False,
    require_label: bool = False,
    deduplicate_all_columns: bool = False,
) -> Tuple[DataFrame, DataFrame]:
    """Split transactions into deduplicated valid rows and rejected rows with a reason."""
    prepared, valid_condition, rejection_reason = _prepare_transactions(
        dataframe,
        require_event_fields=require_event_fields,
        require_label=require_label,
    )
    valid = prepared.filter(valid_condition)
    if "transaction_id" in valid.columns:
        valid = valid.dropDuplicates(["transaction_id"])
    elif deduplicate_all_columns:
        valid = valid.dropDuplicates()
    invalid = prepared.filter(~valid_condition).withColumn("rejection_reason", rejection_reason)
    return valid, invalid


def add_quality_flags(dataframe: DataFrame) -> DataFrame:
    """Flag known PaySim data issues without dropping rows (they carry fraud signal)."""
    return (
        dataframe.withColumn("hour_of_day", (F.col("step") % 24).cast("int"))
        .withColumn("day", (F.col("step") / 24).cast("int"))
        .withColumn("is_merchant_dest", F.col("nameDest").startswith("M"))
        .withColumn(
            "orig_balance_mismatch",
            F.abs(F.col("oldbalanceOrg") - F.col("amount") - F.col("newbalanceOrig"))
            > BALANCE_TOLERANCE,
        )
        .withColumn(
            "dest_balance_mismatch",
            ~F.col("is_merchant_dest")
            & (
                F.abs(F.col("oldbalanceDest") + F.col("amount") - F.col("newbalanceDest"))
                > BALANCE_TOLERANCE
            ),
        )
        .withColumn(
            "orig_balance_missing",
            (F.col("oldbalanceOrg") == 0) & (F.col("newbalanceOrig") == 0) & (F.col("amount") > 0),
        )
        .withColumn(
            "dest_balance_missing",
            ~F.col("is_merchant_dest")
            & (F.col("oldbalanceDest") == 0)
            & (F.col("newbalanceDest") == 0)
            & (F.col("amount") > 0),
        )
    )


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
