"""Batch cleaning job: raw PaySim CSV -> cleaned Parquet + data-quality report.

Outputs (under the host folder ./output):
  clean_data/paysim_clean/            cleaned rows (Parquet, partitioned by type)
  clean_data/paysim_clean_preview.csv first rows of the cleaned data (open in Excel)
  clean_data/rejected_rows/           rejected rows with a rejection_reason (if any)
  reports/data_quality.json           before/after data-quality report
"""
import argparse
import glob
import json
import logging
import os
import shutil
from pathlib import Path
from typing import Any, Dict

from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.cleaning.transformations import (
    FEATURE_COLUMNS,
    REQUIRED_COLUMNS,
    add_model_features,
    add_quality_flags,
    partition_transactions,
)
from processing.spark_config.spark_session import create_spark_session


LOGGER = logging.getLogger("adia.cleaning")
RAW_COLUMNS = (*REQUIRED_COLUMNS, "isFraud", "isFlaggedFraud")
QUALITY_FLAGS = (
    "is_merchant_dest",
    "orig_balance_mismatch",
    "dest_balance_mismatch",
    "orig_balance_missing",
    "dest_balance_missing",
)
OUTPUT_COLUMNS = (
    "step",
    "day",
    "hour_of_day",
    "type",
    "amount",
    "nameOrig",
    "oldbalanceOrg",
    "newbalanceOrig",
    "nameDest",
    "oldbalanceDest",
    "newbalanceDest",
    "isFraud",
    "isFlaggedFraud",
    *[column for column in FEATURE_COLUMNS if column not in REQUIRED_COLUMNS],
    *QUALITY_FLAGS,
)


def _write_single_csv(dataframe: DataFrame, target_file: str) -> None:
    """Write a small DataFrame as one CSV file with a readable name."""
    temp_dir = f"{target_file}.tmp"
    dataframe.coalesce(1).write.mode("overwrite").option("header", True).csv(temp_dir)
    part_files = glob.glob(os.path.join(temp_dir, "part-*.csv"))
    if not part_files:
        raise RuntimeError(f"No CSV part file produced in {temp_dir}")
    if os.path.exists(target_file):
        os.remove(target_file)
    shutil.move(part_files[0], target_file)
    shutil.rmtree(temp_dir, ignore_errors=True)


def _missing_value_counts(raw: DataFrame) -> Dict[str, int]:
    columns = [column for column in RAW_COLUMNS if column in raw.columns]
    row = raw.agg(
        *[
            F.sum(
                F.when(
                    F.col(column).isNull() | (F.length(F.trim(F.col(column))) == 0), 1
                ).otherwise(0)
            ).alias(column)
            for column in columns
        ]
    ).first()
    return {column: int(row[column] or 0) for column in columns}


def _cleaned_statistics(cleaned: DataFrame) -> Dict[str, Any]:
    summary = cleaned.agg(
        F.count("*").alias("rows"),
        F.sum("isFraud").alias("fraud_rows"),
        F.min("amount").alias("amount_min"),
        F.max("amount").alias("amount_max"),
        F.avg("amount").alias("amount_mean"),
        F.expr("percentile_approx(amount, array(0.5, 0.95, 0.99), 1000)").alias("amount_pct"),
        *[F.sum(F.col(flag).cast("int")).alias(flag) for flag in QUALITY_FLAGS],
    ).first()
    rows = int(summary["rows"] or 0)
    fraud_rows = int(summary["fraud_rows"] or 0)
    percentiles = summary["amount_pct"] or [None, None, None]

    by_type = [
        {
            "type": row["type"],
            "rows": int(row["rows"]),
            "fraud_rows": int(row["fraud_rows"] or 0),
            "fraud_rate": round((row["fraud_rows"] or 0) / row["rows"], 6),
            "total_amount": round(float(row["total_amount"] or 0.0), 2),
        }
        for row in cleaned.groupBy("type")
        .agg(
            F.count("*").alias("rows"),
            F.sum("isFraud").alias("fraud_rows"),
            F.sum("amount").alias("total_amount"),
        )
        .orderBy(F.desc("rows"))
        .collect()
    ]

    return {
        "rows": rows,
        "fraud_rows": fraud_rows,
        "non_fraud_rows": rows - fraud_rows,
        "fraud_rate": round(fraud_rows / rows, 6) if rows else 0.0,
        "amount": {
            "min": float(summary["amount_min"] or 0.0),
            "max": float(summary["amount_max"] or 0.0),
            "mean": round(float(summary["amount_mean"] or 0.0), 2),
            "median": percentiles[0],
            "p95": percentiles[1],
            "p99": percentiles[2],
        },
        "quality_flags": {
            flag: {
                "rows": int(summary[flag] or 0),
                "rate": round((summary[flag] or 0) / rows, 6) if rows else 0.0,
            }
            for flag in QUALITY_FLAGS
        },
        "by_type": by_type,
    }


def clean_dataset(
    input_path: str,
    output_dir: str,
    report_path: str,
    preview_rows: int = 1000,
    full_csv: bool = False,
) -> Dict[str, Any]:
    if not os.path.isfile(input_path):
        raise FileNotFoundError(f"PaySim dataset not found: {input_path}")

    clean_path = os.path.join(output_dir, "paysim_clean")
    rejected_path = os.path.join(output_dir, "rejected_rows")
    Path(output_dir).mkdir(parents=True, exist_ok=True)

    spark = create_spark_session("adia-data-cleaning")
    try:
        raw = (
            spark.read.option("header", True)
            .option("mode", "PERMISSIVE")
            .option("inferSchema", False)
            .csv(input_path)
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        raw_rows = raw.count()
        LOGGER.info("Read %s raw rows from %s", raw_rows, input_path)
        missing_values = _missing_value_counts(raw)

        valid, rejected = partition_transactions(
            raw,
            require_label=True,
            deduplicate_all_columns=True,
        )
        rejected = rejected.persist(StorageLevel.MEMORY_AND_DISK)
        rejected_rows = rejected.count()
        rejection_reasons = {
            row["rejection_reason"]: int(row["count"])
            for row in rejected.groupBy("rejection_reason").count().collect()
        }

        cleaned = add_quality_flags(add_model_features(valid)).select(*OUTPUT_COLUMNS)
        (
            cleaned.repartition("type")
            .write.mode("overwrite")
            .partitionBy("type")
            .parquet(clean_path)
        )
        LOGGER.info("Cleaned data written to %s", clean_path)

        if rejected_rows > 0:
            rejected.write.mode("overwrite").parquet(rejected_path)
            _write_single_csv(
                rejected.limit(preview_rows),
                os.path.join(output_dir, "rejected_rows_preview.csv"),
            )
        elif os.path.exists(rejected_path):
            shutil.rmtree(rejected_path, ignore_errors=True)
        rejected.unpersist()
        raw.unpersist()

        written = spark.read.parquet(clean_path).select(*OUTPUT_COLUMNS)
        statistics = _cleaned_statistics(written)
        duplicate_rows = raw_rows - rejected_rows - statistics["rows"]

        _write_single_csv(
            written.orderBy("step", "nameOrig").limit(preview_rows),
            os.path.join(output_dir, "paysim_clean_preview.csv"),
        )
        if full_csv:
            _write_single_csv(written, os.path.join(output_dir, "paysim_clean_full.csv"))

        report = {
            "input_path": input_path,
            "clean_data_path": clean_path,
            "before_cleaning": {
                "rows": raw_rows,
                "missing_or_empty_values": missing_values,
            },
            "cleaning_steps": [
                "Trim text fields and upper-case the transaction type",
                "Cast step to long, amounts/balances to double, labels to int",
                "Reject rows with missing values, unknown type, negative/NaN/infinite amounts or balances",
                "Reject account ids that do not match ^[CM][0-9]+$",
                "Reject labels other than 0/1",
                "Remove exact duplicate rows",
                "Add derived features (balance changes, balance errors, amount ratios)",
                "Add quality flags (balance mismatch/missing, merchant destination) without dropping rows",
                "Add day and hour_of_day derived from step",
            ],
            "rejected": {
                "rows": rejected_rows,
                "rate": round(rejected_rows / raw_rows, 6) if raw_rows else 0.0,
                "by_reason": rejection_reasons,
            },
            "duplicates_removed": duplicate_rows,
            "after_cleaning": statistics,
        }
        Path(report_path).parent.mkdir(parents=True, exist_ok=True)
        with open(report_path, "w", encoding="utf-8") as report_file:
            json.dump(report, report_file, indent=2)
        LOGGER.info(
            "Cleaning done: %s raw -> %s clean (%s rejected, %s duplicates). Report: %s",
            raw_rows,
            statistics["rows"],
            rejected_rows,
            duplicate_rows,
            report_path,
        )
        return report
    finally:
        spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Clean the PaySim dataset with Spark.")
    parser.add_argument(
        "--input",
        default=os.getenv("PAYSIM_PATH", "/opt/adia/data/paysim.csv"),
        help="Raw PaySim CSV path.",
    )
    parser.add_argument(
        "--output-dir",
        default=os.path.dirname(
            os.getenv("CLEAN_DATA_PATH", "/opt/adia/output/clean_data/paysim_clean")
        ),
        help="Directory for cleaned data and previews.",
    )
    parser.add_argument(
        "--report-path",
        default=os.getenv(
            "DATA_QUALITY_REPORT_PATH", "/opt/adia/output/reports/data_quality.json"
        ),
    )
    parser.add_argument("--preview-rows", type=int, default=1000)
    parser.add_argument(
        "--full-csv",
        action="store_true",
        help="Also export all cleaned rows to one CSV file (large, ~1 GB).",
    )
    return parser.parse_args()


if __name__ == "__main__":
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    arguments = parse_args()
    clean_dataset(
        arguments.input,
        arguments.output_dir,
        arguments.report_path,
        preview_rows=arguments.preview_rows,
        full_csv=arguments.full_csv,
    )
