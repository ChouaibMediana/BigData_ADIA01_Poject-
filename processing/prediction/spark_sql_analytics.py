import argparse
from decimal import Decimal
import json
import logging
import os
from pathlib import Path
from typing import Any, Dict

from processing.spark_config.spark_session import create_spark_session


LOGGER = logging.getLogger("adia.sql_analytics")


def _to_jsonable(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, dict):
        return {key: _to_jsonable(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_to_jsonable(item) for item in value]
    return value


def run_sql_analytics(hudi_base_path: str, report_path: str) -> Dict[str, Any]:
    """Query scored Hudi transactions with Spark SQL and save analytical KPIs."""
    spark = create_spark_session("adia-fraud-sql-analytics")
    try:
        scores = spark.read.format("hudi").load(hudi_base_path)
        scores.createOrReplaceTempView("fraud_scores")

        summary_row = spark.sql(
            """
            SELECT
                COUNT(*) AS total_transactions,
                COALESCE(SUM(CASE WHEN CAST(prediction AS INT) = 1 THEN 1 ELSE 0 END), 0) AS fraud_count,
                ROUND(COALESCE(AVG(CASE WHEN CAST(prediction AS INT) = 1 THEN 1.0 ELSE 0.0 END), 0.0), 6) AS fraud_rate,
                ROUND(COALESCE(SUM(amount), 0.0), 2) AS total_amount,
                ROUND(COALESCE(SUM(CASE WHEN CAST(prediction AS INT) = 1 THEN amount ELSE 0.0 END), 0.0), 2) AS suspect_amount
            FROM fraud_scores
            """
        ).first()

        risk_breakdown = [
            row.asDict()
            for row in spark.sql(
                """
                SELECT
                    risk_level,
                    COUNT(*) AS transaction_count,
                    ROUND(COALESCE(SUM(amount), 0.0), 2) AS total_amount
                FROM fraud_scores
                GROUP BY risk_level
                ORDER BY transaction_count DESC
                """
            ).collect()
        ]

        type_breakdown = [
            row.asDict()
            for row in spark.sql(
                """
                SELECT
                    type,
                    COUNT(*) AS transaction_count,
                    COALESCE(SUM(CASE WHEN CAST(prediction AS INT) = 1 THEN 1 ELSE 0 END), 0) AS fraud_count,
                    ROUND(COALESCE(SUM(CASE WHEN CAST(prediction AS INT) = 1 THEN amount ELSE 0.0 END), 0.0), 2) AS suspect_amount
                FROM fraud_scores
                GROUP BY type
                ORDER BY transaction_count DESC
                """
            ).collect()
        ]

        window_breakdown = [
            {
                "window_start": str(row["window_start"]),
                "window_end": str(row["window_end"]),
                "transaction_count": int(row["transaction_count"]),
                "fraud_count": int(row["fraud_count"]),
                "suspect_amount": float(row["suspect_amount"]),
            }
            for row in spark.sql(
                """
                SELECT
                    WINDOW(event_timestamp, '1 minute').start AS window_start,
                    WINDOW(event_timestamp, '1 minute').end AS window_end,
                    COUNT(*) AS transaction_count,
                    COALESCE(SUM(CASE WHEN CAST(prediction AS INT) = 1 THEN 1 ELSE 0 END), 0) AS fraud_count,
                    ROUND(COALESCE(SUM(CASE WHEN CAST(prediction AS INT) = 1 THEN amount ELSE 0.0 END), 0.0), 2) AS suspect_amount
                FROM fraud_scores
                WHERE event_timestamp IS NOT NULL
                GROUP BY WINDOW(event_timestamp, '1 minute')
                ORDER BY window_start DESC
                LIMIT 20
                """
            ).collect()
        ]

        report = _to_jsonable(
            {
                "hudi_base_path": hudi_base_path,
                "summary": summary_row.asDict() if summary_row else {},
                "by_risk_level": risk_breakdown,
                "by_transaction_type": type_breakdown,
                "recent_1m_windows": window_breakdown,
            }
        )

        Path(report_path).parent.mkdir(parents=True, exist_ok=True)
        with open(report_path, "w", encoding="utf-8") as report_file:
            json.dump(report, report_file, indent=2)
        LOGGER.info("Spark SQL analytics report saved to %s", report_path)
        return report
    finally:
        spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Spark SQL fraud analytics over Hudi scores.")
    parser.add_argument(
        "--hudi-base-path",
        default=os.getenv("HUDI_BASE_PATH", "/opt/adia/output/fraud_scores"),
        help="Path to the Hudi fraud_scores table.",
    )
    parser.add_argument(
        "--report-path",
        default=os.getenv("ANALYTICS_REPORT_PATH", "/opt/adia/output/reports/spark_sql_analytics.json"),
        help="Output JSON report path.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    args = parse_args()
    result = run_sql_analytics(args.hudi_base_path, args.report_path)
    print(json.dumps(result, indent=2))
