"""ADIA-01 KPI loader: reads Spark JSON reports, upserts KPIs into
PostgreSQL so Grafana can draw them. Idempotent, explicit source,
never invents data."""

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_ANALYTICS = "output/reports/spark_sql_analytics.json"
DEFAULT_EVALUATION = "output/reports/evaluation.json"


def read_json(path, required):
    file = Path(path)
    if not file.is_file():
        if required:
            raise SystemExit(
                f"ERROR: file not found: {path}\n"
                "Run the analytics job first. I will not invent numbers."
            )
        print(f"Note: {path} not found - skipping it.")
        return None
    with file.open(encoding="utf-8") as f:
        return json.load(f)


def parse_time(value):
    text = str(value).strip().replace("Z", "+00:00")
    moment = datetime.fromisoformat(text)
    return moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)
def parse_reports(analytics, evaluation, source, loaded_at):
    summary = analytics.get("summary") or {}
    if not summary:
        raise SystemExit("ERROR: analytics JSON has no 'summary'.")

    rows = {
        "kpi_summary": [{
            "source": source,
            "total_transactions": int(summary["total_transactions"]),
            "fraud_count": int(summary["fraud_count"]),
            "fraud_rate": float(summary["fraud_rate"]),
            "total_amount": float(summary["total_amount"]),
            "suspect_amount": float(summary["suspect_amount"]),
            "loaded_at": loaded_at,
        }],
        "kpi_by_type": [{
            "source": source,
            "type": r["type"],
            "transaction_count": int(r["transaction_count"]),
            "fraud_count": int(r["fraud_count"]),
            "suspect_amount": float(r["suspect_amount"]),
            "loaded_at": loaded_at,
        } for r in analytics.get("by_transaction_type", [])],
        "kpi_by_risk": [{
            "source": source,
            "risk_level": r["risk_level"],
            "transaction_count": int(r["transaction_count"]),
            "total_amount": float(r["total_amount"]),
            "loaded_at": loaded_at,
        } for r in analytics.get("by_risk_level", [])],
        "kpi_windows": [{
            "source": source,
            "window_start": parse_time(r["window_start"]),
            "window_end": parse_time(r["window_end"]),
            "transaction_count": int(r["transaction_count"]),
            "fraud_count": int(r["fraud_count"]),
            "suspect_amount": float(r["suspect_amount"]),
            "loaded_at": loaded_at,
        } for r in analytics.get("recent_1m_windows", [])],
        "model_metrics": [],
    }
    if evaluation:
        test = evaluation.get("test_metrics") or {}
        matrix = test.get("confusion_matrix") or {}
        rows["model_metrics"] = [{
            "source": source,
            "selected_model": evaluation["selected_model"],
            "selected_threshold": float(evaluation["selected_threshold"]),
            "valid_rows": evaluation.get("valid_rows"),
            "fraud_rows": evaluation.get("fraud_rows"),
            "test_rows": test.get("rows"),
            "precision_score": test.get("precision"),
            "recall_score": test.get("recall"),
            "f1_score": test.get("f1_score"),
            "area_under_pr": test.get("area_under_pr"),
            "area_under_roc": test.get("area_under_roc"),
            "true_positive": matrix.get("true_positive"),
            "false_positive": matrix.get("false_positive"),
            "false_negative": matrix.get("false_negative"),
            "true_negative": matrix.get("true_negative"),
            "loaded_at": loaded_at,
        }]
    return rows
KEYS = {
    "kpi_summary": ["source"],
    "kpi_by_type": ["source", "type"],
    "kpi_by_risk": ["source", "risk_level"],
    "kpi_windows": ["source", "window_start"],
    "model_metrics": ["source"],
}

SNAPSHOT_TABLES = ["kpi_by_type", "kpi_by_risk", "kpi_windows"]


def upsert(cur, table, row):
    columns = list(row)
    updates = [c for c in columns if c not in KEYS[table]]
    sql = (
        f"INSERT INTO {table} ({', '.join(columns)}) "
        f"VALUES ({', '.join('%(' + c + ')s' for c in columns)}) "
        f"ON CONFLICT ({', '.join(KEYS[table])}) DO UPDATE SET "
        + ", ".join(f"{c} = EXCLUDED.{c}" for c in updates)
    )
    cur.execute(sql, row)
def load_to_postgres(rows, source, loaded_at, analytics_path, evaluation_path):
    import psycopg

    conninfo = (
        f"host={os.getenv('KPI_DB_HOST', 'localhost')} "
        f"port={os.getenv('KPI_DB_PORT', '5433')} "
        f"dbname={os.getenv('KPI_DB_NAME', 'adia_kpis')} "
        f"user={os.getenv('KPI_DB_USER', 'adia')} "
        f"password={os.getenv('KPI_DB_PASSWORD', 'adia_local')}"
    )

    with psycopg.connect(conninfo) as conn:
        with conn.cursor() as cur:
            for table in SNAPSHOT_TABLES:
                cur.execute(f"DELETE FROM {table} WHERE source = %s", (source,))
            for table, table_rows in rows.items():
                for row in table_rows:
                    upsert(cur, table, row)
            cur.execute(
                """INSERT INTO load_runs
                       (source, loaded_at, analytics_file, evaluation_file)
                   VALUES (%s, %s, %s, %s)
                   ON CONFLICT (source) DO UPDATE SET
                       loaded_at = EXCLUDED.loaded_at,
                       analytics_file = EXCLUDED.analytics_file,
                       evaluation_file = EXCLUDED.evaluation_file""",
                (source, loaded_at, analytics_path, evaluation_path),
            )
def main():
    parser = argparse.ArgumentParser(
        description="Load ADIA-01 KPIs into PostgreSQL.")
    parser.add_argument("--source", required=True,
                        help="e.g. live_streaming, gold_ml_batch, sample_test")
    parser.add_argument("--analytics", default=DEFAULT_ANALYTICS)
    parser.add_argument("--evaluation", default=DEFAULT_EVALUATION)
    parser.add_argument("--dry-run", action="store_true",
                        help="Print the rows, do not touch the database")
    args = parser.parse_args()

    analytics = read_json(args.analytics, required=True)
    evaluation = read_json(args.evaluation, required=False)
    loaded_at = datetime.now(timezone.utc)
    rows = parse_reports(analytics, evaluation, args.source, loaded_at)

    if args.dry_run:
        print(f"DRY RUN - source={args.source}, nothing was written.")
        for table, table_rows in rows.items():
            print(f"{table}: {len(table_rows)} row(s)")
            for row in table_rows:
                print(" ", row)
        return

    load_to_postgres(rows, args.source, loaded_at, args.analytics,
                     args.evaluation if evaluation else None)
    counts = ", ".join(f"{t}={len(r)}" for t, r in rows.items())
    print(f"Loaded source={args.source} ({counts})")


if __name__ == "__main__":
    main()