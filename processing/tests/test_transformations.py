import json
import unittest

from pyspark.ml.linalg import Vectors
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from processing.cleaning.transformations import (
    FEATURE_COLUMNS,
    add_model_features,
    add_quality_flags,
    clean_transactions,
    partition_transactions,
)
from processing.prediction.scorer import compute_windowed_metrics, format_alert_records
from processing.training.train_model import (
    downsample_majority_class,
    select_validation_threshold,
)


class TransactionTransformationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("adia-transformation-tests")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_cleaning_deduplicates_and_rejects_invalid_amount(self) -> None:
        columns = [
            "transaction_id",
            "step",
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
            "ingestion_timestamp",
        ]
        rows = [
            ("txn-1", 1, "TRANSFER", 10.0, "C1", 20.0, 10.0, "M1", 0.0, 10.0, 1, 0, "2026-11-20T12:00:00Z"),
            ("txn-1", 1, "TRANSFER", 10.0, "C1", 20.0, 10.0, "M1", 0.0, 10.0, 1, 0, "2026-11-20T12:00:00Z"),
            ("txn-2", 1, "TRANSFER", -1.0, "C2", 20.0, 21.0, "M2", 0.0, 0.0, 0, 0, "2026-11-20T12:00:00Z"),
            ("txn-3", 1, "TRANSFER", float("inf"), "C3", 20.0, 10.0, "M3", 0.0, 10.0, 0, 0, "2026-11-20T12:00:00Z"),
        ]
        dataframe = self.spark.createDataFrame(rows, columns)

        result = clean_transactions(
            dataframe,
            require_event_fields=True,
            require_label=True,
        )

        self.assertEqual(result.count(), 1)
        self.assertEqual(result.first()["transaction_id"], "txn-1")

    def test_model_features_exclude_target_and_dataset_flag(self) -> None:
        source = self.spark.createDataFrame(
            [(1, "TRANSFER", 10.0, 20.0, 10.0, 0.0, 10.0, 1, 1)],
            [
                "step",
                "type",
                "amount",
                "oldbalanceOrg",
                "newbalanceOrig",
                "oldbalanceDest",
                "newbalanceDest",
                "isFraud",
                "isFlaggedFraud",
            ],
        )

        result = add_model_features(source)

        self.assertNotIn("isFraud", FEATURE_COLUMNS)
        self.assertNotIn("isFlaggedFraud", FEATURE_COLUMNS)
        self.assertEqual(result.first()["amount_to_origin_balance_ratio"], 0.5)

    def test_downsampling_caps_non_fraud_rows_without_dropping_fraud(self) -> None:
        rows = [(0.0,) for _ in range(100)] + [(1.0,) for _ in range(10)]
        training = self.spark.createDataFrame(rows, ["label"])

        sampled, fraction, _ = downsample_majority_class(
            training,
            target_negative_to_fraud_ratio=2,
            seed=7,
        )
        counts = {
            row["label"]: row["count"]
            for row in sampled.groupBy("label").count().collect()
        }

        self.assertEqual(counts[1.0], 10)
        self.assertEqual(fraction, 0.2)
        self.assertLess(counts[0.0], 100)

    def test_threshold_is_selected_using_validation_f1(self) -> None:
        rows = [
            (0.0, Vectors.dense([1.0 - score, score]), Vectors.dense([1.0 - score, score]))
            for score in (0.1, 0.2, 0.3, 0.4)
        ] + [
            (1.0, Vectors.dense([1.0 - score, score]), Vectors.dense([1.0 - score, score]))
            for score in (0.6, 0.7, 0.8, 0.9)
        ]
        predictions = self.spark.createDataFrame(
            rows,
            ["label", "probability", "rawPrediction"],
        )

        threshold, metrics = select_validation_threshold(predictions)

        self.assertEqual(threshold, 0.45)
        self.assertEqual(metrics["f1_score"], 1.0)
        self.assertEqual(metrics["recall"], 1.0)

    def test_partition_transactions_isolates_invalid_rows(self) -> None:
        columns = [
            "transaction_id",
            "step",
            "type",
            "amount",
            "nameOrig",
            "oldbalanceOrg",
            "newbalanceOrig",
            "nameDest",
            "oldbalanceDest",
            "newbalanceDest",
            "ingestion_timestamp",
        ]
        rows = [
            ("txn-ok", 1, "TRANSFER", 100.0, "C1", 200.0, 100.0, "M1", 0.0, 100.0, "2026-11-20T12:00:00Z"),
            ("txn-bad-type", 1, "UNKNOWN", 100.0, "C2", 200.0, 100.0, "M2", 0.0, 100.0, "2026-11-20T12:00:00Z"),
            ("txn-bad-ts", 1, "PAYMENT", 50.0, "C3", 100.0, 50.0, "M3", 0.0, 50.0, "not-a-timestamp"),
        ]
        dataframe = self.spark.createDataFrame(rows, columns)

        valid, invalid = partition_transactions(dataframe, require_event_fields=True)

        self.assertEqual(valid.count(), 1)
        self.assertEqual(valid.first()["transaction_id"], "txn-ok")
        self.assertEqual(invalid.count(), 2)
        reasons = {
            row["transaction_id"]: row["rejection_reason"]
            for row in invalid.select("transaction_id", "rejection_reason").collect()
        }
        self.assertEqual(reasons["txn-bad-type"], "INVALID_TYPE")
        self.assertEqual(reasons["txn-bad-ts"], "INVALID_TIMESTAMP")

    def test_normalization_account_ids_dedup_and_quality_flags(self) -> None:
        columns = [
            "step",
            "type",
            "amount",
            "nameOrig",
            "oldbalanceOrg",
            "newbalanceOrig",
            "nameDest",
            "oldbalanceDest",
            "newbalanceDest",
            "isFraud",
        ]
        rows = [
            (25, " transfer ", 500.0, " C100 ", 1000.0, 500.0, " M200 ", 0.0, 0.0, 0),
            (25, "TRANSFER", 500.0, "C100", 1000.0, 500.0, "M200", 0.0, 0.0, 0),
            (25, "TRANSFER", 500.0, "BAD_ACCT", 1000.0, 500.0, "C300", 0.0, 500.0, 0),
        ]
        dataframe = self.spark.createDataFrame(rows, columns)

        valid, invalid = partition_transactions(
            dataframe,
            require_label=True,
            deduplicate_all_columns=True,
        )
        flagged = add_quality_flags(valid).first()

        self.assertEqual(valid.count(), 1)
        self.assertEqual(invalid.count(), 1)
        self.assertEqual(invalid.first()["rejection_reason"], "INVALID_NAME_ORIG")
        self.assertEqual(flagged["type"], "TRANSFER")
        self.assertEqual(flagged["nameOrig"], "C100")
        self.assertEqual(flagged["day"], 1)
        self.assertEqual(flagged["hour_of_day"], 1)
        self.assertTrue(flagged["is_merchant_dest"])
        self.assertFalse(flagged["orig_balance_mismatch"])

    def test_format_alert_records_matches_contract(self) -> None:
        scored = self.spark.createDataFrame(
            [
                ("txn-high", 0.97123456, 1.0, "HIGH"),
                ("txn-med", 0.65, 1.0, "MEDIUM"),
                ("txn-low", 0.05, 0.0, "LOW"),
            ],
            ["transaction_id", "fraud_score", "prediction", "risk_level"],
        ).withColumn("detection_timestamp", F.to_timestamp(F.lit("2026-11-20T12:00:05Z")))

        alerts = format_alert_records(scored).orderBy("key").collect()

        self.assertEqual(len(alerts), 2)
        payload = json.loads(alerts[0]["value"])
        self.assertEqual(payload["transaction_id"], "txn-high")
        self.assertEqual(payload["prediction"], 1)
        self.assertIsInstance(payload["prediction"], int)
        self.assertEqual(payload["risk_level"], "HIGH")
        self.assertEqual(payload["detection_timestamp"], "2026-11-20T12:00:05Z")

    def test_compute_windowed_metrics_aggregates_by_time_window_and_type(self) -> None:
        scored = self.spark.createDataFrame(
            [
                ("TRANSFER", 500.0, 1.0, "HIGH", "2026-11-20T12:00:10Z"),
                ("TRANSFER", 100.0, 0.0, "LOW", "2026-11-20T12:00:40Z"),
                ("PAYMENT", 50.0, 0.0, "LOW", "2026-11-20T12:02:10Z"),
            ],
            ["type", "amount", "prediction", "risk_level", "ingestion_timestamp"],
        ).withColumn("event_timestamp", F.to_timestamp("ingestion_timestamp"))

        windowed = compute_windowed_metrics(scored, window_duration="1 minute").orderBy(
            "window_start"
        ).collect()

        self.assertEqual(len(windowed), 2)
        self.assertEqual(windowed[0]["type"], "TRANSFER")
        self.assertEqual(windowed[0]["transaction_count"], 2)
        self.assertEqual(windowed[0]["fraud_count"], 1)
        self.assertEqual(windowed[0]["suspect_amount"], 500.0)
        self.assertEqual(windowed[0]["fraud_rate"], 0.5)


if __name__ == "__main__":
    unittest.main()
