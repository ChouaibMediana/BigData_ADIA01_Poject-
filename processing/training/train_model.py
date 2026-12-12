import argparse
import json
import logging
import os
from pathlib import Path
from typing import Any, Dict, Tuple

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark import StorageLevel

from processing.cleaning.transformations import (
    FEATURE_COLUMNS,
    add_model_features,
    clean_transactions,
)
from processing.spark_config.spark_session import create_spark_session


LOGGER = logging.getLogger("adia.training")


def build_pipeline(classifier: Any) -> Pipeline:
    categorical = StringIndexer(
        inputCol="type",
        outputCol="type_index",
        handleInvalid="keep",
    )
    encoder = OneHotEncoder(
        inputCols=["type_index"],
        outputCols=["type_vector"],
        handleInvalid="keep",
    )
    assembler = VectorAssembler(
        inputCols=[*FEATURE_COLUMNS, "type_vector"],
        outputCol="features",
        handleInvalid="error",
    )
    return Pipeline(stages=[categorical, encoder, assembler, classifier])


def add_class_weights(training: DataFrame) -> DataFrame:
    counts = get_class_counts(training)
    if set(counts) != {0, 1} or min(counts.values()) == 0:
        raise ValueError(
            "The training split must contain both fraud labels (0 and 1). "
            "Use a larger dataset or a different split seed."
        )

    total = sum(counts.values())
    weights = {label: total / (2.0 * count) for label, count in counts.items()}
    return training.withColumn(
        "class_weight",
        F.when(F.col("label") == 1, F.lit(weights[1])).otherwise(F.lit(weights[0])),
    )


def get_class_counts(dataframe: DataFrame) -> Dict[int, int]:
    return {
        int(row["label"]): int(row["count"])
        for row in dataframe.groupBy("label").count().collect()
    }


def require_both_classes(dataframe: DataFrame, split_name: str) -> Dict[int, int]:
    counts = get_class_counts(dataframe)
    if set(counts) != {0, 1} or min(counts.values()) == 0:
        raise ValueError(f"The {split_name} split must contain fraud and non-fraud rows")
    return counts


def downsample_majority_class(
    training: DataFrame,
    target_negative_to_fraud_ratio: int,
    seed: int,
) -> Tuple[DataFrame, float, Dict[int, int]]:
    if target_negative_to_fraud_ratio < 1:
        raise ValueError("target_negative_to_fraud_ratio must be at least 1")
    counts = require_both_classes(training, "training")
    negative_fraction = min(
        1.0,
        target_negative_to_fraud_ratio * counts[1] / counts[0],
    )
    if negative_fraction == 1.0:
        return training, negative_fraction, counts

    sampled = training.sampleBy(
        "label",
        fractions={0.0: negative_fraction, 1.0: 1.0},
        seed=seed,
    )
    return sampled, negative_fraction, counts


def confusion_metrics(predictions: DataFrame) -> Dict[str, Any]:
    confusion = predictions.agg(
        F.sum(F.when((F.col("label") == 1) & (F.col("prediction") == 1), 1).otherwise(0)).alias("tp"),
        F.sum(F.when((F.col("label") == 0) & (F.col("prediction") == 1), 1).otherwise(0)).alias("fp"),
        F.sum(F.when((F.col("label") == 1) & (F.col("prediction") == 0), 1).otherwise(0)).alias("fn"),
        F.sum(F.when((F.col("label") == 0) & (F.col("prediction") == 0), 1).otherwise(0)).alias("tn"),
    ).first()
    tp, fp, fn, tn = (int(confusion[key] or 0) for key in ("tp", "fp", "fn", "tn"))
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {
        "precision": precision,
        "recall": recall,
        "f1_score": f1,
        "confusion_matrix": {
            "true_positive": tp,
            "false_positive": fp,
            "false_negative": fn,
            "true_negative": tn,
        },
        "rows": tp + fp + fn + tn,
    }


def add_auc_metrics(predictions: DataFrame, metrics: Dict[str, Any]) -> Dict[str, Any]:
    evaluator = BinaryClassificationEvaluator(
        labelCol="label",
        rawPredictionCol="rawPrediction",
    )
    metrics["area_under_pr"] = evaluator.evaluate(
        predictions,
        {evaluator.metricName: "areaUnderPR"},
    )
    metrics["area_under_roc"] = evaluator.evaluate(
        predictions,
        {evaluator.metricName: "areaUnderROC"},
    )
    return metrics


def select_validation_threshold(predictions: DataFrame) -> Tuple[float, Dict[str, Any]]:
    scores = predictions.withColumn(
        "_fraud_score",
        vector_to_array("probability")[1],
    )
    thresholds = [round(index / 20, 2) for index in range(1, 20)]
    aggregates = []
    for index, threshold in enumerate(thresholds):
        predicted_fraud = F.col("_fraud_score") >= threshold
        aggregates.extend(
            [
                F.sum(
                    F.when((F.col("label") == 1) & predicted_fraud, 1).otherwise(0)
                ).alias(f"tp_{index}"),
                F.sum(
                    F.when((F.col("label") == 0) & predicted_fraud, 1).otherwise(0)
                ).alias(f"fp_{index}"),
                F.sum(
                    F.when((F.col("label") == 1) & ~predicted_fraud, 1).otherwise(0)
                ).alias(f"fn_{index}"),
                F.sum(
                    F.when((F.col("label") == 0) & ~predicted_fraud, 1).otherwise(0)
                ).alias(f"tn_{index}"),
            ]
        )
    counts = scores.agg(*aggregates).first().asDict()

    candidates = []
    for index, threshold in enumerate(thresholds):
        tp, fp, fn, tn = (
            int(counts[f"{metric}_{index}"] or 0)
            for metric in ("tp", "fp", "fn", "tn")
        )
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        candidates.append(
            (
                (f1, recall, precision),
                threshold,
                {
                    "precision": precision,
                    "recall": recall,
                    "f1_score": f1,
                    "confusion_matrix": {
                        "true_positive": tp,
                        "false_positive": fp,
                        "false_negative": fn,
                        "true_negative": tn,
                    },
                    "rows": tp + fp + fn + tn,
                },
            )
        )
    _, selected_threshold, metrics = max(candidates, key=lambda candidate: candidate[0])
    return selected_threshold, add_auc_metrics(predictions, metrics)


def evaluate_predictions(predictions: DataFrame, threshold: float) -> Dict[str, Any]:
    calibrated = predictions.withColumn(
        "prediction",
        (
            vector_to_array("probability")[1] >= threshold
        ).cast("double"),
    )
    return add_auc_metrics(calibrated, confusion_metrics(calibrated))


def read_dataset(spark: Any, dataset_path: str) -> DataFrame:
    """Read the raw PaySim CSV or the cleaned Parquet produced by clean_dataset.py."""
    if dataset_path.lower().endswith(".csv"):
        return (
            spark.read.option("header", True)
            .option("mode", "PERMISSIVE")
            .option("inferSchema", False)
            .csv(dataset_path)
        )
    return spark.read.parquet(dataset_path)


def default_dataset_path() -> str:
    clean_path = os.getenv("CLEAN_DATA_PATH", "")
    if clean_path and os.path.isdir(clean_path):
        return clean_path
    return os.getenv("PAYSIM_PATH", "/opt/adia/data/paysim.csv")


def train_and_evaluate(
    dataset_path: str,
    output_dir: str,
    test_ratio: float = 0.2,
    validation_ratio: float = 0.2,
    target_negative_to_fraud_ratio: int = 10,
    seed: int = 42,
) -> Tuple[str, Dict[str, Any]]:
    if not 0 < test_ratio < 1 or not 0 < validation_ratio < 1:
        raise ValueError("test_ratio and validation_ratio must be between 0 and 1")
    if test_ratio + validation_ratio >= 1:
        raise ValueError("test_ratio and validation_ratio must sum to less than 1")
    if target_negative_to_fraud_ratio < 1:
        raise ValueError("target_negative_to_fraud_ratio must be at least 1")
    if not os.path.exists(dataset_path):
        raise FileNotFoundError(f"PaySim dataset not found: {dataset_path}")

    spark = create_spark_session("adia-fraud-training")
    try:
        LOGGER.info("Training on %s", dataset_path)
        data = read_dataset(spark, dataset_path)
        data = clean_transactions(data, require_label=True)
        data = add_model_features(data).withColumn("label", F.col("isFraud").cast("double"))
        data = data.select(*FEATURE_COLUMNS, "type", "label").persist(StorageLevel.DISK_ONLY)
        class_counts = require_both_classes(data, "dataset")
        total_rows = sum(class_counts.values())
        fraud_rate = class_counts[1] / total_rows

        train, validation, test = data.randomSplit(
            [1.0 - test_ratio - validation_ratio, validation_ratio, test_ratio],
            seed=seed,
        )
        validation = validation.persist(StorageLevel.DISK_ONLY)
        test = test.persist(StorageLevel.DISK_ONLY)
        validation_counts = require_both_classes(validation, "validation")
        test_counts = require_both_classes(test, "test")
        training_sample, negative_fraction, train_counts = downsample_majority_class(
            train,
            target_negative_to_fraud_ratio,
            seed,
        )
        weighted_train = add_class_weights(training_sample).cache()
        validation = validation.persist(StorageLevel.DISK_ONLY)
        training_sample_rows = weighted_train.count()

        model_candidates = {
            "random_forest": RandomForestClassifier(
                labelCol="label",
                featuresCol="features",
                weightCol="class_weight",
                numTrees=50,
                maxDepth=6,
                minInstancesPerNode=5,
                seed=seed,
            ),
            "gradient_boosted_trees": GBTClassifier(
                labelCol="label",
                featuresCol="features",
                weightCol="class_weight",
                maxIter=30,
                maxDepth=4,
                minInstancesPerNode=5,
                subsamplingRate=0.8,
                seed=seed,
            ),
        }
        reports: Dict[str, Any] = {}
        fitted_models = {}
        selected_thresholds = {}
        for name, classifier in model_candidates.items():
            LOGGER.info("Training %s", name)
            model = build_pipeline(classifier).fit(weighted_train)
            predictions = model.transform(validation).cache()
            threshold, metrics = select_validation_threshold(predictions)
            reports[name] = {
                "validation_threshold": threshold,
                "validation_metrics": metrics,
            }
            predictions.unpersist()
            fitted_models[name] = model
            selected_thresholds[name] = threshold
            LOGGER.info("%s validation metrics: %s", name, reports[name])

        selected_name = max(
            reports,
            key=lambda name: (
                reports[name]["validation_metrics"]["recall"],
                reports[name]["validation_metrics"]["f1_score"],
                reports[name]["validation_metrics"]["precision"],
            ),
        )
        selected_model = fitted_models[selected_name]
        selected_threshold = selected_thresholds[selected_name]
        selected_model.stages[-1]._set(thresholds=[1.0 - selected_threshold, selected_threshold])
        model_path = os.path.join(output_dir, "models", "fraud")
        selected_model.write().overwrite().save(model_path)

        training_predictions = selected_model.transform(weighted_train).cache()
        training_metrics = evaluate_predictions(training_predictions, selected_threshold)
        training_predictions.unpersist()
        test_predictions = selected_model.transform(test).cache()
        test_metrics = evaluate_predictions(test_predictions, selected_threshold)
        test_predictions.unpersist()

        report = {
            "dataset": os.path.basename(dataset_path),
            "seed": seed,
            "test_ratio": test_ratio,
            "validation_ratio": validation_ratio,
            "valid_rows": total_rows,
            "fraud_rows": class_counts[1],
            "non_fraud_rows": class_counts[0],
            "fraud_rate": fraud_rate,
            "split_rows": {
                "training_before_sampling": sum(train_counts.values()),
                "training_after_sampling": training_sample_rows,
                "validation": sum(validation_counts.values()),
                "test": sum(test_counts.values()),
            },
            "training_sampling": {
                "target_negative_to_fraud_ratio": target_negative_to_fraud_ratio,
                "negative_sampling_fraction": negative_fraction,
            },
            "feature_columns": [*FEATURE_COLUMNS, "type"],
            "excluded_columns": ["isFraud", "isFlaggedFraud", "nameOrig", "nameDest"],
            "selection_priority": ["validation_recall", "validation_f1_score", "validation_precision"],
            "selected_model": selected_name,
            "selected_threshold": selected_threshold,
            "model_path": model_path,
            "models": reports,
            "selected_model_training_sample_metrics": training_metrics,
            "test_metrics": test_metrics,
            "generalization_gap": {
                "fraud_recall": training_metrics["recall"]
                - reports[selected_name]["validation_metrics"]["recall"],
                "area_under_roc": training_metrics["area_under_roc"]
                - reports[selected_name]["validation_metrics"]["area_under_roc"],
            },
            "generalization_gap_note": (
                "Training metrics use the downsampled training set; compare recall "
                "and ROC AUC with validation metrics, not precision or PR AUC."
            ),
        }
        report_path = os.getenv(
            "EVALUATION_REPORT_PATH",
            os.path.join(output_dir, "reports", "evaluation.json"),
        )
        Path(report_path).parent.mkdir(parents=True, exist_ok=True)
        with open(report_path, "w", encoding="utf-8") as report_file:
            json.dump(report, report_file, indent=2)
        LOGGER.info("Selected %s; evaluation report saved to %s", selected_name, report_path)
        weighted_train.unpersist()
        validation.unpersist()
        test.unpersist()
        data.unpersist()
        return model_path, report
    finally:
        spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Train and evaluate the PaySim fraud models.")
    parser.add_argument(
        "--dataset",
        default=default_dataset_path(),
        help="Cleaned Parquet directory or raw PaySim CSV path.",
    )
    parser.add_argument(
        "--output-dir",
        default="/opt/adia/output",
        help="Directory for the model and evaluation report.",
    )
    parser.add_argument("--test-ratio", type=float, default=0.2)
    parser.add_argument("--validation-ratio", type=float, default=0.2)
    parser.add_argument("--target-negative-to-fraud-ratio", type=int, default=10)
    parser.add_argument("--seed", type=int, default=42)
    return parser.parse_args()


if __name__ == "__main__":
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    arguments = parse_args()
    train_and_evaluate(
        arguments.dataset,
        arguments.output_dir,
        test_ratio=arguments.test_ratio,
        validation_ratio=arguments.validation_ratio,
        target_negative_to_fraud_ratio=arguments.target_negative_to_fraud_ratio,
        seed=arguments.seed,
    )
