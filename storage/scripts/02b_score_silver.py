import os
from pyspark.ml import PipelineModel
from processing.prediction.scorer import score_dataframe
from processing.streaming.score_transactions import write_hudi_scores
from storage.hudi.spark_s3a_session import get_spark_session
from storage.hudi.hudi_config import PATHS


def score_silver_to_hudi(model_path: str) -> None:
    if not os.path.exists(model_path):
        raise FileNotFoundError(
            f"[SCORING] Trained model not found at {model_path}. Run spark-train first."
        )

    spark = get_spark_session("ADIA01-Silver-ML-Scoring")
    try:
        model = PipelineModel.load(model_path)
        silver_df = spark.read.format("hudi").load(PATHS["silver_transactions"])

        # Drop Hudi internal metadata columns before writing into a different Hudi table
        hoodie_meta_cols = [c for c in silver_df.columns if c.startswith("_hoodie_")]
        clean_silver_df = silver_df.drop(*hoodie_meta_cols)

        scored_df = score_dataframe(clean_silver_df, model)
        write_hudi_scores(scored_df, PATHS["silver_fraud_scores"])
        print(f"[SILVER SCORES] Upserted ML predictions to {PATHS['silver_fraud_scores']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    model_path = os.getenv("MODEL_PATH", "/opt/adia/output/models/fraud")
    score_silver_to_hudi(model_path)