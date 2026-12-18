import os

def get_silver_mor_options(table_name: str = "silver_transactions") -> dict:
    return {
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.type": "MERGE_ON_READ",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": "transaction_id",
        "hoodie.datasource.write.precombine.field": "ingestion_timestamp",
        "hoodie.datasource.write.partitionpath.field": "type",
        "hoodie.datasource.write.hive_style_partitioning": "true",
        # Local Docker tuning (keeps file sizes and shuffle overhead small)
        "hoodie.upsert.shuffle.parallelism": os.getenv("HUDI_SHUFFLE_PARALLELISM", "4"),
        "hoodie.insert.shuffle.parallelism": os.getenv("HUDI_SHUFFLE_PARALLELISM", "4"),
        "hoodie.compact.inline": "true",
        "hoodie.compact.inline.max.delta.commits": "3",
        "hoodie.metadata.enable": os.getenv("HUDI_METADATA_ENABLED", "false"),
    }

def get_gold_cow_options(table_name: str,record_key: str,precombine_field: str = "computed_at",partition_field: str = "",) -> dict:
    options = {
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": record_key,
        "hoodie.datasource.write.precombine.field": precombine_field,
        "hoodie.upsert.shuffle.parallelism": "2",
        "hoodie.insert.shuffle.parallelism": "2",
        "hoodie.metadata.enable": os.getenv("HUDI_METADATA_ENABLED", "false"),
    }
    if partition_field:
        options["hoodie.datasource.write.partitionpath.field"] = partition_field
        options["hoodie.datasource.write.hive_style_partitioning"] = "true"
    else:
        options["hoodie.datasource.write.keygenerator.class"] = (
            "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
        )
    return options

PATHS = {
    "bronze_transactions": "s3a://bronze/transactions/",
    "silver_transactions": "s3a://silver/transactions_hudi/",
    "silver_quarantine": "s3a://silver/quarantine/",
    "silver_fraud_scores": os.getenv("HUDI_BASE_PATH", "s3a://silver/fraud_scores/"),
    "gold_fraud_summary": "s3a://gold/fraud_summary/",
    "gold_fraud_by_type": "s3a://gold/fraud_by_type/",
    "gold_time_series": "s3a://gold/time_series/",
    "gold_risk_levels": "s3a://gold/risk_levels/",
}