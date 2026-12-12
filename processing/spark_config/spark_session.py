import os

from pyspark.sql import SparkSession


def create_spark_session(app_name: str) -> SparkSession:
    """Create the shared Spark session with Kafka, Hudi, and optional MinIO support."""
    shuffle_partitions = os.getenv("SPARK_SHUFFLE_PARTITIONS", "8")
    default_parallelism = os.getenv("SPARK_DEFAULT_PARALLELISM", "4")

    builder = (
        SparkSession.builder.appName(app_name)
        .config(
            "spark.sql.extensions",
            "org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.hudi.catalog.HoodieCatalog",
        )
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
        .config("spark.sql.hive.convertMetastoreParquet", "false")
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        .config("spark.default.parallelism", default_parallelism)
        .config("spark.sql.session.timeZone", "UTC")
    )

    # Per-job resources so several jobs can share the 4-core / 4G worker.
    executor_memory = os.getenv("SPARK_EXECUTOR_MEMORY")
    if executor_memory:
        builder = builder.config("spark.executor.memory", executor_memory)
    cores_max = os.getenv("SPARK_CORES_MAX")
    if cores_max:
        builder = builder.config("spark.cores.max", cores_max)

    s3_endpoint = os.getenv("S3_ENDPOINT")
    if s3_endpoint:
        builder = (
            builder.config(
                "spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem",
            )
            .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config(
                "spark.hadoop.fs.s3a.connection.ssl.enabled",
                os.getenv("S3_USE_SSL", "false"),
            )
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
            .config(
                "spark.hadoop.fs.s3a.access.key",
                os.getenv("S3_ACCESS_KEY", ""),
            )
            .config(
                "spark.hadoop.fs.s3a.secret.key",
                os.getenv("S3_SECRET_KEY", ""),
            )
            .config("spark.hadoop.fs.s3a.endpoint.region", os.getenv("S3_REGION", "us-east-1"))
        )

    return builder.getOrCreate()
