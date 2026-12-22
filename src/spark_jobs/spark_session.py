import os
from pyspark.sql import SparkSession


# Exact compatible JARs for PySpark 3.5.3 (Hadoop 3.3.4) + Delta Lake 3.2.1
SPARK_PACKAGES = ",".join([
    "io.delta:delta-spark_2.12:3.2.1",
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
])


def get_spark_session(app_name: str) -> SparkSession:
    """Create a laptop-friendly local SparkSession connected to MinIO + Delta Lake."""
    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    minio_user = os.getenv("MINIO_ROOT_USER", "minioadmin")
    minio_password = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[2]")  # Use 2 cores so laptop stays responsive
        .config("spark.driver.memory", "2g")
        .config("spark.jars.packages", SPARK_PACKAGES)
        .config("spark.jars.ivy", "/tmp/.ivy2")
        # Keep wall-clock timestamps untouched (prevents host-timezone shifting)
        .config("spark.sql.session.timeZone", "UTC")
        # Enable Delta Lake
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # Connect Spark to MinIO using the S3A connector
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", minio_user)
        .config("spark.hadoop.fs.s3a.secret.key", minio_password)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    # Reduce noisy Spark INFO logs so printed reports stay clean
    spark.sparkContext.setLogLevel("ERROR")
    return spark
