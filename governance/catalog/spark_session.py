"""Tạo SparkSession dùng chung (Delta Lake + Hive Metastore) cho cả nhóm."""

from pyspark.sql import SparkSession


def get_spark(app_name: str, local: bool = False) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
    )
    if local:
        builder = builder.master("local[*]").config("spark.sql.shuffle.partitions", "4")
    else:
        builder = builder.enableHiveSupport()
    return builder.getOrCreate()
