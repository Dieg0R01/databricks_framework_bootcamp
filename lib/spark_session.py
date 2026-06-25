"""SparkSession factory for local and Databricks profiles."""

from __future__ import annotations

from pyspark.sql import SparkSession

from lib.config import ExecutionProfile

DELTA_PACKAGE = "io.delta:delta-spark_2.12:3.2.0"


def build_spark_session(profile: ExecutionProfile) -> SparkSession:
    builder = SparkSession.builder.appName(
        profile.spark_conf.get("spark.app.name", "metadata-ingestion")
    )

    builder = builder.config("spark.jars.packages", DELTA_PACKAGE)

    for key, value in profile.spark_conf.items():
        if key == "spark.app.name":
            continue
        builder = builder.config(key, value)

    if profile.name == "local" and "spark.master" not in profile.spark_conf:
        builder = builder.master("local[*]")

    if "spark.sql.extensions" not in profile.spark_conf:
        builder = builder.config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        ).config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )

    return builder.getOrCreate()
