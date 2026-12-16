"""Shared Windows-compatible PySpark session helper for Group D Week 2 pipelines."""

from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_RAW_MOVIELENS = PROJECT_ROOT / "data" / "raw" / "movielens"
DATA_RAW_TMDB = PROJECT_ROOT / "data" / "raw" / "tmdb"
DATA_PROCESSED = PROJECT_ROOT / "data" / "processed"
DATA_ANALYTICAL = PROJECT_ROOT / "data" / "analytical"
REPORTS_DIR = PROJECT_ROOT / "reports"


def get_spark_session(
    app_name: str,
    driver_memory: str | None = None,
    shuffle_partitions: int = 16,
) -> SparkSession:
    """Create a local PySpark SparkSession configured cleanly for Windows 11.

    Args:
        app_name: Display name for the Spark application.
        driver_memory: JVM heap size for driver (defaults to SPARK_DRIVER_MEMORY or '4g').
        shuffle_partitions: Number of shuffle partitions (kept modest for local execution).

    Returns:
        Configured SparkSession instance.
    """
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    resolved_memory = driver_memory or os.environ.get("SPARK_DRIVER_MEMORY", "4g")

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", resolved_memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        # Override any fs.defaultFS=hdfs://localhost:9000 in C:\hadoop\etc\hadoop\core-site.xml
        .config("spark.hadoop.fs.defaultFS", "file:///")
    )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
