"""Smoke test for Java 17, PySpark, DataFrame execution, and Parquet I/O on Windows."""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def configure_windows_spark_env() -> None:
    """Ensure Spark workers use the active Python interpreter (e.g., .venv)."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


def main() -> int:
    """Create a SparkSession, run a DataFrame aggregation, and test Parquet read/write."""
    configure_windows_spark_env()

    print("=== Environment Check ===")
    print(f"Python executable : {sys.executable}")
    print(f"Python version    : {sys.version.split()[0]}")
    print(f"JAVA_HOME         : {os.environ.get('JAVA_HOME', '<NOT SET>')}")
    print(f"HADOOP_HOME       : {os.environ.get('HADOOP_HOME', '<NOT SET>')}")

    spark = (
        SparkSession.builder.appName("GroupD-Week2-SparkTest")
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")
        # Override any fs.defaultFS=hdfs://localhost:9000 in C:\hadoop\etc\hadoop\core-site.xml
        # so local file paths write to disk instead of expecting a running HDFS NameNode.
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        print(f"Spark version     : {spark.version}")

        # 1. Sample DataFrame creation & aggregation test
        sample_rows = [
            (1, "Toy Story (1995)", "Animation|Children|Comedy", 4.5),
            (1, "Toy Story (1995)", "Animation|Children|Comedy", 4.0),
            (2, "Jumanji (1995)", "Adventure|Children|Fantasy", 3.5),
            (3, "Heat (1995)", "Action|Crime|Thriller", 4.5),
            (3, "Heat (1995)", "Action|Crime|Thriller", 5.0),
        ]
        columns = ["movieId", "title", "genres", "rating"]
        df = spark.createDataFrame(sample_rows, schema=columns)

        agg_df = (
            df.groupBy("movieId", "title")
            .agg(
                F.count("rating").alias("rating_count"),
                F.round(F.avg("rating"), 2).alias("avg_rating"),
            )
            .orderBy("movieId")
        )

        print("\n=== Sample Aggregation Output ===")
        agg_df.show(truncate=False)

        # 2. Parquet write & read verification (checks Windows Hadoop / winutils setup)
        with tempfile.TemporaryDirectory() as tmp_dir:
            parquet_path = str(Path(tmp_dir) / "test_movies.parquet")
            agg_df.write.mode("overwrite").parquet(parquet_path)
            loaded_df = spark.read.parquet(parquet_path)
            loaded_count = loaded_df.count()
            assert loaded_count == 3, f"Expected 3 rows from Parquet, got {loaded_count}"
            print(f"Parquet write/read test PASSED ({loaded_count} rows verified).")

        print("\nSUCCESS: PySpark environment is ready for Week 2!")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
