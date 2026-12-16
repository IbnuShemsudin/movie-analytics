"""PySpark ingestion pipeline for MovieLens 25M raw CSV datasets (Bronze layer)."""

from __future__ import annotations

import json
import logging
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

# Support running as either `python -m src.ingestion.ingest_movielens` or `python src/ingestion/ingest_movielens.py`
_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from src.ingestion.spark_utils import (
    DATA_PROCESSED,
    DATA_RAW_MOVIELENS,
    REPORTS_DIR,
    get_spark_session,
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("ingest_movielens")

BRONZE_DIR = DATA_PROCESSED / "bronze"


@dataclass(frozen=True)
class TableSpec:
    """Configuration for ingesting one MovieLens CSV table into Bronze Parquet."""

    name: str
    filename: str
    schema: StructType
    target_partitions: int
    use_coalesce: bool


MOVIELENS_SPECS: tuple[TableSpec, ...] = (
    TableSpec(
        name="movies",
        filename="movies.csv",
        schema=StructType(
            [
                StructField("movieId", IntegerType(), nullable=False),
                StructField("title", StringType(), nullable=True),
                StructField("genres", StringType(), nullable=True),
            ]
        ),
        target_partitions=1,
        use_coalesce=True,
    ),
    TableSpec(
        name="ratings",
        filename="ratings.csv",
        schema=StructType(
            [
                StructField("userId", IntegerType(), nullable=False),
                StructField("movieId", IntegerType(), nullable=False),
                StructField("rating", DoubleType(), nullable=True),
                StructField("timestamp", LongType(), nullable=True),
            ]
        ),
        target_partitions=8,
        use_coalesce=False,
    ),
    TableSpec(
        name="tags",
        filename="tags.csv",
        schema=StructType(
            [
                StructField("userId", IntegerType(), nullable=False),
                StructField("movieId", IntegerType(), nullable=False),
                StructField("tag", StringType(), nullable=True),
                StructField("timestamp", LongType(), nullable=True),
            ]
        ),
        target_partitions=2,
        use_coalesce=True,
    ),
    TableSpec(
        name="links",
        filename="links.csv",
        schema=StructType(
            [
                StructField("movieId", IntegerType(), nullable=False),
                # Keep imdbId as StringType so leading zeros (e.g., "0114709") are preserved.
                StructField("imdbId", StringType(), nullable=True),
                StructField("tmdbId", IntegerType(), nullable=True),
            ]
        ),
        target_partitions=1,
        use_coalesce=True,
    ),
    TableSpec(
        name="genome_scores",
        filename="genome-scores.csv",
        schema=StructType(
            [
                StructField("movieId", IntegerType(), nullable=False),
                StructField("tagId", IntegerType(), nullable=False),
                StructField("relevance", DoubleType(), nullable=True),
            ]
        ),
        target_partitions=4,
        use_coalesce=False,
    ),
    TableSpec(
        name="genome_tags",
        filename="genome-tags.csv",
        schema=StructType(
            [
                StructField("tagId", IntegerType(), nullable=False),
                StructField("tag", StringType(), nullable=True),
            ]
        ),
        target_partitions=1,
        use_coalesce=True,
    ),
)


def validate_raw_files(raw_dir: Path = DATA_RAW_MOVIELENS) -> None:
    """Verify all expected MovieLens CSV files exist before launching Spark."""
    if not raw_dir.exists():
        raise FileNotFoundError(f"Raw MovieLens directory does not exist: {raw_dir}")

    missing = [spec.filename for spec in MOVIELENS_SPECS if not (raw_dir / spec.filename).exists()]
    if missing:
        raise FileNotFoundError(
            f"Missing MovieLens CSV file(s) in {raw_dir}: {', '.join(missing)}"
        )


def read_movielens_csv(
    spark: SparkSession,
    spec: TableSpec,
    raw_dir: Path = DATA_RAW_MOVIELENS,
) -> DataFrame:
    """Read a raw MovieLens CSV using an explicit schema and safe CSV parsing options."""
    csv_path = str(raw_dir / spec.filename)
    return (
        spark.read.option("header", "true")
        .option("quote", '"')
        .option("escape", '"')
        .option("multiLine", "false")
        .option("mode", "PERMISSIVE")
        .schema(spec.schema)
        .csv(csv_path)
    )


def dir_size_mb(path: Path) -> float:
    """Return total size in MB of all files inside a Parquet output directory."""
    total_bytes = sum(p.stat().st_size for p in path.rglob("*") if p.is_file())
    return round(total_bytes / (1024 * 1024), 2)


def ingest_table(
    spark: SparkSession,
    spec: TableSpec,
    raw_dir: Path = DATA_RAW_MOVIELENS,
    output_root: Path = BRONZE_DIR,
) -> dict:
    """Ingest one MovieLens CSV into Bronze Parquet and return execution metrics."""
    started = time.perf_counter()
    target_dir = output_root / spec.name

    logger.info("Reading %s with explicit schema (%d columns)...", spec.filename, len(spec.schema))
    df = read_movielens_csv(spark, spec, raw_dir=raw_dir)

    writer_df = (
        df.coalesce(spec.target_partitions)
        if spec.use_coalesce
        else df.repartition(spec.target_partitions)
    )

    logger.info("Writing %s to Bronze Parquet: %s", spec.name, target_dir)
    writer_df.write.mode("overwrite").parquet(str(target_dir))

    # Read back from Parquet to verify persisted count and file layout without touching Pandas.
    persisted_df = spark.read.parquet(str(target_dir))
    persisted_rows = int(persisted_df.count())
    parquet_files = len(list(target_dir.glob("*.parquet")))
    parquet_mb = dir_size_mb(target_dir)
    elapsed_s = round(time.perf_counter() - started, 2)

    logger.info(
        "Ingested %-14s | rows=%10s | parquet_files=%d | size=%.2f MB | time=%.2fs",
        spec.name,
        f"{persisted_rows:,}",
        parquet_files,
        parquet_mb,
        elapsed_s,
    )

    return {
        "table": spec.name,
        "source_csv": spec.filename,
        "output_dir": str(target_dir),
        "rows_persisted": persisted_rows,
        "parquet_files": parquet_files,
        "parquet_size_mb": parquet_mb,
        "elapsed_seconds": elapsed_s,
        "columns": [f.name for f in spec.schema.fields],
    }


def ingest_all_tables(
    raw_dir: Path = DATA_RAW_MOVIELENS,
    output_root: Path = BRONZE_DIR,
) -> dict:
    """Run full PySpark Bronze ingestion across all six MovieLens 25M CSV tables."""
    validate_raw_files(raw_dir)
    output_root.mkdir(parents=True, exist_ok=True)
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)

    overall_start = time.perf_counter()
    spark = get_spark_session("GroupD-Week2-IngestMovieLens")
    try:
        results = [
            ingest_table(spark, spec, raw_dir=raw_dir, output_root=output_root)
            for spec in MOVIELENS_SPECS
        ]
    finally:
        spark.stop()

    summary = {
        "generated_at_utc": datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "raw_dir": str(raw_dir),
        "bronze_dir": str(output_root),
        "total_elapsed_seconds": round(time.perf_counter() - overall_start, 2),
        "tables": results,
    }

    summary_path = REPORTS_DIR / "movielens_ingestion_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    logger.info("Saved ingestion summary to: %s", summary_path)
    return summary


def main() -> int:
    """CLI entry point for MovieLens 25M PySpark ingestion."""
    try:
        summary = ingest_all_tables()
        print(
            f"\nMovieLens ingestion complete in {summary['total_elapsed_seconds']}s "
            f"({len(summary['tables'])} tables written to {summary['bronze_dir']})."
        )
        return 0
    except Exception as exc:
        logger.exception("MovieLens ingestion failed: %s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
