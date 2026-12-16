"""PySpark ETL pipeline building the Gold analytical warehouse under `data/analytical/`."""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

# Support running as either `python -m src.etl.build_movie_warehouse` or `python src/etl/build_movie_warehouse.py`
_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from src.ingestion.ingest_movielens import ingest_all_tables
from src.ingestion.spark_utils import (
    DATA_ANALYTICAL,
    DATA_PROCESSED,
    DATA_RAW_TMDB,
    REPORTS_DIR,
    get_spark_session,
)
from src.preprocessing.clean_datasets import run_cleaning


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("build_movie_warehouse")

SILVER_DIR = DATA_PROCESSED / "silver"
TMDB_PARQUET = DATA_RAW_TMDB / "tmdb_movies.parquet"

TMDB_SCHEMA = StructType(
    [
        StructField("movieId", IntegerType(), nullable=False),
        StructField("tmdbId", IntegerType(), nullable=True),
        StructField("tmdb_title", StringType(), nullable=True),
        StructField("original_language", StringType(), nullable=True),
        StructField("release_date", StringType(), nullable=True),
        StructField("runtime", IntegerType(), nullable=True),
        StructField("popularity", DoubleType(), nullable=True),
        StructField("vote_average", DoubleType(), nullable=True),
        StructField("vote_count", IntegerType(), nullable=True),
        StructField("status", StringType(), nullable=True),
        StructField("overview", StringType(), nullable=True),
        StructField("production_companies", StringType(), nullable=True),
        StructField("fetched_at_utc", StringType(), nullable=True),
    ]
)


def dir_size_mb(path: Path) -> float:
    """Return total size in MB of files inside a Parquet output directory."""
    total_bytes = sum(p.stat().st_size for p in path.rglob("*") if p.is_file())
    return round(total_bytes / (1024 * 1024), 2)


def load_optional_tmdb(spark: SparkSession, tmdb_path: Path = TMDB_PARQUET) -> tuple[DataFrame, bool]:
    """Load optional TMDB Parquet metadata if available, else return an empty typed DataFrame."""
    if tmdb_path.exists():
        df = spark.read.parquet(str(tmdb_path))
        if not df.rdd.isEmpty():
            logger.info("Loaded optional TMDB enrichment from: %s", tmdb_path)
            return df.dropDuplicates(["movieId"]), True

    logger.info("No TMDB Parquet enrichment found; TMDB attributes will remain NULL.")
    return spark.createDataFrame([], schema=TMDB_SCHEMA), False


def build_dim_movies(
    movies_df: DataFrame,
    links_df: DataFrame,
    ratings_df: DataFrame,
    tags_df: DataFrame,
    tmdb_df: DataFrame,
) -> DataFrame:
    """Build `dim_movies` at 1-row-per-movie granularity using LEFT JOINs."""
    movie_rating_stats = ratings_df.groupBy("movieId").agg(
        F.count("rating").alias("rating_count"),
        F.round(F.avg("rating"), 4).alias("avg_rating"),
        F.min("rating").alias("min_rating"),
        F.max("rating").alias("max_rating"),
        F.round(F.stddev("rating"), 4).alias("rating_stddev"),
        F.min("rating_date").alias("first_rating_date"),
        F.max("rating_date").alias("last_rating_date"),
    )

    movie_tag_stats = tags_df.groupBy("movieId").agg(
        F.count("*").alias("tag_count"),
        F.countDistinct("userId").alias("distinct_taggers"),
    )

    tmdb_renamed = tmdb_df.select(
        F.col("movieId"),
        F.col("tmdb_title"),
        F.col("original_language").alias("tmdb_original_language"),
        F.to_date(F.col("release_date")).alias("tmdb_release_date"),
        F.col("runtime").alias("tmdb_runtime"),
        F.col("popularity").alias("tmdb_popularity"),
        F.col("vote_average").alias("tmdb_vote_average"),
        F.col("vote_count").alias("tmdb_vote_count"),
        F.col("status").alias("tmdb_status"),
        F.col("overview").alias("tmdb_overview"),
        F.col("production_companies").alias("tmdb_production_companies"),
    )

    return (
        movies_df.join(F.broadcast(links_df), on="movieId", how="left")
        .join(F.broadcast(tmdb_renamed), on="movieId", how="left")
        .join(movie_rating_stats, on="movieId", how="left")
        .join(movie_tag_stats, on="movieId", how="left")
        .withColumn("rating_count", F.coalesce(F.col("rating_count"), F.lit(0)))
        .withColumn("tag_count", F.coalesce(F.col("tag_count"), F.lit(0)))
        .withColumn("distinct_taggers", F.coalesce(F.col("distinct_taggers"), F.lit(0)))
        .withColumn("has_tmdb_metadata", F.col("tmdb_title").isNotNull())
    )


def build_dim_users(ratings_df: DataFrame, tags_df: DataFrame) -> DataFrame:
    """Build `dim_users` at 1-row-per-user granularity."""
    user_ratings = ratings_df.groupBy("userId").agg(
        F.count("rating").alias("rating_count"),
        F.round(F.avg("rating"), 4).alias("avg_rating"),
        F.round(F.stddev("rating"), 4).alias("rating_stddev"),
        F.min("rating").alias("min_rating"),
        F.max("rating").alias("max_rating"),
        F.min("rating_date").alias("first_rating_date"),
        F.max("rating_date").alias("last_rating_date"),
        F.countDistinct("rating_date").alias("active_rating_days"),
    )

    user_tags = tags_df.groupBy("userId").agg(
        F.count("*").alias("tag_count"),
    )

    return user_ratings.join(user_tags, on="userId", how="left").withColumn(
        "tag_count", F.coalesce(F.col("tag_count"), F.lit(0))
    )


def build_bridge_movie_genres(movies_df: DataFrame) -> DataFrame:
    """Explode normalized `genres_array` into `(movieId, genre)` bridge rows."""
    listed_genres = movies_df.filter(F.col("has_genres")).select(
        "movieId",
        "release_year",
        F.explode("genres_array").alias("genre"),
    )
    unlisted_genres = movies_df.filter(~F.col("has_genres")).select(
        "movieId",
        "release_year",
        F.lit("(no genres listed)").alias("genre"),
    )
    return listed_genres.unionByName(unlisted_genres)


def build_agg_genre_yearly_trends(ratings_df: DataFrame, bridge_genres_df: DataFrame) -> DataFrame:
    """Aggregate ratings by `(genre, rating_year)` for BI trend analytics."""
    return (
        ratings_df.select("userId", "movieId", "rating", "rating_year")
        .join(F.broadcast(bridge_genres_df.select("movieId", "genre")), on="movieId", how="inner")
        .groupBy("genre", "rating_year")
        .agg(
            F.count("rating").alias("rating_count"),
            F.round(F.avg("rating"), 4).alias("avg_rating"),
            F.countDistinct("movieId").alias("distinct_movies"),
            F.countDistinct("userId").alias("distinct_users"),
        )
        .orderBy("genre", "rating_year")
    )


def build_fact_genome_scores(genome_scores_df: DataFrame, genome_tags_df: DataFrame) -> DataFrame:
    """Enrich 15.5M genome relevance scores with tag labels via a broadcast join."""
    return genome_scores_df.join(
        F.broadcast(genome_tags_df.select("tagId", "tag_clean", "tag_normalized")),
        on="tagId",
        how="inner",
    ).select("movieId", "tagId", "tag_clean", "tag_normalized", "relevance")


def write_analytical_table(
    spark: SparkSession,
    df: DataFrame,
    table_name: str,
    partitions: int,
    use_coalesce: bool,
    output_root: Path = DATA_ANALYTICAL,
) -> dict:
    """Persist an analytical DataFrame to Parquet and verify persisted row count."""
    started = time.perf_counter()
    target_dir = output_root / table_name
    writer_df = df.coalesce(partitions) if use_coalesce else df.repartition(partitions)

    logger.info("Writing analytical table %-25s -> %s", table_name, target_dir)
    writer_df.write.mode("overwrite").parquet(str(target_dir))

    persisted_df = spark.read.parquet(str(target_dir))
    row_count = int(persisted_df.count())
    elapsed_s = round(time.perf_counter() - started, 2)
    size_mb = dir_size_mb(target_dir)
    parquet_files = len(list(target_dir.glob("*.parquet")))

    logger.info(
        "Built %-25s | rows=%10s | files=%d | size=%.2f MB | time=%.2fs",
        table_name,
        f"{row_count:,}",
        parquet_files,
        size_mb,
        elapsed_s,
    )
    return {
        "table": table_name,
        "output_dir": str(target_dir),
        "rows": row_count,
        "parquet_files": parquet_files,
        "parquet_size_mb": size_mb,
        "elapsed_seconds": elapsed_s,
        "columns": persisted_df.columns,
    }


def ensure_silver_ready(force_from_raw: bool = False) -> None:
    """Ensure Silver Parquet tables exist (running Bronze/Silver stages if needed)."""
    required = ("movies", "ratings", "tags", "links", "genome_scores", "genome_tags")
    silver_ready = all((SILVER_DIR / name).exists() for name in required)
    if force_from_raw or not silver_ready:
        logger.info("Running upstream ingestion & cleaning before warehouse build...")
        ingest_all_tables()
        run_cleaning()


def build_warehouse(
    force_from_raw: bool = False,
    silver_dir: Path = SILVER_DIR,
    analytical_dir: Path = DATA_ANALYTICAL,
    tmdb_parquet: Path = TMDB_PARQUET,
) -> dict:
    """Build all Gold analytical Parquet datasets and save an ETL execution summary."""
    ensure_silver_ready(force_from_raw=force_from_raw)
    analytical_dir.mkdir(parents=True, exist_ok=True)
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)

    overall_start = time.perf_counter()
    spark = get_spark_session("GroupD-Week2-BuildWarehouse")
    results: list[dict] = []

    try:
        movies_df = spark.read.parquet(str(silver_dir / "movies")).cache()
        links_df = spark.read.parquet(str(silver_dir / "links")).cache()
        genome_tags_df = spark.read.parquet(str(silver_dir / "genome_tags")).cache()
        tags_df = spark.read.parquet(str(silver_dir / "tags")).cache()
        ratings_df = spark.read.parquet(str(silver_dir / "ratings"))
        genome_scores_df = spark.read.parquet(str(silver_dir / "genome_scores"))

        tmdb_df, tmdb_loaded = load_optional_tmdb(spark, tmdb_path=tmdb_parquet)

        dim_movies_df = build_dim_movies(movies_df, links_df, ratings_df, tags_df, tmdb_df)
        results.append(
            write_analytical_table(
                spark, dim_movies_df, "dim_movies", partitions=1, use_coalesce=True, output_root=analytical_dir
            )
        )

        dim_users_df = build_dim_users(ratings_df, tags_df)
        results.append(
            write_analytical_table(
                spark, dim_users_df, "dim_users", partitions=1, use_coalesce=True, output_root=analytical_dir
            )
        )

        bridge_genres_df = build_bridge_movie_genres(movies_df).cache()
        results.append(
            write_analytical_table(
                spark,
                bridge_genres_df,
                "bridge_movie_genres",
                partitions=1,
                use_coalesce=True,
                output_root=analytical_dir,
            )
        )

        agg_trends_df = build_agg_genre_yearly_trends(ratings_df, bridge_genres_df)
        results.append(
            write_analytical_table(
                spark,
                agg_trends_df,
                "agg_genre_yearly_trends",
                partitions=1,
                use_coalesce=True,
                output_root=analytical_dir,
            )
        )

        fact_tags_df = tags_df.select(
            "userId", "movieId", "tag_clean", "tag_normalized", "timestamp", "tag_timestamp", "tag_date", "tag_year"
        )
        results.append(
            write_analytical_table(
                spark, fact_tags_df, "fact_tags", partitions=2, use_coalesce=True, output_root=analytical_dir
            )
        )

        results.append(
            write_analytical_table(
                spark, ratings_df, "fact_ratings", partitions=8, use_coalesce=False, output_root=analytical_dir
            )
        )

        fact_genome_df = build_fact_genome_scores(genome_scores_df, genome_tags_df)
        results.append(
            write_analytical_table(
                spark,
                fact_genome_df,
                "fact_genome_scores",
                partitions=4,
                use_coalesce=False,
                output_root=analytical_dir,
            )
        )

        dim_movies_loaded = spark.read.parquet(str(analytical_dir / "dim_movies"))
        tmdb_enriched_count = int(dim_movies_loaded.filter(F.col("has_tmdb_metadata")).count())
    finally:
        spark.stop()

    summary = {
        "generated_at_utc": datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "silver_dir": str(silver_dir),
        "analytical_dir": str(analytical_dir),
        "tmdb_enrichment_loaded": tmdb_loaded,
        "tmdb_enriched_movies": tmdb_enriched_count,
        "total_elapsed_seconds": round(time.perf_counter() - overall_start, 2),
        "tables": results,
    }

    summary_path = REPORTS_DIR / "etl_warehouse_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    logger.info("Saved ETL warehouse summary to: %s", summary_path)
    return summary


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments for building the Gold analytical warehouse."""
    parser = argparse.ArgumentParser(description="Build Gold analytical Parquet warehouse.")
    parser.add_argument(
        "--from-raw",
        action="store_true",
        help="Re-run raw ingestion and Silver cleaning before building analytical tables.",
    )
    return parser.parse_args()


def main() -> int:
    """CLI entry point for ETL warehouse build."""
    args = parse_args()
    try:
        summary = build_warehouse(force_from_raw=args.from_raw)
        print(json.dumps(summary, indent=2))
        return 0
    except Exception as exc:
        logger.exception("Warehouse ETL failed: %s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
