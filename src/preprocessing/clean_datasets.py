"""PySpark data cleaning and validation pipeline (Bronze -> Silver + Quarantine)."""

from __future__ import annotations

import json
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Support running as either `python -m src.preprocessing.clean_datasets` or `python src/preprocessing/clean_datasets.py`
_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from src.ingestion.spark_utils import DATA_PROCESSED, REPORTS_DIR, get_spark_session


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("clean_datasets")

BRONZE_DIR = DATA_PROCESSED / "bronze"
SILVER_DIR = DATA_PROCESSED / "silver"
QUARANTINE_DIR = DATA_PROCESSED / "quarantine"

MISSING_TAG_SENTINELS = ("NA", "N/A", "NULL", "NONE", "NAN")


def validate_bronze_exists(bronze_dir: Path = BRONZE_DIR) -> None:
    """Verify all required Bronze Parquet directories exist before cleaning."""
    required = ("movies", "ratings", "tags", "links", "genome_scores", "genome_tags")
    missing = [name for name in required if not (bronze_dir / name).exists()]
    if missing:
        raise FileNotFoundError(
            f"Missing Bronze Parquet table(s) in {bronze_dir}: {', '.join(missing)}. "
            "Run `python src/ingestion/ingest_movielens.py` first."
        )


def clean_movies(spark: SparkSession, bronze_dir: Path = BRONZE_DIR) -> tuple[DataFrame, dict]:
    """Clean movies: validate IDs, extract release year, normalize genres array."""
    raw_df = spark.read.parquet(str(bronze_dir / "movies"))
    raw_count = int(raw_df.count())

    valid_id_df = raw_df.filter(
        F.col("movieId").isNotNull() & (F.col("movieId") > 0) & F.col("title").isNotNull()
    )
    invalid_rows = raw_count - int(valid_id_df.count())

    dedup_df = valid_id_df.dropDuplicates(["movieId"])
    dedup_count = int(dedup_df.count())
    duplicate_rows = (raw_count - invalid_rows) - dedup_count

    trimmed_title = F.trim(F.col("title"))
    extracted_year_str = F.regexp_extract(trimmed_title, r"\((\d{4})\)\s*$", 1)
    clean_title_expr = F.trim(F.regexp_replace(trimmed_title, r"\s*\(\d{4}\)\s*$", ""))

    genres_trimmed = F.trim(F.coalesce(F.col("genres"), F.lit("")))
    has_listed_genres = (genres_trimmed != "") & (genres_trimmed != "(no genres listed)")

    genres_array_expr = F.when(
        has_listed_genres,
        F.expr("filter(transform(split(genres_raw, '\\\\|'), x -> trim(x)), x -> x != '')"),
    ).otherwise(F.array().cast("array<string>"))

    cleaned_df = (
        dedup_df.withColumn("title", trimmed_title)
        .withColumn("clean_title", clean_title_expr)
        .withColumn(
            "release_year",
            F.when(extracted_year_str != "", extracted_year_str.cast("int")).otherwise(F.lit(None)),
        )
        .withColumn("genres_raw", genres_trimmed)
        .withColumn("has_genres", has_listed_genres)
        .withColumn("genres_array", genres_array_expr)
        .withColumn("genre_count", F.size(F.col("genres_array")))
        .select(
            "movieId",
            "title",
            "clean_title",
            "release_year",
            "genres_raw",
            "genres_array",
            "genre_count",
            "has_genres",
        )
    )

    no_genres_count = int(cleaned_df.filter(~F.col("has_genres")).count())
    no_year_count = int(cleaned_df.filter(F.col("release_year").isNull()).count())

    stats = {
        "raw_rows": raw_count,
        "invalid_rows_dropped": invalid_rows,
        "duplicate_rows_removed": duplicate_rows,
        "clean_rows": dedup_count,
        "movies_without_genres": no_genres_count,
        "movies_without_release_year": no_year_count,
    }
    return cleaned_df, stats


def clean_links(
    spark: SparkSession,
    valid_movie_ids: DataFrame,
    bronze_dir: Path = BRONZE_DIR,
) -> tuple[DataFrame, dict]:
    """Clean links: preserve movies without tmdbId and zero-padded imdbId strings."""
    raw_df = spark.read.parquet(str(bronze_dir / "links"))
    raw_count = int(raw_df.count())

    valid_df = (
        raw_df.filter(F.col("movieId").isNotNull() & (F.col("movieId") > 0))
        .join(valid_movie_ids, on="movieId", how="left_semi")
        .dropDuplicates(["movieId"])
    )

    imdb_clean = F.when(
        F.col("imdbId").isNotNull() & (F.trim(F.col("imdbId")) != ""),
        F.lpad(F.trim(F.col("imdbId")), 7, "0"),
    ).otherwise(F.lit(None))

    tmdb_valid = F.when(
        F.col("tmdbId").isNotNull() & (F.col("tmdbId") > 0),
        F.col("tmdbId").cast("int"),
    ).otherwise(F.lit(None))

    cleaned_df = (
        valid_df.withColumn("imdbId", imdb_clean)
        .withColumn("tmdbId", tmdb_valid)
        .withColumn("has_tmdb_id", F.col("tmdbId").isNotNull())
        .withColumn(
            "imdb_url",
            F.when(
                F.col("imdbId").isNotNull(),
                F.concat(F.lit("https://www.imdb.com/title/tt"), F.col("imdbId"), F.lit("/")),
            ).otherwise(F.lit(None)),
        )
        .withColumn(
            "tmdb_url",
            F.when(
                F.col("tmdbId").isNotNull(),
                F.concat(F.lit("https://www.themoviedb.org/movie/"), F.col("tmdbId").cast("string")),
            ).otherwise(F.lit(None)),
        )
        .select("movieId", "imdbId", "tmdbId", "has_tmdb_id", "imdb_url", "tmdb_url")
    )

    clean_count = int(cleaned_df.count())
    missing_tmdb = int(cleaned_df.filter(~F.col("has_tmdb_id")).count())

    stats = {
        "raw_rows": raw_count,
        "clean_rows": clean_count,
        "rows_dropped_or_deduped": raw_count - clean_count,
        "missing_tmdb_id_preserved": missing_tmdb,
    }
    return cleaned_df, stats


def clean_ratings(
    spark: SparkSession,
    valid_movie_ids: DataFrame,
    bronze_dir: Path = BRONZE_DIR,
    quarantine_dir: Path = QUARANTINE_DIR,
) -> tuple[DataFrame, dict]:
    """Clean ratings: validate half-star scale, identifiers, timestamps, and referential integrity."""
    raw_df = spark.read.parquet(str(bronze_dir / "ratings"))
    raw_count = int(raw_df.count())

    # Valid MovieLens ratings are in [0.5, 5.0] in 0.5 increments.
    valid_scale = (
        F.col("rating").isNotNull()
        & (F.col("rating") >= 0.5)
        & (F.col("rating") <= 5.0)
        & ((F.col("rating") * 2.0) == F.floor(F.col("rating") * 2.0))
    )
    valid_keys = (
        F.col("userId").isNotNull()
        & (F.col("userId") > 0)
        & F.col("movieId").isNotNull()
        & (F.col("movieId") > 0)
        & F.col("timestamp").isNotNull()
        & (F.col("timestamp") > 0)
    )

    flagged_df = raw_df.join(
        valid_movie_ids.withColumn("_movie_exists", F.lit(True)),
        on="movieId",
        how="left",
    ).withColumn(
        "_is_valid",
        valid_keys & valid_scale & F.coalesce(F.col("_movie_exists"), F.lit(False)),
    )

    invalid_df = flagged_df.filter(~F.col("_is_valid")).drop("_movie_exists", "_is_valid")
    invalid_count = int(invalid_df.count())
    if invalid_count > 0:
        invalid_df.coalesce(1).write.mode("overwrite").parquet(str(quarantine_dir / "ratings_invalid"))

    valid_df = (
        flagged_df.filter(F.col("_is_valid"))
        .drop("_movie_exists", "_is_valid")
        .dropDuplicates(["userId", "movieId"])
    )

    ts_col = F.timestamp_seconds(F.col("timestamp"))
    cleaned_df = (
        valid_df.withColumn("rating_timestamp", ts_col)
        .withColumn("rating_date", F.to_date(ts_col))
        .withColumn("rating_year", F.year(ts_col))
        .withColumn("rating_month", F.month(ts_col))
        .select(
            "userId",
            "movieId",
            "rating",
            "timestamp",
            "rating_timestamp",
            "rating_date",
            "rating_year",
            "rating_month",
        )
    )

    stats = {
        "raw_rows": raw_count,
        "invalid_rows_quarantined": invalid_count,
    }
    return cleaned_df, stats


def clean_tags(
    spark: SparkSession,
    valid_movie_ids: DataFrame,
    bronze_dir: Path = BRONZE_DIR,
    quarantine_dir: Path = QUARANTINE_DIR,
) -> tuple[DataFrame, dict]:
    """Clean tags: normalize text, quarantine null/blank/'NA' tags, convert timestamps."""
    raw_df = spark.read.parquet(str(bronze_dir / "tags"))
    raw_count = int(raw_df.count())

    trimmed = F.regexp_replace(F.trim(F.col("tag")), r"\s+", " ")
    upper_tag = F.upper(trimmed)

    has_valid_tag = (
        F.col("tag").isNotNull()
        & (trimmed != "")
        & (~upper_tag.isin(*MISSING_TAG_SENTINELS))
    )
    has_valid_keys = (
        F.col("userId").isNotNull()
        & (F.col("userId") > 0)
        & F.col("movieId").isNotNull()
        & (F.col("movieId") > 0)
        & F.col("timestamp").isNotNull()
        & (F.col("timestamp") > 0)
    )

    flagged_df = raw_df.join(
        valid_movie_ids.withColumn("_movie_exists", F.lit(True)),
        on="movieId",
        how="left",
    ).withColumn(
        "quarantine_reason",
        F.when(~has_valid_keys, F.lit("invalid_key_or_timestamp"))
        .when(~F.coalesce(F.col("_movie_exists"), F.lit(False)), F.lit("orphan_movie_id"))
        .when(F.col("tag").isNull() | (trimmed == ""), F.lit("missing_or_blank_tag"))
        .when(upper_tag.isin(*MISSING_TAG_SENTINELS), F.lit("sentinel_missing_tag_text"))
        .otherwise(F.lit(None)),
    )

    quarantine_df = flagged_df.filter(F.col("quarantine_reason").isNotNull()).drop("_movie_exists")
    quarantined_count = int(quarantine_df.count())
    if quarantined_count > 0:
        quarantine_df.coalesce(1).write.mode("overwrite").parquet(str(quarantine_dir / "tags_invalid"))

    valid_df = (
        flagged_df.filter(F.col("quarantine_reason").isNull())
        .drop("_movie_exists", "quarantine_reason")
        .withColumn("tag_clean", trimmed)
        .withColumn("tag_normalized", F.lower(trimmed))
        .dropDuplicates(["userId", "movieId", "tag_normalized", "timestamp"])
    )

    ts_col = F.timestamp_seconds(F.col("timestamp"))
    cleaned_df = (
        valid_df.withColumn("tag_timestamp", ts_col)
        .withColumn("tag_date", F.to_date(ts_col))
        .withColumn("tag_year", F.year(ts_col))
        .select(
            "userId",
            "movieId",
            "tag",
            "tag_clean",
            "tag_normalized",
            "timestamp",
            "tag_timestamp",
            "tag_date",
            "tag_year",
        )
    )

    clean_count = int(cleaned_df.count())
    dedup_removed = (raw_count - quarantined_count) - clean_count

    stats = {
        "raw_rows": raw_count,
        "quarantined_rows": quarantined_count,
        "duplicate_rows_removed": dedup_removed,
        "clean_rows": clean_count,
    }
    return cleaned_df, stats


def clean_genome_tags(spark: SparkSession, bronze_dir: Path = BRONZE_DIR) -> tuple[DataFrame, dict]:
    """Clean genome_tags: validate IDs and normalize tag text."""
    raw_df = spark.read.parquet(str(bronze_dir / "genome_tags"))
    raw_count = int(raw_df.count())

    tag_clean = F.regexp_replace(F.trim(F.col("tag")), r"\s+", " ")
    cleaned_df = (
        raw_df.filter(F.col("tagId").isNotNull() & (F.col("tagId") > 0) & F.col("tag").isNotNull())
        .withColumn("tag_clean", tag_clean)
        .filter(F.col("tag_clean") != "")
        .withColumn("tag_normalized", F.lower(F.col("tag_clean")))
        .dropDuplicates(["tagId"])
        .select("tagId", "tag", "tag_clean", "tag_normalized")
    )
    clean_count = int(cleaned_df.count())
    return cleaned_df, {"raw_rows": raw_count, "clean_rows": clean_count, "rows_dropped": raw_count - clean_count}


def clean_genome_scores(
    spark: SparkSession,
    valid_movie_ids: DataFrame,
    valid_tag_ids: DataFrame,
    bronze_dir: Path = BRONZE_DIR,
) -> tuple[DataFrame, dict]:
    """Clean genome_scores: validate relevance in [0, 1] and foreign keys."""
    raw_df = spark.read.parquet(str(bronze_dir / "genome_scores"))
    raw_count = int(raw_df.count())

    cleaned_df = (
        raw_df.filter(
            F.col("movieId").isNotNull()
            & (F.col("movieId") > 0)
            & F.col("tagId").isNotNull()
            & (F.col("tagId") > 0)
            & F.col("relevance").isNotNull()
            & (F.col("relevance") >= 0.0)
            & (F.col("relevance") <= 1.0)
        )
        .join(valid_movie_ids, on="movieId", how="left_semi")
        .join(valid_tag_ids, on="tagId", how="left_semi")
        .dropDuplicates(["movieId", "tagId"])
    )
    return cleaned_df, {"raw_rows": raw_count}


def run_cleaning(
    bronze_dir: Path = BRONZE_DIR,
    silver_dir: Path = SILVER_DIR,
    quarantine_dir: Path = QUARANTINE_DIR,
) -> dict:
    """Execute full Bronze -> Silver data cleaning and save execution audit report."""
    validate_bronze_exists(bronze_dir)
    silver_dir.mkdir(parents=True, exist_ok=True)
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)

    started = time.perf_counter()
    spark = get_spark_session("GroupD-Week2-CleanDatasets")
    summary: dict[str, object] = {
        "generated_at_utc": datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "bronze_dir": str(bronze_dir),
        "silver_dir": str(silver_dir),
        "quarantine_dir": str(quarantine_dir),
        "tables": {},
    }

    try:
        logger.info("Cleaning movies...")
        movies_df, movies_stats = clean_movies(spark, bronze_dir=bronze_dir)
        movies_df.coalesce(1).write.mode("overwrite").parquet(str(silver_dir / "movies"))
        summary["tables"]["movies"] = movies_stats

        valid_movie_ids = spark.read.parquet(str(silver_dir / "movies")).select("movieId").cache()

        logger.info("Cleaning links...")
        links_df, links_stats = clean_links(spark, valid_movie_ids, bronze_dir=bronze_dir)
        links_df.coalesce(1).write.mode("overwrite").parquet(str(silver_dir / "links"))
        summary["tables"]["links"] = links_stats

        logger.info("Cleaning genome_tags...")
        genome_tags_df, genome_tags_stats = clean_genome_tags(spark, bronze_dir=bronze_dir)
        genome_tags_df.coalesce(1).write.mode("overwrite").parquet(str(silver_dir / "genome_tags"))
        summary["tables"]["genome_tags"] = genome_tags_stats

        valid_tag_ids = spark.read.parquet(str(silver_dir / "genome_tags")).select("tagId").cache()

        logger.info("Cleaning tags (quarantining null/blank/'NA' tag records)...")
        tags_df, tags_stats = clean_tags(
            spark,
            valid_movie_ids,
            bronze_dir=bronze_dir,
            quarantine_dir=quarantine_dir,
        )
        tags_df.coalesce(2).write.mode("overwrite").parquet(str(silver_dir / "tags"))
        summary["tables"]["tags"] = tags_stats

        logger.info("Cleaning ratings (25M rows)...")
        ratings_df, ratings_stats = clean_ratings(
            spark,
            valid_movie_ids,
            bronze_dir=bronze_dir,
            quarantine_dir=quarantine_dir,
        )
        ratings_out = silver_dir / "ratings"
        ratings_df.repartition(8).write.mode("overwrite").parquet(str(ratings_out))
        ratings_clean_count = int(spark.read.parquet(str(ratings_out)).count())
        ratings_stats["clean_rows"] = ratings_clean_count
        ratings_stats["duplicate_user_movie_removed"] = (
            ratings_stats["raw_rows"] - ratings_stats["invalid_rows_quarantined"] - ratings_clean_count
        )
        summary["tables"]["ratings"] = ratings_stats

        logger.info("Cleaning genome_scores (15.5M rows)...")
        genome_scores_df, genome_scores_stats = clean_genome_scores(
            spark,
            valid_movie_ids,
            valid_tag_ids,
            bronze_dir=bronze_dir,
        )
        genome_out = silver_dir / "genome_scores"
        genome_scores_df.repartition(4).write.mode("overwrite").parquet(str(genome_out))
        genome_clean_count = int(spark.read.parquet(str(genome_out)).count())
        genome_scores_stats["clean_rows"] = genome_clean_count
        genome_scores_stats["invalid_or_duplicate_removed"] = (
            genome_scores_stats["raw_rows"] - genome_clean_count
        )
        summary["tables"]["genome_scores"] = genome_scores_stats
    finally:
        spark.stop()

    summary["total_elapsed_seconds"] = round(time.perf_counter() - started, 2)
    report_path = REPORTS_DIR / "data_cleaning_summary.json"
    report_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    logger.info("Saved cleaning summary to: %s", report_path)
    return summary


def main() -> int:
    """CLI entry point for Bronze -> Silver data cleaning."""
    try:
        summary = run_cleaning()
        print(json.dumps(summary, indent=2))
        return 0
    except Exception as exc:
        logger.exception("Data cleaning failed: %s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
