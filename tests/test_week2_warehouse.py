"""End-to-end data quality, schema, integrity, and Parquet validation tests for Week 2."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from src.ingestion.spark_utils import (
    DATA_ANALYTICAL,
    DATA_PROCESSED,
    DATA_RAW_MOVIELENS,
    REPORTS_DIR,
    get_spark_session,
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    """Provide a shared PySpark session across all Week 2 data validation tests."""
    session = get_spark_session("GroupD-Week2-PytestValidation", shuffle_partitions=8)
    yield session
    session.stop()


def test_expected_files_and_reports_exist() -> None:
    """Verify raw CSVs, Bronze/Silver/Analytical Parquet folders, and reports exist."""
    raw_files = (
        "movies.csv",
        "ratings.csv",
        "tags.csv",
        "links.csv",
        "genome-scores.csv",
        "genome-tags.csv",
    )
    for fname in raw_files:
        assert (DATA_RAW_MOVIELENS / fname).is_file(), f"Missing raw file: {fname}"

    for table in ("movies", "ratings", "tags", "links", "genome_scores", "genome_tags"):
        assert (DATA_PROCESSED / "bronze" / table).is_dir(), f"Missing bronze table: {table}"
        assert (DATA_PROCESSED / "silver" / table).is_dir(), f"Missing silver table: {table}"

    assert (DATA_PROCESSED / "quarantine" / "tags_invalid").is_dir()

    analytical_tables = (
        "dim_movies",
        "dim_users",
        "bridge_movie_genres",
        "agg_genre_yearly_trends",
        "fact_tags",
        "fact_ratings",
        "fact_genome_scores",
    )
    for table in analytical_tables:
        table_dir = DATA_ANALYTICAL / table
        assert table_dir.is_dir(), f"Missing analytical table: {table}"
        assert list(table_dir.glob("*.parquet")), f"No parquet files in {table_dir}"

    for report in (
        "dataset_inspection_summary.json",
        "dataset_profiling_report.md",
        "dataset_profiling_metrics.json",
        "movielens_ingestion_summary.json",
        "data_cleaning_summary.json",
        "etl_warehouse_summary.json",
    ):
        assert (REPORTS_DIR / report).is_file(), f"Missing report: {report}"


def test_analytical_schemas_are_correct(spark: SparkSession) -> None:
    """Verify Parquet schemas and key data types across Gold analytical tables."""
    dim_movies = spark.read.parquet(str(DATA_ANALYTICAL / "dim_movies"))
    movies_types = {f.name: f.dataType.simpleString() for f in dim_movies.schema.fields}
    assert movies_types["movieId"] == "int"
    assert movies_types["release_year"] == "int"
    assert movies_types["genres_array"] == "array<string>"
    assert movies_types["imdbId"] == "string"
    assert movies_types["tmdbId"] == "int"
    assert movies_types["has_tmdb_id"] == "boolean"
    assert movies_types["rating_count"] == "bigint"
    assert movies_types["avg_rating"] == "double"

    fact_ratings = spark.read.parquet(str(DATA_ANALYTICAL / "fact_ratings"))
    ratings_types = {f.name: f.dataType.simpleString() for f in fact_ratings.schema.fields}
    assert ratings_types["userId"] == "int"
    assert ratings_types["movieId"] == "int"
    assert ratings_types["rating"] == "double"
    assert ratings_types["rating_timestamp"] == "timestamp"
    assert ratings_types["rating_date"] == "date"
    assert ratings_types["rating_year"] == "int"


def test_dim_movies_counts_and_missing_value_preservation(spark: SparkSession) -> None:
    """Verify all 62,423 movies, zero-padded imdbId, and preserved missing tmdbId/genres."""
    dim_movies = spark.read.parquet(str(DATA_ANALYTICAL / "dim_movies"))
    assert dim_movies.count() == 62423
    assert dim_movies.filter(F.col("movieId").isNull() | (F.col("movieId") <= 0)).count() == 0
    assert dim_movies.select("movieId").distinct().count() == 62423
    assert dim_movies.filter(~F.col("has_tmdb_id")).count() == 107
    assert dim_movies.filter(~F.col("has_genres")).count() == 5062

    toy_story = dim_movies.filter(F.col("movieId") == 1).collect()[0]
    assert toy_story["title"] == "Toy Story (1995)"
    assert toy_story["release_year"] == 1995
    assert toy_story["imdbId"] == "0114709"
    assert toy_story["tmdbId"] == 862
    assert toy_story["rating_count"] > 0


def test_fact_ratings_validity_and_dates(spark: SparkSession) -> None:
    """Verify all 25M ratings have valid IDs, half-star scales, and UTC dates."""
    fact_ratings = spark.read.parquet(str(DATA_ANALYTICAL / "fact_ratings"))
    assert fact_ratings.count() == 25000095

    invalid_count = fact_ratings.filter(
        F.col("userId").isNull()
        | (F.col("userId") <= 0)
        | F.col("movieId").isNull()
        | (F.col("movieId") <= 0)
        | F.col("rating").isNull()
        | (F.col("rating") < 0.5)
        | (F.col("rating") > 5.0)
        | ((F.col("rating") * 2.0) != F.floor(F.col("rating") * 2.0))
        | F.col("rating_date").isNull()
        | (F.col("rating_year") < 1995)
        | (F.col("rating_year") > 2019)
    ).count()
    assert invalid_count == 0


def test_tags_cleaned_and_quarantined(spark: SparkSession) -> None:
    """Verify missing/sentinel tags were quarantined and clean tags contain no blanks/NA."""
    fact_tags = spark.read.parquet(str(DATA_ANALYTICAL / "fact_tags"))
    assert fact_tags.count() == 1093343

    bad_clean_tags = fact_tags.filter(
        F.col("tag_clean").isNull()
        | (F.trim(F.col("tag_clean")) == "")
        | F.upper(F.col("tag_clean")).isin("NA", "N/A", "NULL", "NONE", "NAN")
    ).count()
    assert bad_clean_tags == 0

    quarantine_tags = spark.read.parquet(str(DATA_PROCESSED / "quarantine" / "tags_invalid"))
    assert quarantine_tags.count() == 17


def test_referential_integrity_across_warehouse(spark: SparkSession) -> None:
    """Verify zero orphan foreign keys across ratings, tags, genres, users, and genome scores."""
    movie_ids = spark.read.parquet(str(DATA_ANALYTICAL / "dim_movies")).select("movieId")
    user_ids = spark.read.parquet(str(DATA_ANALYTICAL / "dim_users")).select("userId")

    fact_ratings = spark.read.parquet(str(DATA_ANALYTICAL / "fact_ratings"))
    fact_tags = spark.read.parquet(str(DATA_ANALYTICAL / "fact_tags"))
    bridge_genres = spark.read.parquet(str(DATA_ANALYTICAL / "bridge_movie_genres"))
    fact_genome = spark.read.parquet(str(DATA_ANALYTICAL / "fact_genome_scores"))

    assert fact_ratings.select("movieId").distinct().join(movie_ids, "movieId", "left_anti").count() == 0
    assert fact_ratings.select("userId").distinct().join(user_ids, "userId", "left_anti").count() == 0
    assert fact_tags.select("movieId").distinct().join(movie_ids, "movieId", "left_anti").count() == 0
    assert bridge_genres.select("movieId").distinct().join(movie_ids, "movieId", "left_anti").count() == 0
    assert fact_genome.select("movieId").distinct().join(movie_ids, "movieId", "left_anti").count() == 0


def test_genome_scores_and_genre_trends_outputs(spark: SparkSession) -> None:
    """Verify genome scores range and aggregated genre yearly trends output."""
    fact_genome = spark.read.parquet(str(DATA_ANALYTICAL / "fact_genome_scores"))
    assert fact_genome.count() == 15584448
    assert fact_genome.filter((F.col("relevance") < 0.0) | (F.col("relevance") > 1.0)).count() == 0

    trends = spark.read.parquet(str(DATA_ANALYTICAL / "agg_genre_yearly_trends"))
    assert trends.count() == 469
    assert trends.filter((F.col("rating_count") <= 0) | (F.col("avg_rating") < 0.5) | (F.col("avg_rating") > 5.0)).count() == 0
