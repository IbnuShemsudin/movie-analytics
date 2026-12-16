"""PySpark-powered comprehensive profiling for MovieLens 25M raw datasets."""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

# Support running as either `python -m src.ingestion.profile_datasets` or `python src/ingestion/profile_datasets.py`
_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from src.ingestion.spark_utils import DATA_RAW_MOVIELENS, REPORTS_DIR, get_spark_session


SCHEMAS: dict[str, StructType] = {
    "movies.csv": StructType(
        [
            StructField("movieId", IntegerType(), nullable=False),
            StructField("title", StringType(), nullable=True),
            StructField("genres", StringType(), nullable=True),
        ]
    ),
    "ratings.csv": StructType(
        [
            StructField("userId", IntegerType(), nullable=False),
            StructField("movieId", IntegerType(), nullable=False),
            StructField("rating", DoubleType(), nullable=True),
            StructField("timestamp", LongType(), nullable=True),
        ]
    ),
    "tags.csv": StructType(
        [
            StructField("userId", IntegerType(), nullable=False),
            StructField("movieId", IntegerType(), nullable=False),
            StructField("tag", StringType(), nullable=True),
            StructField("timestamp", LongType(), nullable=True),
        ]
    ),
    "links.csv": StructType(
        [
            StructField("movieId", IntegerType(), nullable=False),
            StructField("imdbId", StringType(), nullable=True),
            StructField("tmdbId", IntegerType(), nullable=True),
        ]
    ),
    "genome-scores.csv": StructType(
        [
            StructField("movieId", IntegerType(), nullable=False),
            StructField("tagId", IntegerType(), nullable=False),
            StructField("relevance", DoubleType(), nullable=True),
        ]
    ),
    "genome-tags.csv": StructType(
        [
            StructField("tagId", IntegerType(), nullable=False),
            StructField("tag", StringType(), nullable=True),
        ]
    ),
}


def read_raw_csv(spark: SparkSession, filename: str) -> DataFrame:
    """Load a raw MovieLens CSV with explicit schema and standard CSV quoting options."""
    file_path = str(DATA_RAW_MOVIELENS / filename)
    return (
        spark.read.option("header", "true")
        .option("quote", '"')
        .option("escape", '"')
        .option("mode", "PERMISSIVE")
        .schema(SCHEMAS[filename])
        .csv(file_path)
    )


def profile_table(df: DataFrame, filename: str, key_cols: list[str]) -> dict:
    """Compute dimensions, nulls/blanks, exact duplicates, and key duplicates."""
    file_size_mb = round((DATA_RAW_MOVIELENS / filename).stat().st_size / (1024 * 1024), 2)
    row_count = df.count()

    # Count nulls (and empty/whitespace-only strings for text columns) in a single Spark pass.
    null_exprs = []
    for field in df.schema.fields:
        col_name = field.name
        if isinstance(field.dataType, StringType):
            cond = F.col(col_name).isNull() | (F.trim(F.col(col_name)) == "")
        else:
            cond = F.col(col_name).isNull()
        null_exprs.append(F.sum(F.when(cond, 1).otherwise(0)).alias(col_name))

    null_row = df.agg(*null_exprs).collect()[0].asDict()
    null_counts = {col: int(val or 0) for col, val in null_row.items()}

    distinct_rows = df.dropDuplicates().count()
    exact_duplicates = int(row_count - distinct_rows)

    key_distinct = df.select(*key_cols).dropDuplicates().count()
    key_duplicates = int(row_count - key_distinct)

    return {
        "file": filename,
        "size_mb": file_size_mb,
        "rows": int(row_count),
        "num_columns": len(df.columns),
        "schema": [{"column": f.name, "type": f.dataType.simpleString()} for f in df.schema.fields],
        "missing_or_blank_values": null_counts,
        "total_missing_or_blank": int(sum(null_counts.values())),
        "exact_duplicate_rows": exact_duplicates,
        "key_columns": key_cols,
        "key_duplicate_rows": key_duplicates,
    }


def compute_timestamp_range(df: DataFrame, label: str) -> dict:
    """Compute min/max Unix timestamps and UTC ISO dates for a timestamped table."""
    stats = df.agg(
        F.min("timestamp").alias("min_ts"),
        F.max("timestamp").alias("max_ts"),
    ).collect()[0]
    min_ts = int(stats["min_ts"]) if stats["min_ts"] is not None else None
    max_ts = int(stats["max_ts"]) if stats["max_ts"] is not None else None
    return {
        "table": label,
        "min_timestamp": min_ts,
        "max_timestamp": max_ts,
        "min_utc": datetime.fromtimestamp(min_ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        if min_ts is not None
        else None,
        "max_utc": datetime.fromtimestamp(max_ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        if max_ts is not None
        else None,
    }


def build_markdown_report(metrics: dict) -> str:
    """Format profiling metrics into an academic Markdown report."""
    lines: list[str] = [
        "# MovieLens 25M — Dataset Profiling Report",
        "",
        f"Generated on: {metrics['generated_at_utc']}",
        "",
        "## 1. Dataset Overview & Dimensions",
        "",
        "| File | Size (MB) | Rows | Columns | Missing / Blank Values | Exact Duplicates | Key Duplicates |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]

    for tbl in metrics["tables"]:
        lines.append(
            f"| `{tbl['file']}` | {tbl['size_mb']:.2f} | {tbl['rows']:,} | "
            f"{tbl['num_columns']} | {tbl['total_missing_or_blank']:,} | "
            f"{tbl['exact_duplicate_rows']:,} | {tbl['key_duplicate_rows']:,} |"
        )

    lines.extend(["", "## 2. Column Schemas & Missing Values", ""])
    for tbl in metrics["tables"]:
        lines.append(f"### `{tbl['file']}` (Primary/Composite Key Checked: `{', '.join(tbl['key_columns'])}`)")
        lines.append("")
        lines.append("| Column | Spark Type | Missing / Blank Count |")
        lines.append("|---|---|---:|")
        for col_info in tbl["schema"]:
            col_name = col_info["column"]
            miss = tbl["missing_or_blank_values"][col_name]
            lines.append(f"| `{col_name}` | `{col_info['type']}` | {miss:,} |")
        lines.append("")

    entities = metrics["entity_coverage"]
    lines.extend(
        [
            "## 3. Unique Users & Movies Coverage",
            "",
            f"- Unique rating users (`ratings.userId`): **{entities['unique_rating_users']:,}**",
            f"- Unique tagging users (`tags.userId`): **{entities['unique_tag_users']:,}**",
            f"- Total catalog movies (`movies.movieId`): **{entities['unique_movies_catalog']:,}**",
            f"- Movies with >= 1 rating (`ratings.movieId`): **{entities['unique_rated_movies']:,}**",
            f"- Movies with >= 1 user tag (`tags.movieId`): **{entities['unique_tagged_movies']:,}**",
            f"- Movies with genome scores (`genome-scores.movieId`): **{entities['unique_genome_movies']:,}**",
            "",
            "## 4. Rating Distribution & Summary Statistics",
            "",
        ]
    )
    rstats = metrics["rating_summary"]
    lines.append(
        f"- Min rating: **{rstats['min']}**, Max rating: **{rstats['max']}**, "
        f"Mean: **{rstats['mean']:.4f}**, Stddev: **{rstats['stddev']:.4f}**"
    )
    lines.append("")
    lines.append("| Rating | Count | Share (%) |")
    lines.append("|---:|---:|---:|")
    for row in metrics["rating_distribution"]:
        lines.append(f"| {row['rating']:.1f} | {row['count']:,} | {row['pct']:.2f}% |")

    lines.extend(["", "## 5. Genre Distribution", "", "| Genre | Movie Count |", "|---|---:|"])
    for row in metrics["genre_distribution"]:
        lines.append(f"| {row['genre']} | {row['count']:,} |")

    lines.extend(["", "## 6. Date / Timestamp Ranges (UTC)", "", "| Dataset | Earliest Date (UTC) | Latest Date (UTC) |", "|---|---|---|"])
    for ts in metrics["timestamp_ranges"]:
        lines.append(f"| `{ts['table']}` | {ts['min_utc']} | {ts['max_utc']} |")

    lines.extend(["", "## 7. Referential Integrity Checks", "", "| Check | Orphan / Unmatched Count |", "|---|---:|"])
    for check_name, count in metrics["referential_integrity"].items():
        lines.append(f"| {check_name} | {count:,} |")

    lines.append("")
    return "\n".join(lines)


def main() -> int:
    """Run full PySpark profiling across all MovieLens 25M raw CSV files."""
    missing = [f for f in SCHEMAS if not (DATA_RAW_MOVIELENS / f).exists()]
    if missing:
        print(f"ERROR: Missing raw files in {DATA_RAW_MOVIELENS}: {', '.join(missing)}")
        return 1

    spark = get_spark_session("GroupD-Week2-Profiling")
    try:
        movies = read_raw_csv(spark, "movies.csv").cache()
        ratings = read_raw_csv(spark, "ratings.csv")
        tags = read_raw_csv(spark, "tags.csv")
        links = read_raw_csv(spark, "links.csv").cache()
        genome_scores = read_raw_csv(spark, "genome-scores.csv")
        genome_tags = read_raw_csv(spark, "genome-tags.csv").cache()

        print("Profiling all 6 MovieLens 25M tables with PySpark...")
        table_profiles = [
            profile_table(movies, "movies.csv", ["movieId"]),
            profile_table(ratings, "ratings.csv", ["userId", "movieId"]),
            profile_table(tags, "tags.csv", ["userId", "movieId", "tag", "timestamp"]),
            profile_table(links, "links.csv", ["movieId"]),
            profile_table(genome_scores, "genome-scores.csv", ["movieId", "tagId"]),
            profile_table(genome_tags, "genome-tags.csv", ["tagId"]),
        ]

        # Entity coverage
        entity_coverage = {
            "unique_rating_users": int(ratings.select("userId").distinct().count()),
            "unique_tag_users": int(tags.select("userId").distinct().count()),
            "unique_movies_catalog": int(movies.select("movieId").distinct().count()),
            "unique_rated_movies": int(ratings.select("movieId").distinct().count()),
            "unique_tagged_movies": int(tags.select("movieId").distinct().count()),
            "unique_genome_movies": int(genome_scores.select("movieId").distinct().count()),
        }

        # Rating summary & distribution
        r_agg = ratings.agg(
            F.min("rating").alias("min_r"),
            F.max("rating").alias("max_r"),
            F.avg("rating").alias("mean_r"),
            F.stddev("rating").alias("std_r"),
        ).collect()[0]
        total_ratings = table_profiles[1]["rows"]
        rating_dist_rows = (
            ratings.groupBy("rating")
            .count()
            .orderBy("rating")
            .collect()
        )
        rating_distribution = [
            {
                "rating": float(r["rating"]),
                "count": int(r["count"]),
                "pct": round((r["count"] / total_ratings) * 100.0, 2) if total_ratings else 0.0,
            }
            for r in rating_dist_rows
        ]

        # Genre distribution
        genre_rows = (
            movies.withColumn("genre", F.explode(F.split(F.col("genres"), r"\|")))
            .groupBy("genre")
            .count()
            .orderBy(F.desc("count"), F.asc("genre"))
            .collect()
        )
        genre_distribution = [{"genre": r["genre"], "count": int(r["count"])} for r in genre_rows]

        # Timestamp ranges
        timestamp_ranges = [
            compute_timestamp_range(ratings, "ratings.csv"),
            compute_timestamp_range(tags, "tags.csv"),
        ]

        # Referential integrity checks (anti-joins)
        movie_ids = movies.select("movieId").distinct()
        genome_tag_ids = genome_tags.select("tagId").distinct()

        referential_integrity = {
            "ratings.movieId not in movies.movieId": int(
                ratings.select("movieId").distinct().join(movie_ids, "movieId", "left_anti").count()
            ),
            "tags.movieId not in movies.movieId": int(
                tags.select("movieId").distinct().join(movie_ids, "movieId", "left_anti").count()
            ),
            "links.movieId not in movies.movieId": int(
                links.select("movieId").distinct().join(movie_ids, "movieId", "left_anti").count()
            ),
            "movies.movieId not in links.movieId": int(
                movie_ids.join(links.select("movieId").distinct(), "movieId", "left_anti").count()
            ),
            "genome-scores.movieId not in movies.movieId": int(
                genome_scores.select("movieId").distinct().join(movie_ids, "movieId", "left_anti").count()
            ),
            "genome-scores.tagId not in genome-tags.tagId": int(
                genome_scores.select("tagId").distinct().join(genome_tag_ids, "tagId", "left_anti").count()
            ),
        }

        metrics = {
            "generated_at_utc": datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
            "tables": table_profiles,
            "entity_coverage": entity_coverage,
            "rating_summary": {
                "min": float(r_agg["min_r"]),
                "max": float(r_agg["max_r"]),
                "mean": float(r_agg["mean_r"]),
                "stddev": float(r_agg["std_r"]),
            },
            "rating_distribution": rating_distribution,
            "genre_distribution": genre_distribution,
            "timestamp_ranges": timestamp_ranges,
            "referential_integrity": referential_integrity,
        }

        REPORTS_DIR.mkdir(parents=True, exist_ok=True)
        json_path = REPORTS_DIR / "dataset_profiling_metrics.json"
        md_path = REPORTS_DIR / "dataset_profiling_report.md"

        json_path.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
        md_path.write_text(build_markdown_report(metrics), encoding="utf-8")

        print(f"Saved JSON metrics to : {json_path}")
        print(f"Saved Markdown report : {md_path}")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
