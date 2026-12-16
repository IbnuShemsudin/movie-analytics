# Week 2 Technical Implementation Report

**Project:** Design and Development of a Movie Intelligence and Recommendation Analytics Platform Using Big Data Analytics, Business Intelligence, and Machine Learning  
**Course:** Big Data Analytics and Business Intelligence  
**Group:** Group D (`G5SE A`, Academic Year `2019 E.C.`)  
**Phase:** Week 2 — Data Collection, Data Ingestion, and ETL Pipeline  

---

## 1. Executive Summary

During Week 2, Group D established a reproducible Big Data engineering environment on Windows 11 (`Python 3.12.2`, `Eclipse Temurin JDK 17.0.21.1`, `PySpark 4.1.4`) and built an end-to-end **Bronze → Silver → Gold** Apache Spark lakehouse over the **MovieLens 25M** dataset. All raw CSV files (**1,103.08 MB**, **41.74 million+ records** across six tables) remain immutable in `data/raw/movielens/`, while cleaned and star-schema analytical datasets are persisted in Snappy-compressed Apache Parquet under `data/processed/` and `data/analytical/`. All **11 automated pytest checks** pass after the final ETL build.

---

## 2. Dataset Description (MovieLens 25M & Optional TMDB)

The primary dataset is GroupLens **MovieLens 25M** (`ml-25m.zip`, downloaded `249.84 MB`), covering user interactions from **1995-01-09** through **2019-11-21 (UTC)**:

| Raw File | Size (MB) | Row Count | Columns | Granularity |
|---|---:|---:|---|---|
| `movies.csv` | 2.90 | 62,423 | `movieId`, `title`, `genres` | 1 row per movie |
| `ratings.csv` | 646.84 | 25,000,095 | `userId`, `movieId`, `rating`, `timestamp` | 1 row per `(userId, movieId)` |
| `tags.csv` | 37.01 | 1,093,360 | `userId`, `movieId`, `tag`, `timestamp` | 1 row per user tagging event |
| `links.csv` | 1.31 | 62,423 | `movieId`, `imdbId`, `tmdbId` | 1 row per movie |
| `genome-scores.csv` | 415.00 | 15,584,448 | `movieId`, `tagId`, `relevance` | 1 row per `(movieId, tagId)` |
| `genome-tags.csv` | 0.02 | 1,128 | `tagId`, `tag` | 1 row per genome tag |

- **User & Movie Coverage:** `162,541` rating users, `14,592` tagging users, `62,423` catalog movies (`59,047` rated, `45,251` tagged, `13,816` with tag genome scores).
- **Rating Scale:** Half-star scale `0.5`–`5.0` with mean `3.5339` and standard deviation `1.0607`.
- **Optional TMDB Source:** `ingest_tmdb.py` enriches movies via `tmdbId` (`62,316` valid TMDB links in `links.csv`). In the current Week 2 baseline run without API credentials configured in `.env`, TMDB ingestion executed in documented optional fallback mode (`skipped_no_credentials`), leaving TMDB columns cleanly nullable in `dim_movies`.

---

## 3. Data Ingestion Methodology

1. **Chunked Inspection (`src/ingestion/inspect_datasets.py`):**
   - Uses Pandas (`chunksize=500_000`) to inspect file sizes, row counts, dtypes, and missing values safely in constant RAM without loading 646.84 MB `ratings.csv` into memory at once.
2. **Distributed Profiling (`src/ingestion/profile_datasets.py`):**
   - Uses PySpark with explicit `StructType` schemas to verify exact/key duplicates (`0` across all 6 tables), rating distributions, genre distributions (`|` split), UTC timestamp bounds, and anti-join referential integrity (`0` orphans across all relationships).
3. **Bronze PySpark Ingestion (`src/ingestion/ingest_movielens.py`):**
   - Reads all 6 CSVs with `header=true`, `quote='"'`, `escape='"'`, `multiLine=false`, and `mode='PERMISSIVE'`.
   - Preserves `imdbId` as `StringType` so zero-padded 7-digit identifiers (e.g., `"0114709"` for *Toy Story*) are not truncated into integers.
   - Persists Snappy Parquet tables under `data/processed/bronze/` with controlled partition counts (`coalesce(1)` for lookup tables, `coalesce(2)` for `tags`, `repartition(4)` for `genome_scores`, `repartition(8)` for `ratings`), reducing storage from **1,103.08 MB CSV** to **336.48 MB Bronze Parquet** (~69.5% compression) in **244.69s**.
4. **TMDB API Client (`src/ingestion/ingest_tmdb.py`):**
   - Loads `TMDB_BEARER_TOKEN` / `TMDB_API_KEY` from `.env` via `python-dotenv`, paces requests (`0.25s` delay), handles `429 Retry-After` and `5xx` exponential backoff, caches raw JSON responses in sharded directories (`data/raw/tmdb/cache/<bucket>/<tmdbId>.json`), and logs `404` misses without fabricating metadata.

---

## 4. ETL & Cleaning Methodology

1. **Silver Cleaning & Quarantine (`src/preprocessing/clean_datasets.py`, `535.76s`):**
   - **`movies`:** Validates `movieId > 0`, extracts trailing `(YYYY)` into `release_year` (`412` titles lack a trailing year and remain `NULL`), normalizes `genres` into `genres_array`, `genre_count`, and `has_genres` (`5,062` `(no genres listed)` rows flagged).
   - **`links`:** Zero-pads `imdbId` to 7 digits (`imdb_url`), preserves all `107` movies missing `tmdbId` with `has_tmdb_id=False` and `tmdb_url=NULL`.
   - **`ratings`:** Validates half-star scale (`0.5 <= rating <= 5.0` and `(rating * 2) == floor(rating * 2)`), positive keys/timestamps, referential integrity (`left_semi` join), and converts epoch seconds to UTC `rating_timestamp`, `rating_date`, `rating_year`, and `rating_month`.
   - **`tags`:** Normalizes whitespace (`tag_clean`, `tag_normalized`), converts epoch timestamps to UTC, and quarantines `17` missing/sentinel rows (`16` `"NA"` + `1` mixed-case `"Na"`) into `data/processed/quarantine/tags_invalid/`, leaving `1,093,343` clean tags.
   - **`genome_tags` & `genome_scores`:** Validates non-empty tag text, relevance in `[0.0, 1.0]`, and foreign keys (`movieId`, `tagId`).
2. **Gold Analytical Warehouse (`src/etl/build_movie_warehouse.py`, `668.53s`):**
   - Builds 7 analytics-ready Parquet tables under `data/analytical/` using broadcast joins for small lookup tables (`links`, `genome_tags`, `bridge_movie_genres`) and Snappy compression.

---

## 5. Data Integration Design & Storage Choice

### Relationship & Granularity Preservation

We intentionally avoid flattening all tables into one 25M-row wide table (which would replicate movie titles, URLs, and overviews 25 million times). Instead, each Gold table preserves its natural analytical grain:

| Gold Table | Primary Key | Foreign Keys & Join Type | Rows | Size (MB) | Files |
|---|---|---|---:|---:|---:|
| `dim_movies` | `movieId` | `movies` **LEFT JOIN** `links`, optional TMDB, rating/tag aggs | 62,423 | 5.00 | 1 |
| `dim_users` | `userId` | `ratings` agg **LEFT JOIN** `tags` agg | 162,541 | 2.46 | 1 |
| `bridge_movie_genres` | `(movieId, genre)` | `movieId` → `dim_movies` | 112,307 | 0.60 | 1 |
| `agg_genre_yearly_trends` | `(genre, rating_year)` | `fact_ratings` **INNER JOIN** `broadcast(bridge_movie_genres)` | 469 | 0.01 | 1 |
| `fact_tags` | `(userId, movieId, tag_normalized, timestamp)` | `userId` → `dim_users`, `movieId` → `dim_movies` | 1,093,343 | 23.90 | 2 |
| `fact_ratings` | `(userId, movieId)` | `userId` → `dim_users`, `movieId` → `dim_movies` | 25,000,095 | 621.73 | 8 |
| `fact_genome_scores` | `(movieId, tagId)` | `genome_scores` **INNER JOIN** `broadcast(genome_tags)` | 15,584,448 | 111.28 | 4 |

### Why Apache Parquet Instead of CSV
- **Columnar Pruning:** Analytics/ML jobs reading `userId`, `movieId`, and `rating` skip scanning timestamp or text columns.
- **Compression:** Dictionary + RLE + Snappy compression shrinks multi-hundred-megabyte CSVs substantially while accelerating disk I/O.
- **Embedded Schema:** Preserves `int`, `double`, `date`, `timestamp`, `boolean`, and `array<string>` natively with zero CSV re-parsing errors.

---

## 6. Architecture Diagram

```mermaid
flowchart LR
    ML["MovieLens 25M CSVs (1.10 GB)"] --> BRONZE["Bronze Parquet (data/processed/bronze)"]
    TMDB["TMDB v3 API (Optional)"] --> CACHE["Sharded JSON Cache + Parquet (data/raw/tmdb)"]
    BRONZE --> CLEAN["Silver Cleaning Engine (PySpark)"]
    CLEAN --> SILVER["Silver Parquet (data/processed/silver)"]
    CLEAN --> QUAR["Quarantine Parquet (tags_invalid: 17 rows)"]
    SILVER --> ETL["Gold Warehouse ETL (build_movie_warehouse.py)"]
    CACHE --> ETL
    ETL --> GOLD["Gold Analytical Marts (data/analytical/)"]
    GOLD --> TESTS["Pytest + PySpark Validation (11 tests)"]
    GOLD --> FUTURE["Weeks 3-6: EDA, NLP, ML & Power BI"]
```

---

## 7. Data Flow Diagram

```mermaid
flowchart TD
    R1["raw/movielens/movies.csv (62,423)"] --> B1["bronze/movies"]
    R2["raw/movielens/links.csv (62,423)"] --> B2["bronze/links"]
    R3["raw/movielens/ratings.csv (25,000,095)"] --> B3["bronze/ratings"]
    R4["raw/movielens/tags.csv (1,093,360)"] --> B4["bronze/tags"]
    R5["raw/movielens/genome-scores.csv (15,584,448)"] --> B5["bronze/genome_scores"]
    R6["raw/movielens/genome-tags.csv (1,128)"] --> B6["bronze/genome_tags"]

    B1 --> S1["silver/movies (extract year, genres_array)"]
    B2 --> S2["silver/links (pad imdbId, keep 107 null tmdbId)"]
    B3 --> S3["silver/ratings (validate 0.5-5.0, UTC dates)"]
    B4 --> S4["silver/tags (1,093,343 clean)"]
    B4 --> Q1["quarantine/tags_invalid (17 NA/Na rows)"]
    B5 --> S5["silver/genome_scores"]
    B6 --> S6["silver/genome_tags"]

    S1 --> G1["analytical/dim_movies"]
    S2 --> G1
    S3 --> G1
    S4 --> G1
    S3 --> G2["analytical/dim_users"]
    S4 --> G2
    S1 --> G3["analytical/bridge_movie_genres"]
    S3 --> G4["analytical/agg_genre_yearly_trends"]
    G3 --> G4
    S3 --> G5["analytical/fact_ratings"]
    S4 --> G6["analytical/fact_tags"]
    S5 --> G7["analytical/fact_genome_scores"]
    S6 --> G7
```

---

## 8. Challenges and Solutions

| Challenge Encountered | Root Cause | Implemented Solution |
|---|---|---|
| `JAVA_HOME` resolved to Java 8 despite JDK 17 on `PATH` | User-level `JAVA_HOME=jdk1.8.0_162` overrode System `JAVA_HOME` (`jdk-17`) | Removed conflicting User `JAVA_HOME` and verified JDK `17.0.21.1` |
| `python: command not found` in UCRT64 shell | Windows Python not on MSYS2 UCRT64 `PATH` | Created `.venv` via Windows `py` launcher and pinned `PYSPARK_PYTHON = sys.executable` |
| `ConnectException: localhost:9000` on Parquet write | `C:\hadoop\etc\hadoop\core-site.xml` set `fs.defaultFS=hdfs://localhost:9000` | Configured `spark.hadoop.fs.defaultFS=file:///` in `spark_utils.py` without altering global Hadoop |
| `curl` TLS `SEC_E_UNTRUSTED_ROOT` downloading MovieLens | Windows Schannel failed CA verification | Downloaded securely via Python `requests` (`certifi` CA bundle, TLS verified) |
| Pandas reported `16` missing tags vs PySpark `0` | Pandas converts `"NA"` to `NaN`, while PySpark reads `"NA"` as string; plus 1 hidden `"Na"` | Implemented case-insensitive sentinel check quarantining all `17` invalid tags (`16` `"NA"` + `1` `"Na"`) |
| Leading zeros lost on `imdbId` in Pandas | Pandas inferred numeric `imdbId` (`114709`) | Enforced `StringType` in PySpark and `lpad(..., 7, "0")` (`"0114709"`) |
| Double execution of 25M-row cleaning DAG | Calling `.count()` before `.write.parquet()` re-ran shuffles | Wrote Silver Parquet first and read row count from Parquet metadata |

---

## 9. Week 2 Deliverables Checklist

- [x] MovieLens 25M downloaded, extracted, and preserved immutably in `data/raw/movielens/`
- [x] Python `3.12.2`, Temurin JDK `17.0.21.1`, and PySpark `4.1.4` configured and smoke-tested (`src/ingestion/test_spark.py`)
- [x] Chunked Pandas inspection (`src/ingestion/inspect_datasets.py`) and PySpark profiling (`src/ingestion/profile_datasets.py`) completed
- [x] PySpark Bronze ingestion pipeline implemented and verified (`src/ingestion/ingest_movielens.py`)
- [x] Restartable TMDB API client & `.env.example` implemented (`src/ingestion/ingest_tmdb.py`)
- [x] Silver data cleaning & quarantine pipeline implemented and verified (`src/preprocessing/clean_datasets.py`)
- [x] Gold star-schema ETL warehouse built (`src/etl/build_movie_warehouse.py`)
- [x] Parquet storage organized under `data/processed/` and `data/analytical/`
- [x] Automated `pytest` validation suite created and passing (`11/11 passed`)
- [x] Week 2 technical report, data quality report, diagrams, and GitHub-ready README completed
