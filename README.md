# Movie Intelligence and Recommendation Analytics Platform

**Course:** Big Data Analytics and Business Intelligence  
**Group:** Group D (`G5SE A`, Academic Year `2019 E.C.`)  
**Current Phase:** Week 2 — Data Collection, Data Ingestion, and ETL Pipeline (Completed)

---

## Project Overview

This repository implements an academic Big Data, Business Intelligence, and Machine Learning platform built on **MovieLens 25M** (with optional **TMDB API** metadata enrichment). By the end of Week 2, the platform ingests, profiles, cleans, integrates, and validates **25,000,095 ratings**, **1,093,360 tags**, **15,584,448 genome scores**, and **62,423 movies** into a multi-layer **Bronze → Silver → Gold Parquet** lakehouse ready for Weeks 3–6 analytics, NLP, ML, and Power BI dashboards.

---

## Technology Stack (Verified Week 2 Baseline)

- **OS & Shell:** Windows 11 Pro / Git Bash (`UCRT64` / `MINGW64`)
- **Language:** Python `3.12.2` (compatible with Python `3.12+` / `3.14+`)
- **Java Runtime:** Eclipse Temurin OpenJDK `17.0.21.1` (LTS)
- **Distributed Processing:** Apache Spark / PySpark `4.1.4`
- **Data & Storage:** Pandas, NumPy, PyArrow, Snappy-compressed Apache Parquet
- **API & Testing:** Requests, python-dotenv, Pytest `9.2.0`

---

## Repository Structure

```text
movie-analytics/
├── data/                         # Excluded from Git (.gitignore)
│   ├── raw/
│   │   ├── movielens/            # Immutable MovieLens 25M CSVs + README.txt
│   │   ├── tmdb/                 # Cached TMDB JSON & tmdb_movies.parquet (optional)
│   │   └── imdb/                 # Reserved for IMDb extensions
│   ├── processed/
│   │   ├── bronze/               # Schema-enforced raw Parquet tables
│   │   ├── silver/               # Cleaned, validated, UTC-normalized Parquet tables
│   │   └── quarantine/           # Quarantined invalid/sentinel records (e.g., tags_invalid)
│   └── analytical/               # Gold star-schema & BI marts (dim_*, fact_*, bridge_*, agg_*)
├── src/
│   ├── ingestion/
│   │   ├── spark_utils.py        # Shared Windows-safe SparkSession helper
│   │   ├── test_spark.py         # Environment & Parquet I/O smoke test
│   │   ├── inspect_datasets.py   # Chunked Pandas inspection
│   │   ├── profile_datasets.py   # Full PySpark profiling across 25M+ rows
│   │   ├── ingest_movielens.py   # Bronze CSV -> Parquet ingestion pipeline
│   │   └── ingest_tmdb.py        # Restartable, rate-limited TMDB API client
│   ├── preprocessing/
│   │   └── clean_datasets.py     # Silver cleaning & quarantine pipeline
│   ├── etl/
│   │   └── build_movie_warehouse.py  # Gold analytical warehouse builder
│   ├── analytics/                # Reserved for Weeks 3-6
│   ├── features/                 # Reserved for Weeks 3-6
│   ├── models/                   # Reserved for Weeks 3-6
│   └── evaluation/               # Reserved for Weeks 3-6
├── tests/
│   ├── test_tmdb_and_cleaning_unit.py
│   └── test_week2_warehouse.py
├── docs/
│   └── week2_implementation_report.md
├── reports/
│   ├── data_quality_report.md
│   ├── dataset_profiling_report.md
│   └── *_summary.json
├── notebooks/
├── .env.example
├── .gitignore
└── requirements.txt
```

---

## Quickstart (Windows 11 + Git Bash / UCRT64)

### 1. Prerequisites & Environment Setup
1. Install **Eclipse Temurin JDK 17** and ensure `JAVA_HOME` points to JDK 17 (not JDK 8).
2. Ensure `HADOOP_HOME` points to your Windows Hadoop binaries (e.g., `C:\hadoop` containing `bin\winutils.exe` and `bin\hadoop.dll`).
3. Create and activate the virtual environment:
   ```bash
   py -m venv .venv
   source .venv/Scripts/activate
   pip install --upgrade pip
   pip install -r requirements.txt
   ```
4. Verify Spark + Parquet I/O:
   ```bash
   python src/ingestion/test_spark.py
   ```

### 2. Run the Week 2 Pipeline
```bash
# Stage 1: Inspection & Full PySpark Profiling
python src/ingestion/inspect_datasets.py
python src/ingestion/profile_datasets.py

# Stage 2: Bronze PySpark Ingestion (CSV -> Parquet)
python src/ingestion/ingest_movielens.py

# Stage 3 (Optional): TMDB API Enrichment (copy .env.example -> .env and add token first)
python src/ingestion/ingest_tmdb.py --limit 200

# Stage 4: Silver Data Cleaning & Quarantine
python src/preprocessing/clean_datasets.py

# Stage 5: Gold Analytical Warehouse ETL
python src/etl/build_movie_warehouse.py
```

### 3. Run Automated Validation Tests
```bash
pytest -v
```

---

## Attribution & Documentation

- **Week 2 Report & Diagrams:** [docs/week2_implementation_report.md](docs/week2_implementation_report.md)
- **Data Quality Report:** [reports/data_quality_report.md](reports/data_quality_report.md)
- **Profiling Report:** [reports/dataset_profiling_report.md](reports/dataset_profiling_report.md)
- **MovieLens 25M:** GroupLens Research (https://grouplens.org/datasets/movielens/25m/)
- **TMDB Attribution:** *This product uses the TMDB API but is not endorsed or certified by TMDB.*
