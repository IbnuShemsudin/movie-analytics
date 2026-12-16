# Week 2 Data Quality Report — MovieLens 25M

**Project:** Movie Intelligence and Recommendation Analytics Platform (Group D)  
**Generated From Verified Runs:** `inspect_datasets.py`, `profile_datasets.py`, `clean_datasets.py`, `build_movie_warehouse.py`, and `pytest -v`

---

## 1. Raw Dataset Quality Baseline

| Dataset | Raw Rows | Missing Values (Pandas) | Missing / Blank (Spark Raw) | Exact Duplicates | Key Duplicates | Referential Orphans |
|---|---:|---:|---:|---:|---:|---:|
| `movies.csv` | 62,423 | 0 | 0 | 0 | 0 | N/A |
| `ratings.csv` | 25,000,095 | 0 | 0 | 0 | 0 | 0 |
| `tags.csv` | 1,093,360 | 16 (`tag`) | 0 | 0 | 0 | 0 |
| `links.csv` | 62,423 | 107 (`tmdbId`) | 107 (`tmdbId`) | 0 | 0 | 0 |
| `genome-scores.csv` | 15,584,448 | 0 | 0 | 0 | 0 | 0 |
| `genome-tags.csv` | 1,128 | 0 | 0 | 0 | 0 | N/A |

---

## 2. Investigation of the 16 (+1) Missing Tag Values

1. **Discrepancy Observed:** Pandas (`inspect_datasets.py`) flagged **16** missing values in `tags.csv`, whereas raw PySpark (`profile_datasets.py`) reported **0** nulls.
2. **Root Cause:** Inspecting those 16 rows in `data/raw/movielens/tags.csv` revealed that every flagged row contains the literal two-letter string **`"NA"`** (15 from `userId=141727` on `2008-01-04 UTC`, and 1 from `userId=121710`). Pandas `read_csv(..., keep_default_na=True)` automatically treats `"NA"` as `NaN`, whereas PySpark treats `"NA"` as a non-null string.
3. **Additional Discovery During Cleaning:** Applying a case-insensitive sentinel filter (`"NA"`, `"N/A"`, `"NULL"`, `"NONE"`, `"NAN"`) in `clean_datasets.py` uncovered **1 additional mixed-case `"Na"` tag** (`userId=141727`, `movieId=6436`, `timestamp=1199450700`) submitted by the same user during the exact same 30-minute tagging session.
4. **Action Taken:** All **17** sentinel tag records were quarantined to `data/processed/quarantine/tags_invalid/` with `quarantine_reason="sentinel_missing_tag_text"` and excluded from `silver/tags` and `analytical/fact_tags` (**1,093,343** clean tags retained).

---

## 3. Data Quality Rules & Outcomes

| Rule / Decision | Scope | Count Observed | Outcome |
|---|---|---:|---|
| Preserve raw CSV files | `data/raw/movielens/*` | 6 CSVs (1,103.08 MB) | Untouched; all processing reads/writes downstream |
| Quarantine missing/sentinel tags | `tags` | 17 rows quarantined | Isolated in `quarantine/tags_invalid`; 1,093,343 clean |
| Preserve movies missing `tmdbId` | `links` & `dim_movies` | 107 movies | Kept with `has_tmdb_id=False`, `tmdbId=NULL`, `tmdb_url=NULL` |
| Preserve zero-padded IMDb IDs | `links` & `dim_movies` | 62,423 movies | Stored as `StringType` padded to >=7 chars (e.g., `"0114709"`) |
| Handle `(no genres listed)` | `movies` & `dim_movies` | 5,062 movies | `has_genres=False`, `genres_array=[]`, `genre_count=0` |
| Extract release year safely | `movies` & `dim_movies` | 412 without year | `release_year=NULL` when no trailing `(YYYY)` (never fabricated) |
| Validate rating scale & keys | `ratings` & `fact_ratings` | 25,000,095 valid | 0 invalid/quarantined; all values in `{0.5..5.0}`, UTC `1995`–`2019` |
| Validate genome relevance | `genome_scores` | 15,584,448 valid | 0 invalid; all values within `[0.0, 1.0]` |
| Optional TMDB metadata | `dim_movies` | 0 enriched (offline run) | `has_tmdb_metadata=False`, TMDB columns `NULL` (no fabrication) |

---

## 4. Automated Validation Verification

Running `pytest -v` verified **11/11 tests passed** (`122.10s`):
- 4 unit tests covering TMDB sharded caching and payload validation/rejection.
- 7 end-to-end PySpark Parquet tests confirming file presence, exact Spark schemas, `62,423` movies, `25,000,095` valid ratings, `1,093,343` clean tags, `17` quarantined tags, `15,584,448` genome scores, `469` yearly genre trend rows, and **0 orphan foreign keys**.
