# MovieLens 25M — Dataset Profiling Report

Generated on: 2026-12-16 20:05:50 UTC

## 1. Dataset Overview & Dimensions

| File | Size (MB) | Rows | Columns | Missing / Blank Values | Exact Duplicates | Key Duplicates |
|---|---:|---:|---:|---:|---:|---:|
| `movies.csv` | 2.90 | 62,423 | 3 | 0 | 0 | 0 |
| `ratings.csv` | 646.84 | 25,000,095 | 4 | 0 | 0 | 0 |
| `tags.csv` | 37.01 | 1,093,360 | 4 | 0 | 0 | 0 |
| `links.csv` | 1.31 | 62,423 | 3 | 107 | 0 | 0 |
| `genome-scores.csv` | 415.00 | 15,584,448 | 3 | 0 | 0 | 0 |
| `genome-tags.csv` | 0.02 | 1,128 | 2 | 0 | 0 | 0 |

## 2. Column Schemas & Missing Values

### `movies.csv` (Primary/Composite Key Checked: `movieId`)

| Column | Spark Type | Missing / Blank Count |
|---|---|---:|
| `movieId` | `int` | 0 |
| `title` | `string` | 0 |
| `genres` | `string` | 0 |

### `ratings.csv` (Primary/Composite Key Checked: `userId, movieId`)

| Column | Spark Type | Missing / Blank Count |
|---|---|---:|
| `userId` | `int` | 0 |
| `movieId` | `int` | 0 |
| `rating` | `double` | 0 |
| `timestamp` | `bigint` | 0 |

### `tags.csv` (Primary/Composite Key Checked: `userId, movieId, tag, timestamp`)

| Column | Spark Type | Missing / Blank Count |
|---|---|---:|
| `userId` | `int` | 0 |
| `movieId` | `int` | 0 |
| `tag` | `string` | 0 |
| `timestamp` | `bigint` | 0 |

### `links.csv` (Primary/Composite Key Checked: `movieId`)

| Column | Spark Type | Missing / Blank Count |
|---|---|---:|
| `movieId` | `int` | 0 |
| `imdbId` | `string` | 0 |
| `tmdbId` | `int` | 107 |

### `genome-scores.csv` (Primary/Composite Key Checked: `movieId, tagId`)

| Column | Spark Type | Missing / Blank Count |
|---|---|---:|
| `movieId` | `int` | 0 |
| `tagId` | `int` | 0 |
| `relevance` | `double` | 0 |

### `genome-tags.csv` (Primary/Composite Key Checked: `tagId`)

| Column | Spark Type | Missing / Blank Count |
|---|---|---:|
| `tagId` | `int` | 0 |
| `tag` | `string` | 0 |

## 3. Unique Users & Movies Coverage

- Unique rating users (`ratings.userId`): **162,541**
- Unique tagging users (`tags.userId`): **14,592**
- Total catalog movies (`movies.movieId`): **62,423**
- Movies with >= 1 rating (`ratings.movieId`): **59,047**
- Movies with >= 1 user tag (`tags.movieId`): **45,251**
- Movies with genome scores (`genome-scores.movieId`): **13,816**

## 4. Rating Distribution & Summary Statistics

- Min rating: **0.5**, Max rating: **5.0**, Mean: **3.5339**, Stddev: **1.0607**

| Rating | Count | Share (%) |
|---:|---:|---:|
| 0.5 | 393,068 | 1.57% |
| 1.0 | 776,815 | 3.11% |
| 1.5 | 399,490 | 1.60% |
| 2.0 | 1,640,868 | 6.56% |
| 2.5 | 1,262,797 | 5.05% |
| 3.0 | 4,896,928 | 19.59% |
| 3.5 | 3,177,318 | 12.71% |
| 4.0 | 6,639,798 | 26.56% |
| 4.5 | 2,200,539 | 8.80% |
| 5.0 | 3,612,474 | 14.45% |

## 5. Genre Distribution

| Genre | Movie Count |
|---|---:|
| Drama | 25,606 |
| Comedy | 16,870 |
| Thriller | 8,654 |
| Romance | 7,719 |
| Action | 7,348 |
| Horror | 5,989 |
| Documentary | 5,605 |
| Crime | 5,319 |
| (no genres listed) | 5,062 |
| Adventure | 4,145 |
| Sci-Fi | 3,595 |
| Children | 2,935 |
| Animation | 2,929 |
| Mystery | 2,925 |
| Fantasy | 2,731 |
| War | 1,874 |
| Western | 1,399 |
| Musical | 1,054 |
| Film-Noir | 353 |
| IMAX | 195 |

## 6. Date / Timestamp Ranges (UTC)

| Dataset | Earliest Date (UTC) | Latest Date (UTC) |
|---|---|---|
| `ratings.csv` | 1995-01-09 11:46:49 UTC | 2019-11-21 09:15:03 UTC |
| `tags.csv` | 2005-12-24 13:00:10 UTC | 2019-11-21 06:11:36 UTC |

## 7. Referential Integrity Checks

| Check | Orphan / Unmatched Count |
|---|---:|
| ratings.movieId not in movies.movieId | 0 |
| tags.movieId not in movies.movieId | 0 |
| links.movieId not in movies.movieId | 0 |
| movies.movieId not in links.movieId | 0 |
| genome-scores.movieId not in movies.movieId | 0 |
| genome-scores.tagId not in genome-tags.tagId | 0 |
