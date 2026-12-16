"""Restartable, rate-limited TMDB API metadata ingestion with local JSON caching.

Attribution notice:
    This product uses the TMDB API but is not endorsed or certified by TMDB.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests
from dotenv import load_dotenv

# Support running as either `python -m src.ingestion.ingest_tmdb` or `python src/ingestion/ingest_tmdb.py`
_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from src.ingestion.spark_utils import DATA_RAW_MOVIELENS, DATA_RAW_TMDB, REPORTS_DIR


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger("ingest_tmdb")

TMDB_API_BASE = "https://api.themoviedb.org/3"
TMDB_CACHE_DIR = DATA_RAW_TMDB / "cache"
TMDB_OUTPUT_JSONL = DATA_RAW_TMDB / "tmdb_movies.jsonl"
TMDB_OUTPUT_PARQUET = DATA_RAW_TMDB / "tmdb_movies.parquet"
DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")

TRANSIENT_STATUS_CODES = {429, 500, 502, 503, 504}


def _is_placeholder(value: str | None) -> bool:
    """Return True if an environment credential is missing or still a placeholder."""
    if not value:
        return True
    cleaned = value.strip()
    return cleaned == "" or cleaned.startswith("your_tmdb_")


def load_tmdb_credentials() -> tuple[str | None, str | None]:
    """Load TMDB credentials from `.env` and environment variables."""
    load_dotenv(_ROOT / ".env")
    bearer = os.environ.get("TMDB_BEARER_TOKEN")
    api_key = os.environ.get("TMDB_API_KEY")
    return (
        None if _is_placeholder(bearer) else bearer.strip(),
        None if _is_placeholder(api_key) else api_key.strip(),
    )


def get_cache_path(tmdb_id: int, cache_dir: Path = TMDB_CACHE_DIR) -> Path:
    """Return sharded cache file path (`cache/<bucket>/<tmdbId>.json`) to keep folders fast."""
    bucket = f"{tmdb_id // 1000:04d}"
    return cache_dir / bucket / f"{tmdb_id}.json"


def load_links_with_tmdb(links_csv: Path = DATA_RAW_MOVIELENS / "links.csv") -> pd.DataFrame:
    """Load MovieLens links.csv and return rows with valid integer tmdbId values."""
    if not links_csv.exists():
        raise FileNotFoundError(f"links.csv not found at: {links_csv}")

    df = pd.read_csv(links_csv, usecols=["movieId", "tmdbId"])
    df = df.dropna(subset=["tmdbId"]).copy()
    df["movieId"] = df["movieId"].astype(int)
    df["tmdbId"] = df["tmdbId"].astype(int)
    df = df.sort_values("movieId").drop_duplicates(subset=["movieId"]).reset_index(drop=True)
    return df


def validate_and_extract_movie(payload: dict, movie_id: int, tmdb_id: int) -> dict | None:
    """Validate a raw TMDB movie payload and extract normalized Week 2 metadata fields."""
    if not isinstance(payload, dict) or payload.get("_not_found"):
        return None

    returned_id = payload.get("id")
    if returned_id is not None and int(returned_id) != int(tmdb_id):
        logger.warning(
            "TMDB ID mismatch for movieId=%s: expected %s, got %s",
            movie_id,
            tmdb_id,
            returned_id,
        )
        return None

    release_date = payload.get("release_date")
    if isinstance(release_date, str):
        release_date = release_date.strip()
        if not DATE_PATTERN.match(release_date):
            release_date = None
    else:
        release_date = None

    def _safe_int(val) -> int | None:
        try:
            return int(val) if val is not None else None
        except (TypeError, ValueError):
            return None

    def _safe_float(val) -> float | None:
        try:
            return float(val) if val is not None else None
        except (TypeError, ValueError):
            return None

    companies_raw = payload.get("production_companies") or []
    companies = "|".join(
        str(c["name"]).strip()
        for c in companies_raw
        if isinstance(c, dict) and c.get("name")
    )

    overview = payload.get("overview")
    overview_clean = overview.strip() if isinstance(overview, str) and overview.strip() else None

    return {
        "movieId": int(movie_id),
        "tmdbId": int(tmdb_id),
        "tmdb_title": (payload.get("title") or "").strip() or None,
        "original_language": (payload.get("original_language") or "").strip() or None,
        "release_date": release_date,
        "runtime": _safe_int(payload.get("runtime")),
        "popularity": _safe_float(payload.get("popularity")),
        "vote_average": _safe_float(payload.get("vote_average")),
        "vote_count": _safe_int(payload.get("vote_count")),
        "status": (payload.get("status") or "").strip() or None,
        "overview": overview_clean,
        "production_companies": companies or None,
        "fetched_at_utc": payload.get("_fetched_at_utc"),
    }


def fetch_tmdb_movie(
    session: requests.Session,
    tmdb_id: int,
    bearer_token: str | None,
    api_key: str | None,
    max_retries: int = 3,
    timeout: int = 15,
) -> dict:
    """Fetch a single movie from TMDB `/movie/{tmdb_id}` with retry and rate-limit handling."""
    url = f"{TMDB_API_BASE}/movie/{tmdb_id}"
    headers = {"Accept": "application/json"}
    params: dict[str, str] = {"language": "en-US"}

    if bearer_token:
        headers["Authorization"] = f"Bearer {bearer_token}"
    elif api_key:
        params["api_key"] = api_key

    for attempt in range(1, max_retries + 1):
        try:
            response = session.get(url, headers=headers, params=params, timeout=timeout)

            if response.status_code == 200:
                data = response.json()
                data["_fetched_at_utc"] = datetime.now(tz=timezone.utc).strftime(
                    "%Y-%m-%d %H:%M:%S UTC"
                )
                return data

            if response.status_code == 404:
                return {
                    "id": tmdb_id,
                    "_not_found": True,
                    "_fetched_at_utc": datetime.now(tz=timezone.utc).strftime(
                        "%Y-%m-%d %H:%M:%S UTC"
                    ),
                }

            if response.status_code in (401, 403):
                raise PermissionError(
                    f"TMDB authentication failed (HTTP {response.status_code}). "
                    "Check TMDB_BEARER_TOKEN or TMDB_API_KEY in your .env file."
                )

            if response.status_code in TRANSIENT_STATUS_CODES and attempt < max_retries:
                retry_after = response.headers.get("Retry-After")
                sleep_s = (
                    float(retry_after)
                    if retry_after and retry_after.isdigit()
                    else float(2**attempt)
                )
                logger.warning(
                    "TMDB HTTP %d for tmdbId=%d (attempt %d/%d); sleeping %.1fs...",
                    response.status_code,
                    tmdb_id,
                    attempt,
                    max_retries,
                    sleep_s,
                )
                time.sleep(sleep_s)
                continue

            response.raise_for_status()

        except requests.RequestException as exc:
            if attempt >= max_retries:
                raise RuntimeError(
                    f"TMDB request failed for tmdbId={tmdb_id} after {max_retries} attempts: "
                    f"{type(exc).__name__}"
                ) from exc
            backoff = float(2**attempt)
            logger.warning(
                "Network error for tmdbId=%d (%s, attempt %d/%d); retrying in %.1fs...",
                tmdb_id,
                type(exc).__name__,
                attempt,
                max_retries,
                backoff,
            )
            time.sleep(backoff)

    raise RuntimeError(f"Exhausted retries for tmdbId={tmdb_id}")


def export_cached_records(
    links_df: pd.DataFrame,
    cache_dir: Path = TMDB_CACHE_DIR,
    jsonl_path: Path = TMDB_OUTPUT_JSONL,
    parquet_path: Path = TMDB_OUTPUT_PARQUET,
) -> dict:
    """Consolidate all valid cached TMDB JSON responses into JSONL and Parquet."""
    records: list[dict] = []
    cached_not_found = 0

    for row in links_df.itertuples(index=False):
        cache_file = get_cache_path(row.tmdbId, cache_dir=cache_dir)
        if not cache_file.exists():
            continue
        payload = json.loads(cache_file.read_text(encoding="utf-8"))
        if payload.get("_not_found"):
            cached_not_found += 1
            continue
        extracted = validate_and_extract_movie(payload, row.movieId, row.tmdbId)
        if extracted is not None:
            records.append(extracted)

    DATA_RAW_TMDB.mkdir(parents=True, exist_ok=True)
    with open(jsonl_path, "w", encoding="utf-8") as handle:
        for rec in records:
            handle.write(json.dumps(rec, ensure_ascii=False) + "\n")

    if records:
        out_df = pd.DataFrame(records)
        out_df.to_parquet(parquet_path, index=False)
    elif parquet_path.exists():
        parquet_path.unlink()

    return {
        "valid_records_exported": len(records),
        "cached_not_found_count": cached_not_found,
        "jsonl_path": str(jsonl_path),
        "parquet_path": str(parquet_path) if records else None,
    }


def run_tmdb_ingestion(
    limit: int | None = None,
    delay_seconds: float | None = None,
    cached_only: bool = False,
) -> dict:
    """Fetch uncached TMDB metadata for MovieLens links and build consolidated outputs."""
    links_df = load_links_with_tmdb()
    TMDB_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)

    bearer_token, api_key = load_tmdb_credentials()
    has_credentials = bool(bearer_token or api_key)

    resolved_limit = (
        limit
        if limit is not None
        else int(os.environ.get("TMDB_MAX_MOVIES", "200"))
    )
    resolved_delay = (
        delay_seconds
        if delay_seconds is not None
        else float(os.environ.get("TMDB_REQUEST_DELAY_SECONDS", "0.25"))
    )

    stats = {
        "generated_at_utc": datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "total_links_with_tmdb_id": int(len(links_df)),
        "credentials_configured": has_credentials,
        "cached_only_mode": cached_only,
        "requested_new_fetches": 0,
        "cache_hits_skipped": 0,
        "fetched_ok": 0,
        "fetched_404": 0,
        "errors": 0,
        "status": "completed",
    }

    if cached_only or not has_credentials:
        if not has_credentials and not cached_only:
            logger.warning(
                "No TMDB credentials found (TMDB_BEARER_TOKEN or TMDB_API_KEY). "
                "Continuing in optional/offline mode using local cache only."
            )
            stats["status"] = "skipped_no_credentials"
        export_info = export_cached_records(links_df)
        stats.update(export_info)
        summary_path = REPORTS_DIR / "tmdb_ingestion_summary.json"
        summary_path.write_text(json.dumps(stats, indent=2), encoding="utf-8")
        return stats

    to_process = links_df if resolved_limit <= 0 else links_df.head(resolved_limit)
    session = requests.Session()

    try:
        for row in to_process.itertuples(index=False):
            cache_file = get_cache_path(row.tmdbId)
            if cache_file.exists():
                stats["cache_hits_skipped"] += 1
                continue

            stats["requested_new_fetches"] += 1
            try:
                payload = fetch_tmdb_movie(
                    session=session,
                    tmdb_id=row.tmdbId,
                    bearer_token=bearer_token,
                    api_key=api_key,
                )
                cache_file.parent.mkdir(parents=True, exist_ok=True)
                cache_file.write_text(
                    json.dumps(payload, ensure_ascii=False, indent=2),
                    encoding="utf-8",
                )
                if payload.get("_not_found"):
                    stats["fetched_404"] += 1
                else:
                    stats["fetched_ok"] += 1

                if stats["requested_new_fetches"] % 25 == 0:
                    logger.info(
                        "Progress: fetched_ok=%d | fetched_404=%d | cache_skipped=%d",
                        stats["fetched_ok"],
                        stats["fetched_404"],
                        stats["cache_hits_skipped"],
                    )
            except PermissionError:
                raise
            except Exception as exc:
                stats["errors"] += 1
                logger.error("Failed for movieId=%d tmdbId=%d: %s", row.movieId, row.tmdbId, exc)

            if resolved_delay > 0:
                time.sleep(resolved_delay)
    finally:
        session.close()

    export_info = export_cached_records(links_df)
    stats.update(export_info)

    summary_path = REPORTS_DIR / "tmdb_ingestion_summary.json"
    summary_path.write_text(json.dumps(stats, indent=2), encoding="utf-8")
    logger.info("Saved TMDB ingestion summary to: %s", summary_path)
    return stats


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments for TMDB enrichment."""
    parser = argparse.ArgumentParser(description="Fetch and cache TMDB metadata for MovieLens movies.")
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Max MovieLens rows to inspect/fetch (0 for all rows; default uses TMDB_MAX_MOVIES or 200).",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=None,
        help="Delay in seconds between API requests (default uses TMDB_REQUEST_DELAY_SECONDS or 0.25).",
    )
    parser.add_argument(
        "--cached-only",
        action="store_true",
        help="Rebuild tmdb_movies.jsonl/parquet strictly from existing local cache without calling the API.",
    )
    return parser.parse_args()


def main() -> int:
    """CLI entry point for TMDB API metadata ingestion."""
    args = parse_args()
    try:
        stats = run_tmdb_ingestion(
            limit=args.limit,
            delay_seconds=args.delay,
            cached_only=args.cached_only,
        )
        print(json.dumps(stats, indent=2))
        return 0
    except PermissionError as exc:
        logger.error("%s", exc)
        return 1
    except Exception as exc:
        logger.exception("TMDB ingestion failed: %s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
