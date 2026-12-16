"""Unit tests for TMDB validation/caching helpers and Spark session configuration."""

from __future__ import annotations

import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from src.ingestion.ingest_tmdb import get_cache_path, validate_and_extract_movie


def test_get_cache_path_shards_by_thousand() -> None:
    """Verify TMDB JSON cache files are sharded into 1000-ID buckets."""
    path = get_cache_path(862, cache_dir=Path("data/raw/tmdb/cache"))
    assert path.as_posix().endswith("0000/862.json")

    path_high = get_cache_path(12345, cache_dir=Path("data/raw/tmdb/cache"))
    assert path_high.as_posix().endswith("0012/12345.json")


def test_validate_and_extract_movie_valid_payload() -> None:
    """Verify valid TMDB payload extracts normalized fields cleanly."""
    payload = {
        "id": 862,
        "title": "Toy Story",
        "original_language": "en",
        "release_date": "1995-10-30",
        "runtime": 81,
        "popularity": 105.4,
        "vote_average": 8.0,
        "vote_count": 17500,
        "status": "Released",
        "overview": "Led by Woody, Andy's toys live happily in his room.",
        "production_companies": [{"name": "Pixar"}, {"name": "Walt Disney Pictures"}],
        "_fetched_at_utc": "2026-12-16 20:00:00 UTC",
    }
    extracted = validate_and_extract_movie(payload, movie_id=1, tmdb_id=862)
    assert extracted is not None
    assert extracted["movieId"] == 1
    assert extracted["tmdbId"] == 862
    assert extracted["tmdb_title"] == "Toy Story"
    assert extracted["release_date"] == "1995-10-30"
    assert extracted["runtime"] == 81
    assert extracted["production_companies"] == "Pixar|Walt Disney Pictures"


def test_validate_and_extract_movie_rejects_not_found_and_mismatch() -> None:
    """Verify 404 markers and mismatched TMDB IDs return None."""
    assert validate_and_extract_movie({"id": 862, "_not_found": True}, 1, 862) is None
    assert validate_and_extract_movie({"id": 999, "title": "Wrong"}, 1, 862) is None


def test_validate_and_extract_movie_handles_bad_date_without_crashing() -> None:
    """Verify malformed release_date becomes None instead of fabricating or crashing."""
    payload = {"id": 862, "title": "Toy Story", "release_date": "invalid-date"}
    extracted = validate_and_extract_movie(payload, movie_id=1, tmdb_id=862)
    assert extracted is not None
    assert extracted["release_date"] is None
