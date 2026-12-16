"""Chunk-safe initial inspection of raw MovieLens 25M CSV files using Pandas."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd

# Support running as either `python -m src.ingestion.inspect_datasets` or `python src/ingestion/inspect_datasets.py`
_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from src.ingestion.spark_utils import DATA_RAW_MOVIELENS, REPORTS_DIR


EXPECTED_FILES = (
    "movies.csv",
    "ratings.csv",
    "tags.csv",
    "links.csv",
    "genome-scores.csv",
    "genome-tags.csv",
)

# Read large CSVs in chunks so memory usage stays low on standard laptops.
LARGE_FILE_CHUNKSIZE = 500_000


def inspect_csv(file_path: Path, chunksize: int = LARGE_FILE_CHUNKSIZE) -> dict:
    """Inspect a single CSV file's dimensions, columns, dtypes, missing values, and sample."""
    size_mb = round(file_path.stat().st_size / (1024 * 1024), 2)

    total_rows = 0
    missing_counts: pd.Series | None = None
    columns: list[str] = []
    dtypes: dict[str, str] = {}
    sample_rows: list[dict] = []

    reader = pd.read_csv(
        file_path,
        chunksize=chunksize,
        keep_default_na=True,
        low_memory=False,
    )

    for chunk_idx, chunk in enumerate(reader):
        if chunk_idx == 0:
            columns = list(chunk.columns)
            dtypes = {col: str(dtype) for col, dtype in chunk.dtypes.items()}
            head_df = chunk.head(3)
            sample_rows = head_df.where(pd.notna(head_df), None).to_dict(orient="records")
            missing_counts = chunk.isna().sum()
        else:
            missing_counts = missing_counts.add(chunk.isna().sum(), fill_value=0)

        total_rows += len(chunk)

    missing_dict = (
        {col: int(val) for col, val in missing_counts.items()}
        if missing_counts is not None
        else {}
    )

    return {
        "file": file_path.name,
        "size_mb": size_mb,
        "rows": int(total_rows),
        "columns": columns,
        "dtypes": dtypes,
        "missing_values": missing_dict,
        "total_missing": int(sum(missing_dict.values())),
        "sample_rows": sample_rows,
    }


def main() -> int:
    """Inspect all MovieLens 25M CSV files and save a JSON summary report."""
    if not DATA_RAW_MOVIELENS.exists():
        print(f"ERROR: Directory not found: {DATA_RAW_MOVIELENS}")
        return 1

    missing_files = [
        name for name in EXPECTED_FILES if not (DATA_RAW_MOVIELENS / name).exists()
    ]
    if missing_files:
        print(
            "ERROR: Missing expected MovieLens CSV file(s) in "
            f"{DATA_RAW_MOVIELENS}: {', '.join(missing_files)}"
        )
        return 1

    print(f"Inspecting MovieLens 25M files in: {DATA_RAW_MOVIELENS}\n")
    summaries: list[dict] = []

    for filename in EXPECTED_FILES:
        file_path = DATA_RAW_MOVIELENS / filename
        info = inspect_csv(file_path)
        summaries.append(info)

        print(f"--- {info['file']} ({info['size_mb']:.2f} MB) ---")
        print(f"  Rows           : {info['rows']:,}")
        print(f"  Columns ({len(info['columns'])})    : {', '.join(info['columns'])}")
        print(f"  Dtypes         : {info['dtypes']}")
        print(f"  Missing values : {info['missing_values']} (total={info['total_missing']})")
        print(f"  Sample row 1   : {info['sample_rows'][0] if info['sample_rows'] else '<empty>'}\n")

    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    output_path = REPORTS_DIR / "dataset_inspection_summary.json"
    output_path.write_text(json.dumps(summaries, indent=2), encoding="utf-8")
    print(f"Saved inspection summary to: {output_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
