"""Output schemas and the Parquet writer, straight from rules.md.

The two tables and their columns are fixed by the spec; `day` must be a Parquet
DATE. Keep every column name and type exactly as written here — the fixture
harness compares against these.
"""
from __future__ import annotations

from pathlib import Path

import polars as pl

USER_DAILY: dict[str, pl.DataType] = {
    "user_id": pl.String,
    "day": pl.Date,
    "sessions": pl.Int64,
    "events": pl.Int64,
    "revenue_cents": pl.Int64,
    "top_category": pl.String,
}
CAMPAIGN_DAILY: dict[str, pl.DataType] = {
    "campaign_id": pl.String,
    "channel": pl.String,
    "day": pl.Date,
    "sessions": pl.Int64,
    "purchasing_sessions": pl.Int64,
    "revenue_cents": pl.Int64,
    "assisted_sessions": pl.Int64,
}


def write(df: pl.DataFrame, folder: Path) -> None:
    """Write one table as a single Parquet file in its own folder."""
    folder.mkdir(parents=True, exist_ok=True)
    df.write_parquet(folder / "part-0.parquet")
