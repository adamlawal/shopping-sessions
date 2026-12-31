"""The processing stages, one function at a time.

Each stage is a stub to fill in as you follow the tutorial. Keep them small and
testable, and check each against the fixtures as you go. The docstrings cite the
section of rules.md that governs the stage — that is the source of truth.
"""
from __future__ import annotations

from pathlib import Path

import polars as pl


def read_window(data_dir: Path) -> tuple[int, int]:
    """manifest.json -> (window_start_ms, window_end_ms), UTC epoch milliseconds."""
    # TODO: parse DATA_DIR/manifest.json (window_start, window_end are F1 "...Z").
    raise NotImplementedError


def resolve_people(data_dir: Path) -> dict[str, str]:
    """links/ -> map every user_id to its person's name (byte-wise smallest ID).

    rules.md "Linked IDs": drop malformed/empty-side lines, union transitively,
    name each person by the byte-wise smallest of their IDs. IDs compare exactly.
    """
    # TODO: union-find over links/*.csv.
    raise NotImplementedError


def load_events(data_dir: Path, window: tuple[int, int]) -> pl.DataFrame:
    """events/ -> surviving events, deduped and validated.

    rules.md "Events": parse (drop malformed / empty event_id); dedup on event_id
    keeping the smallest ingest_ts (BEFORE validation); validate the kept copy;
    drop late events (ingest_ts - ts > 24h).
    """
    # TODO.
    raise NotImplementedError


def load_clicks(data_dir: Path, window: tuple[int, int]) -> pl.DataFrame:
    """clicks/ -> valid, deduped clicks.

    rules.md "Clicks": parse (drop malformed / empty click_id); dedup on click_id;
    validate (non-empty user, ts valid & in click window, campaign in campaigns.csv).
    """
    # TODO.
    raise NotImplementedError


def load_products(data_dir: Path) -> pl.DataFrame:
    """products.csv -> product_id -> category. Missing products are "unknown"."""
    # TODO.
    raise NotImplementedError


def load_campaigns(data_dir: Path) -> pl.DataFrame:
    """campaigns.csv -> campaign_id -> channel. The set of known campaigns."""
    # TODO.
    raise NotImplementedError


def sessionize_and_aggregate(people, events, clicks, products, campaigns):
    """Sessionize per person, credit/assist clicks, aggregate the two tables.

    rules.md "Events" (sessionize, one-day-per-session, categories) and "Clicks"
    (credit = latest click <= session_start within 7d, ties -> smallest click_id,
    else organic; assists = distinct campaigns with a qualifying click).

    Returns (user_daily, campaign_daily) as Polars DataFrames.
    """
    # TODO.
    raise NotImplementedError
