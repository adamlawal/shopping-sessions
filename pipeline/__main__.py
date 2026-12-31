"""Shopping Sessions pipeline — package entry point.

Reads the raw CSVs under DATA_DIR and writes the user_daily and campaign_daily
Parquet tables under OUTPUT_DIR, following rules.md exactly.

Run it as a module:

    python3 -m pipeline [DATA_DIR] [OUTPUT_DIR]

DATA_DIR / OUTPUT_DIR may be passed as arguments or as environment variables
(arguments win). This is a scaffold: the I/O contract and output writing are
done, and each stage in `stages.py` is a stub to fill in. As written it emits
empty (but schema-correct) tables, so the harness runs end to end:

    python3 scripts/run_fixtures.py fixtures -- python3 -m pipeline
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import polars as pl

from . import outputs


def run(data_dir: Path, out_dir: Path) -> None:
    """Wire the stages together. For now, emit empty tables."""
    # from . import stages
    # window = stages.read_window(data_dir)
    # people = stages.resolve_people(data_dir)
    # events = stages.load_events(data_dir, window)
    # clicks = stages.load_clicks(data_dir, window)
    # products = stages.load_products(data_dir)
    # campaigns = stages.load_campaigns(data_dir)
    # user_daily, campaign_daily = stages.sessionize_and_aggregate(
    #     people, events, clicks, products, campaigns)
    user_daily = pl.DataFrame(schema=outputs.USER_DAILY)
    campaign_daily = pl.DataFrame(schema=outputs.CAMPAIGN_DAILY)
    outputs.write(user_daily, out_dir / "user_daily")
    outputs.write(campaign_daily, out_dir / "campaign_daily")


def main() -> None:
    args = sys.argv[1:]
    data_dir = Path(args[0] if len(args) > 0 else os.environ["DATA_DIR"])
    out_dir = Path(args[1] if len(args) > 1 else os.environ["OUTPUT_DIR"])
    run(data_dir, out_dir)


if __name__ == "__main__":
    main()
