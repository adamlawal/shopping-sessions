from pathlib import Path

import polars as pl

# A field is plain text (no quotes, no commas) or the same wrapped in quotes.
FIELD = r'(?:[^",]*|"[^",]*")'
CHUNK = 2_000_000


def _parse(lines: list[str], columns: list[str]) -> pl.DataFrame:
    n = len(columns)
    well_formed = "^" + FIELD + ("," + FIELD) * (n - 1) + "$"
    return (
        pl.DataFrame({"line": lines}, schema={"line": pl.String})
        .filter(pl.col("line").str.contains(well_formed))
        .select(
            pl.col("line")
            .str.replace_all('"', "", literal=True)
            .str.split_exact(",", n - 1)
            .struct.rename_fields(columns)
        )
        .unnest("line")
        .with_columns(pl.when(pl.col(c) != "").then(pl.col(c)).alias(c) for c in columns)
    )


def read_table(paths: list[Path], columns: list[str], shrink=None) -> pl.DataFrame:
    frames = []
    for path in paths:
        # bytes, not read_text/read_csv: those strip a trailing \r, which the spec keeps as data.
        lines = path.read_bytes().decode("utf-8").split("\n")[1:]
        for i in range(0, len(lines), CHUNK):
            df = _parse(lines[i : i + CHUNK], columns)
            frames.append(shrink(df) if shrink else df)
    if not frames:
        empty = _parse([], columns)
        return shrink(empty) if shrink else empty
    return pl.concat(frames)
