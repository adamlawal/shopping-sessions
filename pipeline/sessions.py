import polars as pl

from . import people

GAP_MS = 1_800_000
DAY_MS = 86_400_000


def sessionize(events, mapping, products):
    ev = (
        people.attach(events, mapping)
        .join(products, on="product_id", how="left")
        .with_columns(pl.col("category").fill_null("unknown"))
        .sort("person", "ts")
    )
    # gap is between a row and the previous one per person; equal ts give a 0 gap, so they share a session.
    new_session = ((pl.col("ts") - pl.col("ts").shift(1).over("person")) > GAP_MS).fill_null(True)
    ev = ev.with_columns(new_session.cum_sum().over("person").alias("sid"))
    ev = ev.with_columns(pl.col("ts").min().over("person", "sid").alias("start"))
    return ev.with_columns((pl.col("start") // DAY_MS).cast(pl.Int32).cast(pl.Date).alias("day"))


def session_table(ev):
    return ev.group_by("person", "sid").agg(
        pl.col("start").first(),
        pl.col("day").first(),
        pl.len().alias("events"),
        pl.col("revenue").sum().alias("revenue"),
        (pl.col("event_type") == "purchase").any().alias("has_purchase"),
    )
