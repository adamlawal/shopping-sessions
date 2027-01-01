import polars as pl

USER_DAILY = {
    "user_id": pl.String,
    "day": pl.Date,
    "sessions": pl.Int64,
    "events": pl.Int64,
    "revenue_cents": pl.Int64,
    "top_category": pl.String,
}
CAMPAIGN_DAILY = {
    "campaign_id": pl.String,
    "channel": pl.String,
    "day": pl.Date,
    "sessions": pl.Int64,
    "purchasing_sessions": pl.Int64,
    "revenue_cents": pl.Int64,
    "assisted_sessions": pl.Int64,
}


def user_daily(sessions, ev):
    base = sessions.group_by("person", "day").agg(
        pl.len().alias("sessions"),
        pl.col("events").sum().alias("events"),
        pl.col("revenue").sum().alias("revenue_cents"),
    )
    top = (
        ev.filter(pl.col("event_type") == "purchase")
        .group_by("person", "day", "category")
        .agg(pl.col("revenue").sum().alias("spend"))
        .group_by("person", "day")
        .agg(
            pl.col("category")
            .sort_by(["spend", "category"], descending=[True, False])
            .first()
            .alias("top_category")
        )
    )
    return (
        base.join(top, on=["person", "day"], how="left")
        .select(
            pl.col("person").cast(pl.String).alias("user_id"),
            "day",
            pl.col("sessions").cast(pl.Int64),
            pl.col("events").cast(pl.Int64),
            pl.col("revenue_cents").cast(pl.Int64),
            pl.col("top_category").cast(pl.String),
        )
    )


def campaign_daily(credited, assisted, campaigns):
    cred = credited.group_by("campaign", "day").agg(
        pl.len().alias("sessions"),
        pl.col("has_purchase").sum().alias("purchasing_sessions"),
        pl.col("revenue").sum().alias("revenue_cents"),
    )
    asst = assisted.group_by("campaign", "day").agg(pl.len().alias("assisted_sessions"))
    channel = campaigns.select(pl.col("campaign_id").cast(pl.String).alias("campaign"), "channel")
    return (
        cred.join(asst, on=["campaign", "day"], how="full", coalesce=True)
        .with_columns(
            pl.col("sessions").fill_null(0),
            pl.col("purchasing_sessions").fill_null(0),
            pl.col("revenue_cents").fill_null(0),
            pl.col("assisted_sessions").fill_null(0),
        )
        .join(channel, on="campaign", how="left")
        .with_columns(pl.col("channel").fill_null("organic"))
        .select(
            pl.col("campaign").cast(pl.String).alias("campaign_id"),
            pl.col("channel").cast(pl.String),
            "day",
            pl.col("sessions").cast(pl.Int64),
            pl.col("purchasing_sessions").cast(pl.Int64),
            pl.col("revenue_cents").cast(pl.Int64),
            pl.col("assisted_sessions").cast(pl.Int64),
        )
    )


def write(df, folder, schema):
    folder.mkdir(parents=True, exist_ok=True)
    if df.height == 0:
        df = pl.DataFrame(schema=schema)
    df.write_parquet(folder / "part-0.parquet")
