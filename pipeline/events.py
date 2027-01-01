import polars as pl

from . import timestamps

EVENT_COLS = ["event_id", "user_id", "ts", "ingest_ts", "event_type", "product_id", "price_cents"]
CLICK_COLS = ["click_id", "user_id", "campaign_id", "ts"]

EVENT_TYPE = pl.Enum(["view", "cart", "purchase"])
DAY_MS = 86_400_000
WEEK_MS = 7 * DAY_MS


def shrink_events(df):
    return df.filter(pl.col("event_id").is_not_null()).select(
        pl.col("event_id"),
        pl.col("user_id").cast(pl.Categorical),
        timestamps.to_ms("ts").alias("ts"),
        timestamps.to_ms("ingest_ts").alias("ingest"),
        pl.col("event_type").cast(EVENT_TYPE, strict=False),  # bad type or case variant -> null
        pl.col("product_id").cast(pl.Categorical),
        pl.col("price_cents"),
    )


def shrink_clicks(df):
    return df.filter(pl.col("click_id").is_not_null()).select(
        pl.col("click_id"),  # kept as string for the byte-wise smallest-id tie-break
        pl.col("user_id").cast(pl.Categorical),
        pl.col("campaign_id").cast(pl.Categorical),
        timestamps.to_ms("ts").alias("ts"),
    )


def finalize_events(df, ws, we):
    price = (
        pl.when(pl.col("price_cents").str.contains(r"^[0-9]+$"))
        .then(pl.col("price_cents").cast(pl.Int64, strict=False))
        .otherwise(None)
    )
    return (
        df.sort("ingest")
        .unique(subset="event_id", keep="first", maintain_order=True)  # smallest ingest per event_id
        .drop("event_id")
        .with_columns(price.alias("price"))
        .filter(
            pl.col("user_id").is_not_null()
            & pl.col("ts").is_not_null()
            & (pl.col("ts") >= ws)
            & (pl.col("ts") < we)
            & pl.col("event_type").is_not_null()
            & pl.col("product_id").is_not_null()
            & (
                (pl.col("event_type") != "purchase")
                | (pl.col("price").is_between(1, 10_000_000))
            )
        )
        .filter((pl.col("ingest") - pl.col("ts")) <= DAY_MS)  # over 24h late is dropped; exactly 24h kept
        .with_columns(
            pl.when(pl.col("event_type") == "purchase").then(pl.col("price")).otherwise(0).alias("revenue")
        )
        .select("user_id", "ts", "event_type", "product_id", "revenue")
    )


def finalize_clicks(df, campaigns, ws, we):
    click_ws = ws - WEEK_MS
    return (
        df.unique(subset="click_id", keep="first")
        .filter(
            pl.col("user_id").is_not_null()
            & pl.col("ts").is_not_null()
            & (pl.col("ts") >= click_ws)
            & (pl.col("ts") < we)
        )
        .join(campaigns.select("campaign_id"), on="campaign_id", how="semi")
        .select("click_id", "user_id", "campaign_id", "ts")
    )
