import polars as pl

WEEK_MS = 604_800_000


def credit(sessions, clicks):
    # tie on the same ms goes to the smallest click_id, so keep that one per (person, ts) first.
    c = (
        clicks.sort("click_id")
        .unique(subset=["person", "ts"], keep="first", maintain_order=True)
        .sort("person", "ts")
        .select("person", "ts", "campaign_id")
    )
    s = sessions.sort("person", "start")
    out = s.join_asof(
        c, left_on="start", right_on="ts", by="person", strategy="backward", tolerance=WEEK_MS
    )
    return out.with_columns(pl.col("campaign_id").cast(pl.String).fill_null("organic").alias("campaign"))


def assists(sessions, clicks):
    # integer codes: grouping and asof on two Categorical keys is pathologically slow at scale.
    c = clicks.select(
        "campaign_id",
        "ts",
        pl.col("person").to_physical().alias("p"),
        pl.col("campaign_id").to_physical().alias("cc"),
    ).sort("p", "cc", "ts")
    # already sorted by (p, cc, ts), so a global cum_sum of the break flag numbers the merged
    # 7-day intervals without a per-group window. A click covers sessions in [ts, ts + 7d].
    same = (pl.col("p") == pl.col("p").shift(1)) & (pl.col("cc") == pl.col("cc").shift(1))
    near = (pl.col("ts") - pl.col("ts").shift(1)) <= WEEK_MS
    c = c.with_columns((~(same & near)).fill_null(True).cum_sum().alias("ivl"))
    intervals = c.group_by("ivl").agg(
        pl.col("p").first(),
        pl.col("campaign_id").first(),
        pl.col("ts").min().alias("lo"),
        (pl.col("ts").max() + WEEK_MS).alias("hi"),
    )

    s = sessions.with_columns(pl.col("person").to_physical().alias("p")).sort("p", "start").with_columns(
        pl.int_range(pl.len()).over("p").alias("s_no")
    )
    s_sorted = s.select("p", "start", "s_no")

    first = intervals.sort("p", "lo").join_asof(
        s_sorted, left_on="lo", right_on="start", by="p", strategy="forward"
    ).select("ivl", "p", "campaign_id", pl.col("s_no").alias("first_no"))
    last = intervals.sort("p", "hi").join_asof(
        s_sorted, left_on="hi", right_on="start", by="p", strategy="backward"
    ).select("ivl", pl.col("s_no").alias("last_no"))

    ranges = (
        first.join(last, on="ivl")
        .filter(
            pl.col("first_no").is_not_null()
            & pl.col("last_no").is_not_null()
            & (pl.col("first_no") <= pl.col("last_no"))
        )
        .select("p", "campaign_id", pl.int_ranges("first_no", pl.col("last_no") + 1).alias("s_no"))
        .explode("s_no")
    )
    return ranges.join(s.select("p", "s_no", "day"), on=["p", "s_no"]).with_columns(
        pl.col("campaign_id").cast(pl.String).alias("campaign")
    )
