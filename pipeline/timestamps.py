import polars as pl

MS_PER_DAY = 86_400_000

# [0-9] not \d: \d also matches non-ASCII digits like Arabic-Indic and full-width.
_F1 = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$"
_F2 = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}[+-][0-9]{2}:[0-9]{2}$"
_F3 = r"^[0-9]+$"


def to_ms(col: str) -> pl.Expr:
    s = pl.col(col)
    # to_date(strict=False) nulls impossible calendar dates (Feb 30) but keeps real leap days.
    days = s.str.slice(0, 10).str.to_date("%Y-%m-%d", strict=False).cast(pl.Int64)
    hh = s.str.slice(11, 2).cast(pl.Int64, strict=False)
    mm = s.str.slice(14, 2).cast(pl.Int64, strict=False)
    sec = s.str.slice(17, 2).cast(pl.Int64, strict=False)
    clock = (hh * 3600 + mm * 60 + sec) * 1000
    clock_ok = (hh < 24) & (mm < 60) & (sec < 60)

    sign = pl.when(s.str.slice(19, 1) == "-").then(-1).otherwise(1)
    oh = s.str.slice(20, 2).cast(pl.Int64, strict=False)
    om = s.str.slice(23, 2).cast(pl.Int64, strict=False)
    offset = sign * (oh * 3600 + om * 60) * 1000
    offset_ok = (oh < 24) & (om < 60)

    base = days * MS_PER_DAY + clock
    return (
        pl.when(s.str.contains(_F1) & clock_ok & days.is_not_null())
        .then(base)
        .when(s.str.contains(_F2) & clock_ok & offset_ok & days.is_not_null())
        .then(base - offset)
        .when(s.str.contains(_F3))
        .then(s.cast(pl.Int64, strict=False))
        .otherwise(None)
        .cast(pl.Int64)
    )
