import polars as pl

from . import reader


def resolve(link_paths):
    links = reader.read_table(link_paths, ["user_id_a", "user_id_b"]).drop_nulls()

    parent = {}

    def find(x):
        root = x
        while parent[root] != root:
            root = parent[root]
        while parent[x] != root:
            parent[x], x = root, parent[x]
        return root

    def union(a, b):
        ra, rb = find(a), find(b)
        if ra == rb:
            return
        # byte-wise smallest stays the root, so a person is named by its smallest ID.
        lo, hi = (ra, rb) if ra < rb else (rb, ra)
        parent[hi] = lo

    for a, b in links.iter_rows():
        parent.setdefault(a, a)
        parent.setdefault(b, b)
        union(a, b)

    ids = list(parent)
    persons = [find(i) for i in ids]
    return pl.DataFrame({"user_id": ids, "person": persons}).with_columns(
        pl.col("user_id").cast(pl.Categorical),
        pl.col("person").cast(pl.Categorical),
    )


def attach(df, mapping):
    return df.join(mapping, on="user_id", how="left").with_columns(
        pl.col("person").fill_null(pl.col("user_id"))
    )
