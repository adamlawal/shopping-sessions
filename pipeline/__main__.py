import json
import os
import resource
import sys
import time
from datetime import datetime
from pathlib import Path

import polars as pl

from . import attribution, events, output, people, reader, sessions


def window_ms(iso: str) -> int:
    return int(datetime.fromisoformat(iso).timestamp() * 1000)


def timer():
    last = [time.time()]
    # ru_maxrss is bytes on macOS, kilobytes on Linux.
    scale = 1 if sys.platform == "darwin" else 1024

    def step(name):
        now = time.time()
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * scale / 1_048_576
        print(f"{name}: {now - last[0]:.1f}s  peak {peak:.0f} MB", file=sys.stderr)
        last[0] = now

    return step


def run(data: Path, out: Path) -> None:
    step = timer()

    manifest = json.loads((data / "manifest.json").read_text())
    ws, we = window_ms(manifest["window_start"]), window_ms(manifest["window_end"])

    campaigns = reader.read_table([data / "campaigns.csv"], ["campaign_id", "channel"]).with_columns(
        pl.col("campaign_id").cast(pl.Categorical)
    )
    products = reader.read_table([data / "products.csv"], ["product_id", "category"]).with_columns(
        pl.col("product_id").cast(pl.Categorical)
    )
    mapping = people.resolve(sorted((data / "links").glob("*.csv")))
    step("read people, products, campaigns")

    ev = events.finalize_events(
        reader.read_table(sorted((data / "events").glob("*.csv")), events.EVENT_COLS, events.shrink_events),
        ws,
        we,
    )
    step("events")

    clicks = people.attach(
        events.finalize_clicks(
            reader.read_table(sorted((data / "clicks").glob("*.csv")), events.CLICK_COLS, events.shrink_clicks),
            campaigns,
            ws,
            we,
        ),
        mapping,
    )
    step("clicks")

    tagged = sessions.sessionize(ev, mapping, products)
    sess = sessions.session_table(tagged)
    step("sessions")

    credited = attribution.credit(sess, clicks)
    assisted = attribution.assists(sess, clicks)
    step("attribution")

    output.write(output.user_daily(sess, tagged), out / "user_daily", output.USER_DAILY)
    output.write(output.campaign_daily(credited, assisted, campaigns), out / "campaign_daily", output.CAMPAIGN_DAILY)
    step("output")


def main() -> None:
    args = sys.argv[1:]
    data = Path(args[0] if len(args) > 0 else os.environ["DATA_DIR"])
    out = Path(args[1] if len(args) > 1 else os.environ["OUTPUT_DIR"])
    run(data, out)


if __name__ == "__main__":
    main()
