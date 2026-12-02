"""
- gold = one row per (Paris date, Paris hour, line) built from silver/calls (exercise 6)
- columns: calls, measured, cancelled, cancel_rate, median_delay_s, p90_delay_s (NULL under 20 measured calls)
- hour and date are Paris time: gold is read by people, silver stays UTC
- a Paris day D starts at 23:00 UTC on D-1 (22:00 in summer): it needs silver D-1 and D, built only when both exist
- output: gold/line_hour/date={date}/line_hour.parquet (date only in the folder name, like bronze and silver)
- percentiles are NOT additive: a p90 over several days or lines is computed again from silver, never from these rows
- every run finds the days left to do by itself: run it every hour after silver
- usage: python gold.py            (everything that is ready)
         python gold.py day 2026-11-24
"""


from datetime import datetime, timedelta
import time
from dotenv import load_dotenv
import os
import sys
import pytz
import fsspec
import duckdb


load_dotenv()

BRONZE_ROOT = os.getenv("BRONZE_ROOT")

# silver and gold next to bronze: data/bronze -> data/silver, data/gold
SILVER_ROOT = os.getenv("SILVER_ROOT", BRONZE_ROOT.rstrip("/").rsplit("/", 1)[0] + "/silver")
fs_silver, silver_root = fsspec.core.url_to_fs(SILVER_ROOT)
GOLD_ROOT = os.getenv("GOLD_ROOT", BRONZE_ROOT.rstrip("/").rsplit("/", 1)[0] + "/gold")
fs_gold, gold_root = fsspec.core.url_to_fs(GOLD_ROOT)

TIMEZONE = "Europe/Paris"
MIN_MEASURED = 20  # under this, median and p90 of a line-hour are NULL (too few calls to say)


def connect():
    con = duckdb.connect()
    con.sql("SET TimeZone = 'UTC'")
    con.sql("SET threads = 2")   # 2 OCPU, shared with the poller, archive and silver
    con.sql("SET memory_limit = '4GB'")
    return con


def now():
    return datetime.now(pytz.utc)


def silver_path(date):
    return f"{silver_root}/calls/date={date}/calls.parquet"


def gold_path(date):
    return f"{gold_root}/line_hour/date={date}/line_hour.parquet"


def day_before(date):
    return str(datetime.strptime(str(date), "%Y-%m-%d").date() - timedelta(days=1))


def write_parquet(con, query, path):
    # same as silver: temp name then one move, the parquet appears complete or not at all
    fs_gold.makedirs(path.rsplit("/", 1)[0], exist_ok=True)
    tmp = path + ".tmp"
    con.sql(f"COPY ({query}) TO '{tmp}' (FORMAT parquet)")
    fs_gold.mv(tmp, path)


def gold_day(con, date):
    start = time.time()
    files = [silver_path(day_before(date)), silver_path(date)]
    missing = [p for p in files if not fs_silver.exists(p)]
    if missing:
        # half a Paris day would look like a whole one to the reader: never write it
        print(f"{now().isoformat(timespec='seconds')} gold day {date} skipped, missing silver {missing}", flush=True)
        return "skipped"
    file_list = "[" + ", ".join(f"'{p}'" for p in files) + "]"

    # my query from the notebook (exercise 6), for one day
    query = f"""
    WITH calls AS (
        SELECT *, timezone('{TIMEZONE}', coalesce(aimed_time, expected_departure, expected_arrival)) AS local_time
        FROM read_parquet({file_list}, hive_partitioning=False, union_by_name=True)
    )
    SELECT extract('hour' FROM local_time) AS hour, line_ref, COUNT(*) AS calls,
    COUNT(*) FILTER(WHERE category = 'measured') AS measured,
    COUNT(*) FILTER(WHERE category = 'cancelled') AS cancelled,
    COUNT(*) FILTER(WHERE category = 'cancelled') / COUNT(*) AS cancel_rate,
    -- delay_s is NULL for every category except measured, quantile_cont skips NULLs
    CASE WHEN COUNT(*) FILTER(WHERE category = 'measured') >= {MIN_MEASURED} THEN quantile_cont(delay_s, 0.5) END AS median_delay_s,
    CASE WHEN COUNT(*) FILTER(WHERE category = 'measured') >= {MIN_MEASURED} THEN quantile_cont(delay_s, 0.9) END AS p90_delay_s
    FROM calls
    WHERE CAST(local_time AS DATE) = DATE '{date}'
    GROUP BY hour, line_ref
    ORDER BY hour, line_ref
    """
    path = gold_path(date)
    try:
        write_parquet(con, query, path)
    except Exception as e:
        # log it, try again next run
        print(f"{now().isoformat(timespec='seconds')} gold day {date} status=failed error={type(e).__name__}: {str(e)[:300]}", flush=True)
        return "failed"
    rows, lines, hours = con.sql(f"SELECT COUNT(*), COUNT(DISTINCT line_ref), COUNT(DISTINCT hour) FROM read_parquet('{path}')").fetchall()[0]
    print(f"{now().isoformat(timespec='seconds')} gold day {date} status=ok rows={rows} lines={lines} hours={hours} total={time.time() - start:.1f}s", flush=True)
    return "ok"


def todo():
    # a Paris day is ready when silver has it and the day before, and gold does not have it yet
    dates = sorted({p.split("/")[-1].split("=")[-1] for p in fs_silver.glob(f"{silver_root}/calls/date=*")})
    return [d for d in dates if day_before(d) in dates and not fs_gold.exists(gold_path(d))]


def run():
    con = connect()
    days = todo()
    print(f"{now().isoformat(timespec='seconds')} gold: {len(days)} days to do", flush=True)
    results = [gold_day(con, date) for date in days]
    print(f"done: {results.count('ok')} ok, {results.count('failed')} failed, {results.count('skipped')} skipped", flush=True)
    return results


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "day":
        gold_day(connect(), sys.argv[2])
    else:
        run()
