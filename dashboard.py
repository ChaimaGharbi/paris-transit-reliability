"""
- the small dashboard on chaimagharbi.com/transit reads ONE file: transit.json, written here every night (ADR-0010)
- 3 parts: status (is it running, since when), worst lines this week (p90 delay), delay by hour of day
  + what is NOT measured and why (trust)
- delays come from silver, not gold: a weekly p90 can't be built from hourly p90s (percentiles don't add up)
- counts and shares come from gold and the meta.json files (sums of sums are fine)
- the week = the last 7 days that have a silver file; the 7 days before it are the comparison week
- a weekly p90 hides its shape: G went 24.1 -> 11.0 min because it broke for 2 days, not because it is a bad line.
  so every ranked line carries last week's p90 next to this week's (ADR-0011)
- PUBLISH_ROOT is a local folder for now, a bucket later (Oracle Object Storage): only the .env changes (fsspec)
- usage: python dashboard.py
"""


from datetime import datetime
from dotenv import load_dotenv
import os
import json
import time
import pytz
import fsspec
import duckdb


load_dotenv()

BRONZE_ROOT = os.getenv("BRONZE_ROOT")
fs, root = fsspec.core.url_to_fs(BRONZE_ROOT)
SILVER_ROOT = os.getenv("SILVER_ROOT", BRONZE_ROOT.rstrip("/").rsplit("/", 1)[0] + "/silver")
fs_silver, silver_root = fsspec.core.url_to_fs(SILVER_ROOT)
GOLD_ROOT = os.getenv("GOLD_ROOT", BRONZE_ROOT.rstrip("/").rsplit("/", 1)[0] + "/gold")
fs_gold, gold_root = fsspec.core.url_to_fs(GOLD_ROOT)
PUBLISH_ROOT = os.getenv("PUBLISH_ROOT", BRONZE_ROOT.rstrip("/").rsplit("/", 1)[0] + "/publish")
fs_pub, pub_root = fsspec.core.url_to_fs(PUBLISH_ROOT)

DAYS = 7
MIN_MEASURED = 1200          # same rule as exercise 6 (500 over 3 days), scaled to 7 days
SHARE_ZERO_MAX = 0.8         # Dec 12: trains on time really have delay 0 (N, P, U, V ~0.5 with 13-20% late > 1 min). TER and 4626 ≥ 0.85 almost never report a delay
TOP = 15
MIN_LINE_HOUR = 20           # a line's p90 in one hour needs at least 20 calls over the week (same as gold)
MIN_HOUR_CALLS = 20000       # an hour of the week with fewer calls is flagged few_calls (night buses)

# lines kept out of the delay ranking on purpose, with the reason shown on the page
EXCLUDED = {
    "STIF:Line::C02317:": "frequent line: delay vs the timetable grows all day but trams keep passing every few minutes (headway test, Dec 7)",
}


def now():
    return datetime.now(pytz.utc)


def silver_days():
    return sorted(p.split("date=")[1].split("/")[0] for p in fs_silver.glob(f"{silver_root}/calls/date=*/calls.parquet"))


def week():
    # last DAYS dates that have a silver file, oldest first
    return silver_days()[-DAYS:]


def previous_week():
    # the DAYS days just before this week. empty while there is less than 2 weeks of silver
    return silver_days()[-2 * DAYS:-DAYS]


def connect(days, prev_days=()):
    con = duckdb.connect()
    con.sql("SET threads = 2")
    files = [f"{silver_root}/calls/date={d}/calls.parquet" for d in days]
    con.sql(f"CREATE VIEW silver AS SELECT * FROM read_parquet({files}, hive_partitioning=false, union_by_name=true)")
    con.sql(f"CREATE VIEW lines AS SELECT * FROM read_parquet('{silver_root}/ref/lines.parquet')")
    # one row per line for the week: is it measured for real? (TàD, share_zero, EXCLUDED)
    excluded = ", ".join(f"'{l}'" for l in EXCLUDED) or "''"
    con.sql(f"""
    CREATE TABLE line_week AS
    SELECT silver.line_ref, lines.mode, coalesce(lines.name, silver.line_ref) AS name,
           COUNT(*) AS measured,
           COUNT(*) FILTER (WHERE delay_s = 0) / COUNT(*) AS share_zero,
           coalesce(lines.name, '') LIKE 'TàD%' AS on_demand,
           silver.line_ref IN ({excluded}) AS excluded
    FROM silver LEFT JOIN lines ON silver.line_ref = lines.line_ref
    WHERE category = 'measured'
    GROUP BY silver.line_ref, lines.mode, lines.name
    """)
    con.sql(f"""
    CREATE VIEW good_lines AS SELECT * FROM line_week
    WHERE NOT on_demand AND NOT excluded AND share_zero <= {SHARE_ZERO_MAX}
    """)
    # same thing for the week before, p90 only: it is there to be compared, not ranked
    con.sql("CREATE TABLE line_prev (line_ref VARCHAR, measured BIGINT, p90_min DOUBLE)")
    if prev_days:
        prev_files = [f"{silver_root}/calls/date={d}/calls.parquet" for d in prev_days]
        con.sql(f"""
        INSERT INTO line_prev
        SELECT line_ref, COUNT(*), quantile_cont(delay_s, 0.9) / 60
        FROM read_parquet({prev_files}, hive_partitioning=false, union_by_name=true)
        WHERE category = 'measured'
        GROUP BY line_ref HAVING COUNT(*) >= {MIN_MEASURED}
        """)
    return con


def worst_lines(con):
    # query (a), Dec 7: weekly p90 per line, only lines measured for real and with enough calls
    # prev_p90_min is NULL when the line was not ranked last week (too few calls, or no history yet)
    rows = con.sql(f"""
    SELECT g.mode, g.name, g.line_ref, COUNT(*) AS measured,
           round(quantile_cont(s.delay_s, 0.5) / 60, 1) AS median_min,
           round(quantile_cont(s.delay_s, 0.9) / 60, 1) AS p90_min,
           round(p.p90_min, 1) AS prev_p90_min,
           CASE WHEN p.p90_min > 0
                THEN round(100 * (quantile_cont(s.delay_s, 0.9) / 60 - p.p90_min) / p.p90_min) END AS change_pct
    FROM silver s JOIN good_lines g ON s.line_ref = g.line_ref
    LEFT JOIN line_prev p ON s.line_ref = p.line_ref
    WHERE s.category = 'measured'
    GROUP BY g.mode, g.name, g.line_ref, p.p90_min
    HAVING COUNT(*) >= {MIN_MEASURED}
    ORDER BY p90_min DESC
    LIMIT {TOP}
    """)
    return [dict(zip(rows.columns, r)) for r in rows.fetchall()]


def by_hour(con):
    # query (b), Dec 12: delay by hour of day (Paris time of the planned time, same hour as gold)
    # network view (chosen): one vote per line -> p90 of each line in that hour, then the median of those
    # riders view (kept next to it): every call counts once, so busy lines weigh more
    # an hour with too few calls is flagged, not hidden: the night buses give noisy numbers (2h: 5,805 calls)
    rows = con.sql(f"""
    WITH calls AS (
        SELECT s.line_ref, s.delay_s,
               extract('hour' FROM timezone('Europe/Paris', coalesce(s.aimed_time, s.expected_departure, s.expected_arrival))) AS hour
        FROM silver s JOIN good_lines g ON s.line_ref = g.line_ref
        WHERE s.category = 'measured'
    ),
    line_hour AS (
        -- p90 per line per hour, only when the line has enough calls in that hour (gold's rule: 20)
        SELECT hour, line_ref, quantile_cont(delay_s, 0.9) AS p90_s
        FROM calls
        GROUP BY hour, line_ref
        HAVING COUNT(*) >= {MIN_LINE_HOUR}
    ),
    network AS (
        SELECT hour, COUNT(*) AS lines, quantile_cont(p90_s, 0.5) AS network_p90_s
        FROM line_hour GROUP BY hour
    ),
    riders AS (
        SELECT hour, COUNT(*) AS measured,
               quantile_cont(delay_s, 0.5) AS median_s, quantile_cont(delay_s, 0.9) AS p90_s
        FROM calls GROUP BY hour
    )
    SELECT r.hour, r.measured, coalesce(n.lines, 0) AS lines,
           round(n.network_p90_s / 60, 1) AS network_p90_min,
           round(r.median_s / 60, 1) AS riders_median_min,
           round(r.p90_s / 60, 1) AS riders_p90_min,
           r.measured < {MIN_HOUR_CALLS} AS few_calls
    FROM riders r LEFT JOIN network n ON r.hour = n.hour
    ORDER BY r.hour
    """)
    return [dict(zip(rows.columns, r)) for r in rows.fetchall()]


def not_measured(con):
    # trust: lines that run but don't give a real delay, and why
    rows = con.sql(f"""
    SELECT name, line_ref, mode, measured,
           CASE WHEN excluded THEN 'excluded'
                WHEN on_demand THEN 'on demand: no fixed timetable'
                ELSE 'reports a delay so rarely that its p90 is 0: it would look perfect, so it is not ranked' END AS reason
    FROM line_week
    WHERE (on_demand OR excluded OR share_zero > {SHARE_ZERO_MAX}) AND measured >= {MIN_MEASURED}
    ORDER BY measured DESC
    """).fetchall()
    out = []
    for name, line_ref, mode, measured, reason in rows:
        out.append({"name": name, "line_ref": line_ref, "mode": mode, "measured": measured,
                    "reason": EXCLUDED.get(line_ref, reason)})
    return out


def coverage(con, days):
    # share of calls that get a delay at all (gold counts: sums are fine)
    gold_files = [f"{gold_root}/line_hour/date={d}/line_hour.parquet" for d in days if fs_gold.exists(f"{gold_root}/line_hour/date={d}/line_hour.parquet")]
    calls, measured = con.sql(f"""
    SELECT SUM(calls), SUM(measured) FROM read_parquet({gold_files}, hive_partitioning=false)
    """).fetchall()[0] if gold_files else (None, None)
    return {
        # gold days actually found: less than 7 means the numbers below are not the whole week
        "gold_days": len(gold_files),
        "calls": calls,
        "measured_share": round(measured / calls, 3) if calls else None,
        "not_measured_note": "RATP metro, buses and trams send no timetable, they run on frequency: no delay to measure (regularity comes later)",
    }


def status(con, days):
    # is it running? last ok snapshot, days recorded, runs captured (meta.json, one per run)
    # raw is kept 7 days then archived (ADR-0006), so the meta.json still on disk = the last ~7 days of runs
    metas = fs.glob(f"{root}/prim_global/date=*/hour=*/*.meta.json")
    runs, ok, last_ok = 0, 0, None
    if metas:
        runs, ok, last_ok = con.sql(f"""
        SELECT COUNT(*), COUNT(*) FILTER (WHERE status = 'ok'), max(request_time) FILTER (WHERE status = 'ok')
        FROM read_json({metas}, union_by_name=true)
        -- only the last 7 days, even if older meta.json are still around (my laptop had some from Nov 14)
        WHERE request_time >= now() - INTERVAL 7 DAY
        """).fetchall()[0]
    recorded = len(fs_silver.glob(f"{silver_root}/calls/date=*/calls.parquet"))
    return {
        "last_snapshot": last_ok.isoformat() if hasattr(last_ok, "isoformat") else last_ok,
        "days_recorded": recorded,
        "runs_last_7_days": runs,
        "captured_last_7_days": round(ok / runs, 4) if runs else None,
    }


def publish(data):
    path = f"{pub_root}/transit.json"
    body = json.dumps(data, indent=2, ensure_ascii=False, default=str)
    fs_pub.makedirs(pub_root, exist_ok=True)
    if fs_pub.protocol in ("file", ("file", "local")):
        # local disk: write next to it, then rename, so the page never reads half a file
        tmp = path + ".tmp"
        with fs_pub.open(tmp, "w") as f:
            f.write(body)
        fs_pub.mv(tmp, path)
    else:
        # a bucket: one PUT is already all or nothing
        with fs_pub.open(path, "w") as f:
            f.write(body)
    return path


def run():
    start = time.time()
    days = week()
    if len(days) < DAYS:
        print(f"{now().isoformat(timespec='seconds')} dashboard status=skipped only {len(days)} silver days", flush=True)
        return None
    prev_days = previous_week()
    con = connect(days, prev_days)
    data = {
        "generated": now().isoformat(timespec="seconds"),
        "week": {"from": days[0], "to": days[-1]},
        "previous_week": {"from": prev_days[0], "to": prev_days[-1]} if prev_days else None,
        "status": status(con, days),
        "worst_lines": worst_lines(con),
        "by_hour": by_hour(con),
        "not_measured": not_measured(con),
        "coverage": coverage(con, days),
        "rules": {"min_measured": MIN_MEASURED, "share_zero_max": SHARE_ZERO_MAX, "p90": "1 call in 10 is later than this"},
    }
    path = publish(data)
    print(f"{now().isoformat(timespec='seconds')} dashboard status=ok week={days[0]}..{days[-1]} lines={len(data['worst_lines'])} "
          f"not_measured={len(data['not_measured'])} to {path} total={time.time() - start:.1f}s", flush=True)
    return data


if __name__ == "__main__":
    run()
