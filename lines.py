"""
- line names: PRIM's LineRef is STIF:Line::CXXXXX: and CXXXXX is the line id in IDFM's Référentiel des lignes (PRIM docs, Dec 2026)
- so the names come from the Référentiel (one CSV, ~2,000 lines), not from GTFS (a big zip of timetables we don't need yet)
- once a day: download the CSV as received -> bronze/ref_lines/date={date}/{UTC}.csv + {UTC}.meta.json (same rules as the poller)
- then: last ok CSV -> silver/ref/lines.parquet (line_ref, short name, mode, colour, operator), replaced as a whole
- the join with gold happens when gold is read, so a renamed line never needs a rebuild
- usage: python lines.py          (download + build)
         python lines.py check    (how many gold calls get a name)
"""


from datetime import datetime
import time
from dotenv import load_dotenv
import os
import sys
import json
import random
from hashlib import sha256
import requests
import pytz
import fsspec
import duckdb


load_dotenv()

REF_LINES_URL = os.getenv("REF_LINES_URL", None)

BRONZE_ROOT = os.getenv("BRONZE_ROOT")
fs, root = fsspec.core.url_to_fs(BRONZE_ROOT)
SILVER_ROOT = os.getenv("SILVER_ROOT", BRONZE_ROOT.rstrip("/").rsplit("/", 1)[0] + "/silver")
fs_silver, silver_root = fsspec.core.url_to_fs(SILVER_ROOT)
GOLD_ROOT = os.getenv("GOLD_ROOT", BRONZE_ROOT.rstrip("/").rsplit("/", 1)[0] + "/gold")
fs_gold, gold_root = fsspec.core.url_to_fs(GOLD_ROOT)

# CSV column -> our column. if IDFM renames one, the build stops with the list of columns it found
COLUMNS = {
    "id_line": "line_id",
    "shortname_line": "short_name",
    "name_line": "name",
    "transportmode": "mode",
    "operatorname": "operator",
    "colourweb_hexa": "colour",
}

TIMEOUT = (10, 60)
MAX_ATTEMPTS = 3
BACKOFF = 10
MIN_LINES = 1000     # ~2,000 active lines: fewer means a broken or partial file, keep the old parquet


def now():
    return datetime.now(pytz.utc)


def lines_path():
    return f"{silver_root}/ref/lines.parquet"


def download():
    start = time.time()
    utc = now()
    zulu = utc.isoformat(timespec="seconds").replace("+00:00", "Z")
    zulu_sep_removed = "".join([i for i in zulu if i.isalnum()])
    bronze_dir = f"{root}/ref_lines/date={utc.date()}"
    fs.makedirs(bronze_dir, exist_ok=True)
    filename = f"{bronze_dir}/{zulu_sep_removed}.csv"

    r, body = None, None
    status, error_type, error_message, attempts = "failed", None, None, 0
    for attempt in range(1, MAX_ATTEMPTS + 1):
        if attempt > 1:
            time.sleep(BACKOFF * 2 ** (attempt - 2) + random.uniform(0, 2))
        attempts = attempt
        error_type, error_message, retry = None, None, False
        try:
            r = requests.get(REF_LINES_URL, timeout=TIMEOUT)   # small file: no streaming needed
            if r.status_code != 200:
                error_type, error_message = "HTTPStatus", f"status {r.status_code}: {r.text[:300]}"
                retry = r.status_code == 429 or 500 <= r.status_code <= 599
            elif b"id_line" not in r.content[:2000].lower():   # header is ID_Line;Name_Line;... with a BOM in front
                # an error page with status 200 must not be stored as data (lesson from the archive job)
                error_type, error_message = "NotTheCsv", r.content[:300].decode("utf-8", "replace")
            else:
                body = r.content
                with fs.transaction:
                    with fs.open(filename, "wb") as f:
                        f.write(body)
                status = "ok"
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout, requests.exceptions.ChunkedEncodingError) as e:
            error_type, error_message = type(e).__name__, str(e)[:500]
            retry = True
        if status == "ok" or not retry:
            break

    metadata = {
        "request_time": utc.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "status": status,
        "status_code": r.status_code if r is not None else None,
        "request_url": REF_LINES_URL,
        "sha256": sha256(body).hexdigest() if body else None,
        "size_in_bytes": len(body) if body else None,
        "error_type": error_type,
        "error_message": error_message,
        "attempts": attempts,
        "total_duration": time.time() - start,
    }
    with fs.transaction:
        with fs.open(f"{bronze_dir}/{zulu_sep_removed}.meta.json", "w") as md:
            print(json.dumps(metadata, indent=4), file=md)
    print(f"{zulu} lines download status={status} attempts={attempts} size={metadata['size_in_bytes']} error={error_type}", flush=True)
    return status


def latest_csv():
    # newest csv that has an ok meta.json next to it
    for csv in sorted(fs.glob(f"{root}/ref_lines/date=*/*.csv"), reverse=True):
        with fs.open(csv[:-4] + ".meta.json") as md:
            if json.load(md)["status"] == "ok":
                return csv
    return None


def build(con):
    csv = latest_csv()
    if csv is None:
        print(f"{now().isoformat(timespec='seconds')} lines build: no ok csv yet, skipped", flush=True)
        return "skipped"
    # all_varchar: ids like C01389 stay text, nothing guessed
    con.sql(f"CREATE OR REPLACE TABLE ref AS SELECT * FROM read_csv('{csv}', all_varchar=true, header=true, hive_partitioning=false)")
    # real header: \ufeffID_Line;Name_Line;ShortName_Line;... so compare names without the BOM and without capitals
    found = {c[0].lstrip("\ufeff").lower(): c[0] for c in con.sql("DESCRIBE ref").fetchall()}
    missing = [c for c in COLUMNS if c not in found]
    if missing:
        print(f"{now().isoformat(timespec='seconds')} lines build status=failed missing columns {missing}, found {list(found.values())}", flush=True)
        return "failed"
    picked = ", ".join(f'"{found[k]}" AS {v}' for k, v in COLUMNS.items())
    query = f"""
    SELECT 'STIF:Line::' || line_id || ':' AS line_ref, * FROM (SELECT {picked} FROM ref)
    -- the same line can be listed twice (active + soon active): one row per line, the first one
    QUALIFY row_number() OVER (PARTITION BY line_id ORDER BY line_id) = 1
    """
    rows = con.sql(f"SELECT COUNT(*) FROM ({query})").fetchall()[0][0]
    if rows < MIN_LINES:
        print(f"{now().isoformat(timespec='seconds')} lines build status=failed only {rows} lines, kept the old parquet", flush=True)
        return "failed"
    path = lines_path()
    fs_silver.makedirs(path.rsplit("/", 1)[0], exist_ok=True)
    tmp = path + ".tmp"
    con.sql(f"COPY ({query}) TO '{tmp}' (FORMAT parquet)")
    fs_silver.mv(tmp, path)
    print(f"{now().isoformat(timespec='seconds')} lines build status=ok lines={rows} from {csv.split('/')[-1]}", flush=True)
    return "ok"


def check(con):
    # share of gold calls whose line gets a name: should be ~100%, the rest is listed to look at
    gold_files = f"{gold_root}/line_hour/date=*/line_hour.parquet"
    con.sql(f"""CREATE OR REPLACE TABLE g AS SELECT line_ref, SUM(calls) AS calls
                FROM read_parquet('{gold_files}', hive_partitioning=false) GROUP BY line_ref""")
    con.sql(f"CREATE OR REPLACE TABLE l AS SELECT * FROM read_parquet('{lines_path()}')")
    total, named, lines, lines_named = con.sql("""
        SELECT SUM(calls), SUM(calls) FILTER (WHERE l.line_ref IS NOT NULL),
               COUNT(*), COUNT(*) FILTER (WHERE l.line_ref IS NOT NULL)
        FROM g LEFT JOIN l USING (line_ref)""").fetchall()[0]
    print(f"gold lines with a name: {lines_named} of {lines}, calls with a name: {named / total:.2%}")
    print(con.sql("""SELECT g.line_ref, g.calls FROM g ANTI JOIN l USING (line_ref) ORDER BY calls DESC LIMIT 10"""))
    return named / total


def connect():
    con = duckdb.connect()
    con.sql("SET threads = 2")
    return con


if __name__ == "__main__":
    if len(sys.argv) >= 2 and sys.argv[1] == "check":
        check(connect())
    else:
        download()
        build(connect())
