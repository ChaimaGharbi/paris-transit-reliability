"""Tests for gold.py on fake silver files. Run: python -m unittest -v tests/test_gold.py"""
import os, sys, tempfile, unittest, shutil
from pathlib import Path

tmp = tempfile.mkdtemp()
os.environ["BRONZE_ROOT"] = f"file://{tmp}/bronze"
os.environ["SILVER_ROOT"] = f"file://{tmp}/silver"
os.environ["GOLD_ROOT"] = f"file://{tmp}/gold"
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import gold  # noqa: E402
import duckdb  # noqa: E402

SILVER = Path(tmp) / "silver" / "calls"


def silver_day(date, rows):
    # rows: (line, aimed_time UTC or None, expected_departure UTC, category, delay_s)
    d = SILVER / f"date={date}"
    d.mkdir(parents=True, exist_ok=True)
    values = ", ".join(
        f"('{l}', {f'TIMESTAMPTZ {a!r}' if a else 'NULL'}, TIMESTAMPTZ '{e}', NULL::TIMESTAMPTZ, '{c}', {'NULL' if s is None else s})"
        for l, a, e, c, s in rows)
    con = duckdb.connect()
    con.sql("SET TimeZone = 'UTC'")
    con.sql(f"""COPY (SELECT * FROM (VALUES {values}) t(line_ref, aimed_time, expected_departure, expected_arrival, category, delay_s))
                TO '{d}/calls.parquet' (FORMAT parquet)""")


def build():
    shutil.rmtree(Path(tmp) / "silver", ignore_errors=True)
    shutil.rmtree(Path(tmp) / "gold", ignore_errors=True)
    # Nov 23 UTC: 23:30 UTC is 00:30 Paris on Nov 24
    silver_day("2026-11-23", [("L1", "2026-11-23 23:30:00+00", "2026-11-23 23:31:00+00", "measured", 60),
                              ("L1", "2026-11-23 12:00:00+00", "2026-11-23 12:00:00+00", "measured", 0)])   # Paris Nov 23, not 24
    # Nov 24 UTC: 25 measured at 08:xx UTC (09h Paris), 1 cancelled, 1 without aimed time
    rows = [("L1", f"2026-11-24 08:{i:02d}:00+00", f"2026-11-24 08:{i:02d}:00+00", "measured", i * 10) for i in range(25)]
    rows += [("L1", "2026-11-24 08:30:00+00", "2026-11-24 08:30:00+00", "cancelled", None),
             ("L2", None, "2026-11-24 08:40:00+00", "no_aimed", None),
             ("L1", "2026-11-24 23:30:00+00", "2026-11-24 23:30:00+00", "measured", 5)]   # 00:30 Paris on Nov 25
    silver_day("2026-11-24", rows)


class GoldTests(unittest.TestCase):
    def setUp(self):
        build()
        self.con = duckdb.connect()

    def rows(self, date):
        return {(r[0], r[1]): r for r in self.con.sql(
            f"SELECT hour, line_ref, calls, measured, cancelled, cancel_rate, median_delay_s, p90_delay_s FROM read_parquet('{gold.gold_path(date)}')").fetchall()}

    def test_only_complete_paris_days(self):
        results = gold.run()
        self.assertEqual(results, ["ok"])                     # Nov 24 only: Nov 23 has no day before
        self.assertFalse(Path(gold.gold_path("2026-11-23")).exists())
        self.assertEqual(gold.run(), [])                      # second run: nothing left

    def test_paris_hour_and_date(self):
        gold.run()
        r = self.rows("2026-11-24")
        self.assertIn((0, "L1"), r)                           # 23:30 UTC Nov 23 -> 00h Paris Nov 24
        self.assertEqual(r[(0, "L1")][2], 1)                  # and the 23:30 UTC Nov 24 call is not in it (Paris Nov 25)
        self.assertIn((9, "L1"), r)                           # 08:xx UTC -> 09h Paris
        self.assertNotIn((13, "L1"), r)                       # 12:00 UTC Nov 23 is Paris Nov 23

    def test_counts_and_percentiles(self):
        gold.run()
        r = self.rows("2026-11-24")
        hour, line, calls, measured, cancelled, rate, median, p90 = r[(9, "L1")]
        self.assertEqual((calls, measured, cancelled), (26, 25, 1))
        self.assertAlmostEqual(rate, 1 / 26)
        self.assertEqual(median, 120)                          # delays 0, 10, ..., 240
        self.assertEqual(p90, 216)
        self.assertIn((9, "L2"), r)                            # no aimed time: hour from the expected time

    def test_under_20_measured_is_null(self):
        gold.run()
        r = self.rows("2026-11-24")
        self.assertEqual(r[(0, "L1")][6:8], (None, None))     # 1 measured call

    def test_day_without_day_before_is_skipped(self):
        self.assertEqual(gold.gold_day(self.con, "2026-11-23"), "skipped")

    def test_date_only_in_folder(self):
        gold.run()
        cols = [c[0] for c in self.con.sql(f"DESCRIBE SELECT * FROM read_parquet('{gold.gold_path('2026-11-24')}', hive_partitioning=false)").fetchall()]
        self.assertNotIn("date", cols)                       # duckdb adds it back from the folder name when reading with hive_partitioning


if __name__ == "__main__":
    unittest.main()
