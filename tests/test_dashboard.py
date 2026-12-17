"""Tests for dashboard.py on fake silver, gold, lines and meta.json. Run: python -m unittest -v tests/test_dashboard.py"""
import os, sys, tempfile, unittest, shutil, json
from datetime import datetime, timedelta, timezone
from pathlib import Path

tmp = tempfile.mkdtemp()
os.environ["BRONZE_ROOT"] = f"file://{tmp}/bronze"
os.environ["SILVER_ROOT"] = f"file://{tmp}/silver"
os.environ["GOLD_ROOT"] = f"file://{tmp}/gold"
os.environ["PUBLISH_ROOT"] = f"file://{tmp}/publish"
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import dashboard  # noqa: E402
import duckdb  # noqa: E402

DAYS = [f"2026-11-{d}" for d in range(30, 31)] + [f"2026-12-0{d}" for d in range(1, 7)]   # Nov 30 to Dec 6
PREV = [f"2026-11-{d}" for d in range(23, 30)]                                            # Nov 23 to 29: the comparison week
T9 = "STIF:Line::C02317:"


def silver_day(date, rows):
    # rows: (line_ref, category, delay_s)
    d = Path(tmp) / "silver" / "calls" / f"date={date}"
    d.mkdir(parents=True, exist_ok=True)
    # planned times spread over 08:00 and 17:00 UTC (09h and 18h in Paris): even rows morning, odd rows evening
    values = ", ".join(f"('{l}', '{c}', {'NULL' if s is None else s}, TIMESTAMPTZ '{date} {'08' if i % 2 == 0 else '17'}:30:00+00')"
                       for i, (l, c, s) in enumerate(rows))
    duckdb.sql(f"""COPY (SELECT *, NULL::TIMESTAMPTZ AS expected_departure, NULL::TIMESTAMPTZ AS expected_arrival
                   FROM (VALUES {values}) t(line_ref, category, delay_s, aimed_time)) TO '{d}/calls.parquet' (FORMAT parquet)""")


def build():
    shutil.rmtree(tmp, ignore_errors=True)
    for date in PREV:
        # same lines, L1 twice as late as in the week after: p90 should come out ~2x
        rows = [("STIF:Line::L1:", "measured", 120 * (i % 10)) for i in range(200)]
        rows += [("STIF:Line::L2:", "measured", 60 * (i % 3)) for i in range(200)]
        silver_day(date, rows)
    for date in DAYS:
        rows = [("STIF:Line::L1:", "measured", 60 * (i % 10)) for i in range(200)]        # 0..9 min, real
        rows += [("STIF:Line::L2:", "measured", 60 * (i % 3)) for i in range(200)]        # 0..2 min, real
        rows += [("STIF:Line::TER:", "measured", 0) for i in range(200)]                  # timetable as prediction
        rows += [("STIF:Line::TAD:", "measured", 3000) for i in range(200)]               # on demand
        rows += [(T9, "measured", 3300) for i in range(200)]                              # the 55 min tram
        rows += [("STIF:Line::SMALL:", "measured", 900) for i in range(10)]               # too few calls
        rows += [("STIF:Line::L1:", "cancelled", None) for i in range(20)]
        silver_day(date, rows)
        g = Path(tmp) / "gold" / "line_hour" / f"date={date}"
        g.mkdir(parents=True)
        duckdb.sql(f"COPY (SELECT 'STIF:Line::L1:' AS line_ref, 1000 AS calls, 400 AS measured) TO '{g}/line_hour.parquet' (FORMAT parquet)")
    ref = Path(tmp) / "silver" / "ref"
    ref.mkdir(parents=True)
    duckdb.sql(f"""COPY (SELECT * FROM (VALUES ('STIF:Line::L1:', 'bus', '45'), ('STIF:Line::L2:', 'bus', '183'),
                   ('STIF:Line::TER:', 'rail', 'TER Centre'), ('STIF:Line::TAD:', 'bus', 'TàD Eaubonne'), ('{T9}', 'tram', 'T9'))
                   t(line_ref, mode, name)) TO '{ref}/lines.parquet' (FORMAT parquet)""")
    now = datetime.now(timezone.utc)
    meta = Path(tmp) / "bronze" / "prim_global" / "date=2026-12-06" / "hour=08"
    meta.mkdir(parents=True)
    for i, st in enumerate(["ok", "ok", "ok", "failed"]):
        (meta / f"{i}.meta.json").write_text(json.dumps({"request_time": (now - timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M:%S.000Z"), "status": st, "attempts": 1}))
    # an old run, 10 days ago: must not count in the last 7 days
    (meta / "old.meta.json").write_text(json.dumps({"request_time": (now - timedelta(days=10)).strftime("%Y-%m-%dT%H:%M:%S.000Z"), "status": "failed", "attempts": 1}))


class DashboardTests(unittest.TestCase):
    def setUp(self):
        build()
        self.data = dashboard.run()

    def test_week_is_last_7_days(self):
        self.assertEqual(self.data["week"], {"from": "2026-11-30", "to": "2026-12-06"})
        self.assertEqual(self.data["previous_week"], {"from": "2026-11-23", "to": "2026-11-29"})

    def test_ranking_carries_last_week(self):
        l1 = self.data["worst_lines"][0]
        self.assertAlmostEqual(l1["prev_p90_min"], 16.2)                    # 0..18 min last week vs 0..9 this week
        self.assertEqual(l1["change_pct"], -50)                             # halved, the shape of the G and J week
        small = [l for l in self.data["worst_lines"] if l["name"] == "183"][0]
        self.assertEqual(small["change_pct"], 0)

    def test_ranking_keeps_only_real_lines(self):
        names = [l["name"] for l in self.data["worst_lines"]]
        self.assertEqual(names, ["45", "183"])                              # no TER, no TàD, no T9, not SMALL
        l1 = self.data["worst_lines"][0]
        self.assertEqual(l1["measured"], 1400)                              # cancelled calls not counted
        self.assertAlmostEqual(l1["p90_min"], 8.1)                           # quantile_cont over 0..9 min

    def test_not_measured_has_reasons(self):
        reasons = {l["name"]: l["reason"] for l in self.data["not_measured"]}
        self.assertIn("rarely", reasons["TER Centre"])        
        self.assertIn("on demand", reasons["TàD Eaubonne"])
        self.assertIn("headway", reasons["T9"])
        self.assertNotIn("45", reasons)

    def test_status_and_coverage(self):
        self.assertEqual(self.data["status"]["runs_last_7_days"], 4)
        self.assertEqual(self.data["status"]["captured_last_7_days"], 0.75)
        self.assertEqual(self.data["coverage"]["measured_share"], 0.4)
        self.assertEqual(self.data["coverage"]["gold_days"], 7)

    def test_file_written_whole(self):
        path = Path(tmp) / "publish" / "transit.json"
        self.assertEqual(json.loads(path.read_text())["week"]["to"], "2026-12-06")
        self.assertFalse((Path(tmp) / "publish" / "transit.json.tmp").exists())

    def test_by_hour_network_and_riders(self):
        hours = {h["hour"]: h for h in self.data["by_hour"]}
        self.assertEqual(sorted(hours), [9, 18])                             # Paris time: UTC+1 in December
        h = hours[18]
        self.assertEqual(h["lines"], 3)                                     # 45, 183 and SMALL (35 calls at 18h >= 20): no T9, TER, TàD
        self.assertEqual(h["measured"], 1435)                               # 700 + 700 + SMALL's 35: riders view counts every good line
        self.assertLess(h["network_p90_min"], 10)                           # T9's 55 min is not in it
        self.assertTrue(h["few_calls"])                                     # 1,435 < 20,000

    def test_skips_when_less_than_7_days(self):
        for date in (PREV + DAYS)[:-5]:                                     # leave 5 days of silver
            shutil.rmtree(Path(tmp) / "silver" / "calls" / f"date={date}")
        self.assertIsNone(dashboard.run())

    def test_no_comparison_before_2_weeks(self):
        for date in PREV:
            shutil.rmtree(Path(tmp) / "silver" / "calls" / f"date={date}")
        data = dashboard.run()
        self.assertIsNone(data["previous_week"])
        self.assertIsNone(data["worst_lines"][0]["prev_p90_min"])


if __name__ == "__main__":
    unittest.main()
