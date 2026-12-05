"""Tests for lines.py on fake downloads and fake gold. Run: python -m unittest -v tests/test_lines.py"""
import os, sys, tempfile, unittest, shutil
from pathlib import Path
from unittest import mock
import requests

tmp = tempfile.mkdtemp()
os.environ["BRONZE_ROOT"] = f"file://{tmp}/bronze"
os.environ["SILVER_ROOT"] = f"file://{tmp}/silver"
os.environ["GOLD_ROOT"] = f"file://{tmp}/gold"
os.environ["REF_LINES_URL"] = "https://example.invalid/referentiel-des-lignes.csv"
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import lines  # noqa: E402

HEADER = "id_line;name_line;shortname_line;transportmode;operatorname;colourweb_hexa;status\n"


def csv(n, extra=""):
    rows = "".join(f"C{i:05d};Ligne {i};{i};bus;Op;FFBE00;active\n" for i in range(n))
    return (HEADER + rows + extra).encode()


class Fake:
    def __init__(self, status=200, content=b""):
        self.status_code, self.content = status, content
        self.text = content.decode("utf-8", "replace")


class LinesTests(unittest.TestCase):
    def setUp(self):
        shutil.rmtree(tmp, ignore_errors=True)
        Path(tmp).mkdir()
        self.sleep = mock.patch.object(lines.time, "sleep", lambda s: None)
        self.sleep.start()

    def tearDown(self):
        self.sleep.stop()

    def run_with(self, *responses):
        with mock.patch.object(lines.requests, "get", side_effect=list(responses)):
            return lines.download()

    def test_ok_builds_line_ref(self):
        self.assertEqual(self.run_with(Fake(200, csv(1200, "C01389;Tram 1;T1;tram;RATP;0055C8;active\n"))), "ok")
        con = lines.connect()
        self.assertEqual(lines.build(con), "ok")
        row = con.sql(f"SELECT short_name, mode, colour FROM '{lines.lines_path()}' WHERE line_ref = 'STIF:Line::C01389:'").fetchall()
        self.assertEqual(row, [("T1", "tram", "0055C8")])

    def test_real_header_bom_and_capitals(self):
        # the real file: \ufeffID_Line;Name_Line;ShortName_Line;TransportMode;... (seen on the VM, Dec 5)
        real = "\ufeffID_Line;Name_Line;ShortName_Line;TransportMode;OperatorName;ColourWeb_hexa\n"
        body = (real + "".join(f"C{i:05d};Ligne {i};{i};bus;Op;FFBE00\n" for i in range(1200))).encode("utf-8")
        self.assertEqual(self.run_with(Fake(200, body)), "ok")
        con = lines.connect()
        self.assertEqual(lines.build(con), "ok")
        self.assertEqual(con.sql(f"SELECT short_name FROM '{lines.lines_path()}' WHERE line_ref = 'STIF:Line::C00007:'").fetchall(), [("7",)])

    def test_duplicate_line_kept_once(self):
        self.run_with(Fake(200, csv(1200, "C00001;Ligne 1 bis;1;bus;Op;FFBE00;future\n")))
        con = lines.connect()
        lines.build(con)
        self.assertEqual(con.sql(f"SELECT COUNT(*) FROM '{lines.lines_path()}' WHERE line_ref = 'STIF:Line::C00001:'").fetchall()[0][0], 1)

    def test_error_page_with_200_not_stored(self):
        self.assertEqual(self.run_with(Fake(200, b"<html>maintenance</html>")), "failed")
        self.assertEqual(list(Path(tmp).rglob("*.csv")), [])
        self.assertEqual(lines.build(lines.connect()), "skipped")

    def test_retry_after_drop(self):
        self.assertEqual(self.run_with(requests.exceptions.ConnectionError("drop"), Fake(200, csv(1200))), "ok")

    def test_404_not_retried(self):
        with mock.patch.object(lines.requests, "get", return_value=Fake(404, b"not found")) as get:
            self.assertEqual(lines.download(), "failed")
            self.assertEqual(get.call_count, 1)

    def test_renamed_column_fails_and_keeps_old(self):
        self.run_with(Fake(200, csv(1200)))
        lines.build(lines.connect())
        before = Path(lines.lines_path()).stat().st_mtime_ns
        self.run_with(Fake(200, csv(1200).replace(b"shortname_line", b"short_name_line")))
        self.assertEqual(lines.build(lines.connect()), "failed")
        self.assertEqual(Path(lines.lines_path()).stat().st_mtime_ns, before)

    def test_too_few_lines_keeps_old(self):
        self.run_with(Fake(200, csv(1200)))
        lines.build(lines.connect())
        self.run_with(Fake(200, csv(10)))
        self.assertEqual(lines.build(lines.connect()), "failed")

    def test_check_coverage(self):
        self.run_with(Fake(200, csv(1200)))
        con = lines.connect()
        lines.build(con)
        d = Path(tmp) / "gold" / "line_hour" / "date=2026-11-24"
        d.mkdir(parents=True)
        con.sql(f"""COPY (SELECT * FROM (VALUES ('STIF:Line::C00001:', 90), ('STIF:Line::C99999:', 10)) t(line_ref, calls))
                    TO '{d}/line_hour.parquet' (FORMAT parquet)""")
        self.assertAlmostEqual(lines.check(con), 0.9)


if __name__ == "__main__":
    unittest.main()
