import io
import sqlite3
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import analyze


class AnalysisTest(unittest.TestCase):
    def test_period_only_limits_ranked_trips(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.execute("CREATE TABLE trusted (taxi_type TEXT, batch TEXT, pickup_datetime TEXT)")
        db.executemany("INSERT INTO trusted VALUES ('yellow', ?, ?)", [
            ("2024-01", "2023-12-31 23:59:59"),
            ("2024-01", "2024-01-01 00:00:00"),
            ("2024-06", "2024-06-30 23:59:59"),
            ("2024-06", "2024-07-01 00:00:00"),
            ("2024-07", "2024-06-30 12:00:00"),
        ])
        # SQLite compares ISO text and sums boolean expressions.
        sql = analyze.SQL.replace("TIMESTAMP '", "'").replace("count_if(", "sum(")
        self.assertEqual(db.execute(sql).fetchall(), [("yellow", 2, 4)])

    def test_old_marker_cannot_be_analyzed(self):
        bucket = MagicMock()
        bucket.Object.return_value.get.return_value = {
            "Body": io.BytesIO(b'{"rules_version":"1"}')}
        with self.assertRaisesRegex(SystemExit, "2024-01.*--force"):
            analyze.snapshots(bucket)
