#!/usr/bin/env python3
"""
Unit tests for get_latest_actual_csv_data — the timestamp-aware row selector that
prevents a partial-day power CSV (with future intervals zero-padded) from
clobbering the live poller's MQTT value with a future 0W reading.

Run:  python -m unittest test_mqtt_latest_actual -v
"""
import os
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path

from mqtt_publisher import get_latest_actual_csv_data, get_latest_csv_data


def _write_csv(rows, header="timestamp,solar_power,battery_power,grid_power,load_power"):
    fd, path = tempfile.mkstemp(suffix=".csv")
    with os.fdopen(fd, "w") as f:
        f.write(header + "\n")
        for r in rows:
            f.write(r + "\n")
    return Path(path)


class LatestActualTest(unittest.TestCase):
    def test_skips_future_zero_padding(self):
        """The key bug: a partial day padded with future 0W rows."""
        now = datetime.now()
        today = now.strftime("%Y-%m-%d")
        # A real current reading 10 min ago, then future zero-padded intervals.
        cur = (now - timedelta(minutes=10)).strftime(f"{today} %H:%M:00")
        fut1 = (now + timedelta(minutes=30)).strftime(f"{today} %H:%M:00")
        fut2 = (now + timedelta(hours=3)).strftime(f"{today} %H:%M:00")
        path = _write_csv([
            f"{today} 00:00:00,0,0,0,0",
            f"{cur},10746,0,-9781,965",      # the real current value
            f"{fut1},0,0,0,0",                # future padding
            f"{fut2},0,0,0,0",                # future padding (would be picked naively)
        ])
        try:
            chosen = get_latest_actual_csv_data(path)
            self.assertEqual(chosen["solar_power"], "10746",
                             "must pick the last row at-or-before now, not future 0")
            # Prove the OLD behavior was wrong (grabs the future zero).
            naive = get_latest_csv_data(path)
            self.assertEqual(naive["solar_power"], "0")
        finally:
            os.unlink(path)

    def test_all_past_returns_last(self):
        """A fully-complete (past) day returns its final row."""
        path = _write_csv([
            "2020-01-01 22:00:00,500,0,0,500",
            "2020-01-01 23:55:00,250,0,0,250",
        ])
        try:
            chosen = get_latest_actual_csv_data(path)
            self.assertEqual(chosen["solar_power"], "250")
        finally:
            os.unlink(path)

    def test_unparseable_timestamps_fall_back_to_last(self):
        """If no timestamp parses, degrade to last row (old behavior)."""
        path = _write_csv([
            "garbage,1,2,3,4",
            "alsobad,5,6,7,8",
        ])
        try:
            chosen = get_latest_actual_csv_data(path)
            self.assertEqual(chosen["solar_power"], "5")
        finally:
            os.unlink(path)

    def test_iso_timestamp_format(self):
        """Handles ISO 'T' separator too."""
        now = datetime.now()
        today = now.strftime("%Y-%m-%d")
        cur = (now - timedelta(minutes=5)).strftime(f"{today}T%H:%M:00")
        fut = (now + timedelta(hours=1)).strftime(f"{today}T%H:%M:00")
        path = _write_csv([f"{cur},777,0,0,0", f"{fut},0,0,0,0"])
        try:
            chosen = get_latest_actual_csv_data(path)
            self.assertEqual(chosen["solar_power"], "777")
        finally:
            os.unlink(path)

    def test_missing_file_returns_none(self):
        self.assertIsNone(get_latest_actual_csv_data(Path("/no/such/file.csv")))


if __name__ == "__main__":
    unittest.main(verbosity=2)
