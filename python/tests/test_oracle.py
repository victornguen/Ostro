"""The rows that `oracle.cron` records, which need no Airflow run."""

import json
import unittest
from datetime import UTC, datetime

from oracle.cron import CronCase, to_ms


class FixtureRows(unittest.TestCase):
    """The Rust tests read these rows by position, so the field order is a contract."""

    def test_cron_row_is_a_flat_json_array(self):
        row = CronCase("* * * * *", "UTC", 1000, [2000, 3000], 500)
        self.assertEqual(json.dumps(row), '["* * * * *", "UTC", 1000, [2000, 3000], 500]')

    def test_milliseconds_since_the_epoch(self):
        self.assertEqual(to_ms(datetime(1970, 1, 1, 0, 0, 1, 500000, tzinfo=UTC)), 1500)


if __name__ == "__main__":
    unittest.main()
