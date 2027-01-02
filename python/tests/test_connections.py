"""`ostro.connection` against what Airflow's own code answered (`oracle/connections.py`)."""

import json
import unittest
from pathlib import Path

from ostro.connections import Connection, parse

RECORDED = json.loads((Path(__file__).parent / "fixtures" / "connections.json").read_text())


class Connections(unittest.TestCase):
    def test_every_text_is_read_as_airflow_reads_it(self):
        rows = RECORDED["rows"]
        self.assertGreater(len(rows), 70)
        for row in rows:
            with self.subTest(row["text"]):
                if row["connection"] is None:
                    self.assertRaises(ValueError, parse, row["text"])
                else:
                    self.assertEqual(vars(parse(row["text"])), row["connection"])

    def test_what_is_wrong_with_a_text_is_said_without_it(self):
        for text in (
            "x://ann:made-up@host:made-up",
            "x://made-up://made-up://made-up",
            '{"made-up": 1}',
            '{"password": "made-up",}',
            '{"port": "made-up"}',
            '{"port": 1e400, "password": "made-up"}',
            '{"uri": ["made-up"]}',
            '{"uri": "x://h", "login": "made-up"}',
            '{"conn_type": ["made-up"]}',
            '{"extra":' * 100_000,
            # The agent could not read these, and so not hide the password by itself.
            '{"password": "made-up", "extra": {"a": NaN}}',
            '{"password": "made-up", "extra": {"a": 1e400}}',
            '{"password": "made-up", "extra": {"a": 1%s}}' % ("0" * 400),
            '{"password": "made-up", "host": "\\ud800"}',
            '{"password": "made-up", "extra": {"a": %s}}' % ("[" * 126 + "]" * 126),
            '{"password": ["made-up"]}',
            '{"password": 1e16, "login": "made-up"}',
            '{"password": 123456789012345678901, "login": "made-up"}',
            '{"password": true, "login": "made-up"}',
        ):
            with self.subTest(text[:60]):
                with self.assertRaises(ValueError) as caught:
                    parse(text)
                self.assertNotIn("made-up", str(caught.exception))
                # Nor in the traceback, which would show the error that it came from.
                shown = caught.exception
                self.assertTrue(shown.__context__ is None or shown.__suppress_context__)

    def test_its_text_has_neither_the_password_nor_extra(self):
        found = parse("postgres://ann:made-up@db.example.com:5432/x?key=made-up")
        self.assertIsInstance(found, Connection)
        for shown in (repr(found), str(found), f"{[found]}"):
            self.assertIn("login='ann'", shown)
            self.assertIn("db.example.com", shown)
            self.assertNotIn("made-up", shown)


if __name__ == "__main__":
    unittest.main()
