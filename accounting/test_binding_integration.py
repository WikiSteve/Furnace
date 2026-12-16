import sqlite3
import unittest
from tempfile import TemporaryDirectory
from pathlib import Path

from binding_schema import provision
from selection import record
from collisions import unique_calls


class Integration(unittest.TestCase):
    def test_durable_binding_and_outer_rollback(self):
        with TemporaryDirectory() as root:
            path = Path(root) / "fixture.db"
            db = sqlite3.connect(path)
            self.addCleanup(db.close)
            db.executescript("""
                CREATE TABLE attempt(id INTEGER PRIMARY KEY, route TEXT, outcome TEXT);
                CREATE TABLE gateway_attempt(attempt_id INTEGER PRIMARY KEY, call_id TEXT NOT NULL);
                CREATE INDEX gateway_call ON gateway_attempt(call_id);
                CREATE TABLE gateway_request(call_id TEXT PRIMARY KEY, request_link TEXT, status INTEGER);
                INSERT INTO attempt VALUES(8,'go','started');
                INSERT INTO gateway_attempt VALUES(8,'one');
            """)
            link = "a" * 64
            db.execute("INSERT INTO gateway_request VALUES('one',?,NULL)", (link,))
            db.commit()
            for commit in (False, True):
                db.execute("BEGIN IMMEDIATE")
                provision(db)
                record(db, 8, "one", "model", link, 2, 7)
                self.assertEqual(unique_calls(db, [8]), {8: "one"})
                if commit:
                    db.commit()
                else:
                    db.rollback()
                    self.assertIsNone(
                        db.execute(
                            "SELECT 1 FROM sqlite_master WHERE name='go_binding'"
                        ).fetchone()
                    )
            db.close()
            reopened = sqlite3.connect(path)
            self.addCleanup(reopened.close)
            reopened.execute("BEGIN IMMEDIATE")
            provision(reopened)
            self.assertEqual(reopened.total_changes, 0)
            self.assertEqual(unique_calls(reopened, [8]), {8: "one"})
            reopened.execute("INSERT INTO gateway_attempt VALUES(999,'one')")
            self.assertEqual(unique_calls(reopened, [8]), {8: None})
            reopened.rollback()

    def test_nonstandard_decoding_cannot_hide_a_temporary_table(self):
        for text, row in (
            (bytes, None),
            (str, lambda cursor, values: dict(enumerate(values))),
        ):
            with self.subTest(text=text, row=row):
                db = sqlite3.connect(":memory:")
                self.addCleanup(db.close)
                db.execute("CREATE TEMP TABLE go_binding(unrelated TEXT)")
                db.execute("BEGIN IMMEDIATE")
                db.text_factory = text
                db.row_factory = row
                with self.assertRaises(ValueError):
                    provision(db)
                self.assertTrue(db.in_transaction)
                self.assertIsNone(
                    db.execute("SELECT 1 FROM main.sqlite_master").fetchone()
                )
