"""Synthetic strict caller-owned SQLite writer checks."""

import sqlite3
import unittest

from selection import record

CALL = "call'42"
MODEL = "m'42"
LINK = "df" * 32
MAX = (1 << 63) - 1
ARGS = (11, CALL, MODEL, LINK, 3, 10)


class Capture(sqlite3.Connection):
    def execute(self, sql, parameters=()):
        self.last_sql = sql
        return super().execute(sql, parameters)


class Owner(unittest.TestCase):
    def setUp(self):
        db = self.db = sqlite3.connect(":memory:", factory=Capture)
        self.addCleanup(db.close)
        db.executescript("""
            CREATE TABLE attempt(id INTEGER PRIMARY KEY, route TEXT, outcome TEXT);
            CREATE TABLE gateway_attempt(attempt_id INTEGER PRIMARY KEY,call_id TEXT);
            CREATE TABLE gateway_request(call_id TEXT PRIMARY KEY,request_link TEXT,status INTEGER);
            CREATE TABLE go_binding(attempt_id INTEGER PRIMARY KEY,call_id TEXT NOT NULL,generation INTEGER NOT NULL,model TEXT NOT NULL);
            INSERT INTO attempt VALUES(11,'go','started'),(12,'go','started'),(13,'go','started');
        """)
        db.executemany(
            "INSERT INTO gateway_attempt VALUES (?,?)",
            [(11, CALL), (12, CALL), (13, "sibling")],
        )
        db.executemany(
            "INSERT INTO gateway_request VALUES (?,?,NULL)",
            [(CALL, LINK), ("sibling", "e" * 64)],
        )
        db.commit()
        db.execute("BEGIN IMMEDIATE")
        db.execute("INSERT INTO attempt VALUES(15,'control','pending')")

    def rows(self):
        return self.db.execute(
            "SELECT * FROM go_binding ORDER BY attempt_id"
        ).fetchall()

    def intact(self):
        self.assertTrue(self.db.in_transaction)
        self.assertEqual(
            self.db.execute("SELECT route FROM attempt WHERE id=15").fetchone(),
            ("control",),
        )

    def denied(self, *args):
        previous = self.rows()
        with self.assertRaises(ValueError) as failure:
            record(self.db, *args)
        self.intact()
        self.assertEqual(previous, self.rows())
        for text in [CALL, MODEL, LINK]:
            self.assertNotIn(text, str(failure.exception))

    def test_same_call_two_unique_attempts_and_outer_rollback(self):
        self.assertIsNone(record(self.db, *ARGS))
        self.db.execute("SAVEPOINT within")
        self.assertIsNone(record(self.db, 12, *ARGS[1:]))
        self.assertEqual(self.rows(), [(11, CALL, 3, MODEL), (12, CALL, 3, MODEL)])
        self.denied(11, CALL, "other", LINK, 4, 10)
        self.db.execute("ROLLBACK TO within")
        self.assertEqual(self.rows(), [(11, CALL, 3, MODEL)])
        self.db.rollback()
        self.assertEqual(self.rows(), [])
        self.assertIsNone(
            self.db.execute("SELECT id FROM attempt WHERE id=15").fetchone()
        )

    def test_no_cross_join(self):
        self.denied(11, "sibling", MODEL, "e" * 64, 3, 10)
        self.denied(11, CALL, MODEL, "e" * 64, 3, 10)
        self.denied(13, CALL, MODEL, LINK, 3, 10)
        self.db.execute(
            "UPDATE gateway_request SET status=200 WHERE call_id=?", (CALL,)
        )
        self.db.execute(
            "UPDATE gateway_request SET request_link=? WHERE call_id='sibling'", (LINK,)
        )
        self.denied(*ARGS)
        self.denied(11, "sibling", MODEL, LINK, 3, 10)

    def test_unclaimed_or_missing_owner(self):
        self.db.execute("DELETE FROM gateway_request WHERE call_id=?", (CALL,))
        self.denied(*ARGS)
        self.db.execute("UPDATE gateway_attempt SET call_id=NULL WHERE attempt_id=13")
        self.denied(13, "sibling", MODEL, "e" * 64, 3, 10)

    def test_route_outcome_and_link_must_be_exact(self):
        for statement in (
            "UPDATE attempt SET route='Go'",
            "UPDATE attempt SET outcome='Started'",
            "UPDATE attempt SET route='go '",
            "UPDATE attempt SET outcome=NULL",
            "UPDATE gateway_request SET request_link=upper(request_link)",
            "UPDATE gateway_request SET status=-1",
            "UPDATE gateway_attempt SET call_id=upper(call_id)",
        ):
            with self.subTest(statement=statement):
                self.db.execute("SAVEPOINT trial")
                self.db.execute(
                    statement
                    + (
                        " WHERE id=11"
                        if statement.startswith("UPDATE attempt ")
                        else ""
                    )
                )
                self.denied(*ARGS)
                self.db.execute("ROLLBACK TO trial")
                self.db.execute("RELEASE trial")

    def test_shape_boundaries(self):
        class IntegerSubclass(int):
            pass

        class S(str):
            pass

        for i, values in enumerate(
            [
                (True, IntegerSubclass(11), 11.0, 0, MAX + 1),
                (S(CALL), CALL + "\n", CALL + "\x00", "é"),
                (S(MODEL), MODEL + "\r", "a b", "\x7f", b"bytes"),
                (S(LINK), LINK.upper(), LINK + "\n", "f" * 63, "f" * 65),
                (IntegerSubclass(3), True, 1.0, MAX + 1, 0),
                (IntegerSubclass(1), False, 0.0, MAX + 1, -1, 11),
            ]
        ):
            for idx, value in enumerate(values):
                with self.subTest(field=i, case=idx):
                    args = list(ARGS)
                    args[i] = value
                    self.denied(*args)

    def test_max_integer_and_parameterization(self):
        self.db.execute("INSERT INTO attempt VALUES(?,'go','started')", (MAX,))
        self.db.execute("INSERT INTO gateway_attempt VALUES (?,?)", (MAX, CALL))
        calls = []
        self.db.set_trace_callback(calls.append)
        self.assertIsNone(record(self.db, MAX, CALL, MODEL, LINK, MAX, MAX - 1))
        self.db.set_trace_callback(None)
        self.assertEqual(len(calls), 1)
        self.assertRegex(self.db.last_sql.upper(), r"(?s)INSERT.*SELECT")
        for value in [
            CALL.replace("'", "''"),
            MODEL.replace("'", "''"),
            LINK,
            str(MAX),
        ]:
            self.assertNotIn(value, self.db.last_sql)
        self.assertEqual(self.rows(), [(MAX, CALL, MAX, MODEL)])
        self.intact()

    def test_outside_writer(self):
        self.db.rollback()
        with self.assertRaises(ValueError):
            record(self.db, *ARGS)
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(self.rows(), [])


class LedgerProjection(unittest.TestCase):
    """Relevant joined391 column constraints including nonunique link index."""

    def test_matching_link_cannot_authorize_wrong_call_or_started_sibling(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.executescript("""
            CREATE TABLE attempt(id INTEGER PRIMARY KEY,at INTEGER,route TEXT,outcome TEXT);
            CREATE TABLE gateway_attempt(attempt_id INTEGER PRIMARY KEY,call_id TEXT NOT NULL);
            CREATE TABLE gateway_request(call_id TEXT PRIMARY KEY NOT NULL, request_link TEXT NOT NULL,
               at INTEGER NOT NULL, eligible INTEGER NOT NULL, routes TEXT NOT NULL, status INTEGER);
            CREATE TABLE go_binding(attempt_id INTEGER PRIMARY KEY,call_id TEXT NOT NULL,
               generation INTEGER NOT NULL,model TEXT NOT NULL);
            CREATE INDEX gateway_link ON gateway_request(request_link);
            CREATE INDEX gateway_call ON gateway_attempt(call_id);
            INSERT INTO attempt VALUES(11,0,'go','started'),(12,0,'go','started'),(13,0,'go','complete');
            INSERT INTO gateway_attempt VALUES(11,'a'),(12,'a'),(13,'b');
        """)
        db.executemany(
            "INSERT INTO gateway_request VALUES (?,?,0,1,'go',NULL)",
            [("a", LINK), ("b", LINK)],
        )
        db.commit()
        db.execute("BEGIN IMMEDIATE")
        for attempt, call in ((11, "b"), (12, "b"), (13, "b"), (13, "a")):
            with self.assertRaises(ValueError):
                record(db, attempt, call, MODEL, LINK, 3, 10)
        self.assertIsNone(record(db, 11, "a", MODEL, LINK, 3, 10))
        self.assertEqual(
            db.execute("SELECT * FROM go_binding").fetchall(), [(11, "a", 3, MODEL)]
        )
        db.rollback()
        self.assertEqual(db.execute("SELECT * FROM go_binding").fetchall(), [])
