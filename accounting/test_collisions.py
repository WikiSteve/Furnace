import sqlite3
import unittest
from collisions import unique_calls


class Checks(unittest.TestCase):
    def setUp(self):
        self.db = d = sqlite3.connect(":memory:")
        self.addCleanup(d.close)
        d.executescript("""
        CREATE TABLE gateway_attempt(attempt_id INTEGER PRIMARY KEY,call_id TEXT NOT NULL);
        CREATE TABLE go_binding(attempt_id INTEGER PRIMARY KEY,call_id TEXT NOT NULL);
        INSERT INTO gateway_attempt VALUES(1,'a'),(2,'A'),(3,'miss'),(4,'other'),(5,'q''x');
        INSERT INTO go_binding SELECT * FROM gateway_attempt WHERE attempt_id<>3;
        UPDATE go_binding SET call_id='Other' WHERE attempt_id=4;
        BEGIN;
        """)

    def test_order(self):
        ids = [5, 2, 1, 3, 4, 99]
        trace = []
        self.db.set_trace_callback(trace.append)
        got = unique_calls(self.db, iter(ids))
        self.assertEqual(list(got), ids)
        self.assertEqual(list(got.values()), ["q'x", "A", "a", None, None, None])
        self.assertEqual(len(trace), 1)
        self.assertTrue(self.db.in_transaction)

    def test_split(self):
        self.db.execute("insert into go_binding values(9999,'a')")
        self.db.execute("insert into gateway_attempt values(9876,'A')")
        self.assertEqual(unique_calls(self.db, [1, 2, 5]), {1: None, 2: None, 5: "q'x"})

    def test_bad_text(self):
        for i, x in enumerate(("", "x y", "é", "a\n", b"foo"), 10):
            for table in ("go_binding", "gateway_attempt"):
                self.db.execute("insert into " + table + " values(?,?)", (i, x))
            self.assertEqual(unique_calls(self.db, [1, i]), {1: "a", i: None})

    def test_input(self):
        trace = []
        self.db.set_trace_callback(trace.append)
        for ids in (
            [1, 1],
            [True],
            [1.0],
            [0],
            [-1],
            [1 << 63],
            None,
            "",
            b"",
            bytearray(),
            {},
            range(1, 130),
        ):
            self.assertRaises(ValueError, unique_calls, self.db, ids)
        self.assertEqual(unique_calls(self.db, []), {})
        self.assertFalse(trace)

    def test_bounds(self):
        self.assertEqual(len(unique_calls(self.db, range(1, 129))), 128)
        self.assertEqual(unique_calls(self.db, [(1 << 63) - 1]), {(1 << 63) - 1: None})

    def test_transaction(self):
        self.db.rollback()
        self.assertRaises(ValueError, unique_calls, self.db, [1])
        self.db.execute("BEGIN")
        self.db.execute("DROP TABLE go_binding")
        self.assertRaises(ValueError, unique_calls, self.db, [1])
        self.assertTrue(self.db.in_transaction)
