import sqlite3
import unittest
from selection import record

args = (8, "c'1", "m'2", "d" * 64, 2, 7)


class Checks(unittest.TestCase):
    def setUp(self):
        self.db = db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.executescript("""
        CREATE TABLE attempt(id INTEGER PRIMARY KEY, route TEXT, outcome TEXT);
        CREATE TABLE gateway_attempt(attempt_id INTEGER PRIMARY KEY,call_id TEXT);
        CREATE TABLE gateway_request(call_id TEXT PRIMARY KEY,request_link TEXT,status INTEGER);
        CREATE TABLE go_binding(attempt_id INTEGER PRIMARY KEY,call_id TEXT NOT NULL,generation INTEGER NOT NULL,model TEXT NOT NULL);
        INSERT INTO attempt VALUES(8,'go','started');
        """)
        db.execute("INSERT INTO gateway_attempt VALUES(?,?)", args[:2])
        db.execute("INSERT INTO gateway_request VALUES(?,?,NULL)", (args[1], args[3]))
        db.commit()
        db.execute("BEGIN IMMEDIATE")

    def rows(self):
        return self.db.execute("select * from go_binding").fetchall()

    def test_write(self):
        trace = []
        self.db.set_trace_callback(trace.append)
        self.assertIsNone(record(self.db, *args))
        self.assertEqual(len(trace), 1)
        self.assertEqual(self.rows(), [(8, "c'1", 2, "m'2")])
        self.db.rollback()
        self.assertFalse(self.rows())

    def test_repeat(self):
        record(self.db, *args)
        self.assertRaises(
            ValueError, record, self.db, 8, args[1], "other", args[3], 3, 7
        )
        self.assertEqual(self.rows(), [(8, "c'1", 2, "m'2")])

    def test_missing_transaction(self):
        self.db.rollback()
        self.assertRaises(ValueError, record, self.db, *args)
        self.assertFalse(self.rows())

    def test_shape(self):
        for i, v in [
            (0, True),
            (0, 9),
            (1, "other"),
            (1, ""),
            (2, "x y"),
            (2, "\n"),
            (2, "é"),
            (2, None),
            (3, "c" * 64),
            (3, "G" * 64),
            (3, "d" * 63),
            (4, False),
            (4, 0),
            (4, 1 << 63),
            (5, True),
            (5, -1),
            (5, 8),
        ]:
            data = list(args)
            data[i] = v
            self.assertRaises(ValueError, record, self.db, *data)
            self.assertFalse(self.rows())

    def test_stale(self):
        for sql in [
            "UPDATE attempt SET route='other'",
            "UPDATE attempt SET outcome='completed'",
            "DELETE FROM gateway_attempt",
            "UPDATE gateway_request SET status=0",
            "UPDATE gateway_request SET request_link=NULL",
        ]:
            self.db.execute("SAVEPOINT trial")
            self.db.execute(sql)
            self.assertRaises(ValueError, record, self.db, *args)
            self.assertFalse(self.rows())
            self.db.execute("ROLLBACK TO trial")

    def test_preexisting_binding_survives_replace_default(self):
        self.db.execute("DROP TABLE go_binding")
        self.db.execute(
            "CREATE TABLE go_binding(attempt_id INTEGER PRIMARY KEY ON CONFLICT REPLACE,"
            "call_id TEXT NOT NULL,generation INTEGER NOT NULL,model TEXT NOT NULL)"
        )
        record(self.db, *args)
        first = self.rows()
        with self.assertRaises(ValueError):
            record(self.db, 8, args[1], "different", args[3], 3, 7)
        self.assertEqual(self.rows(), first)
