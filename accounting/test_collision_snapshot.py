import unittest
import sqlite3
from collisions import unique_calls

DDL = """
CREATE TABLE gateway_attempt(attempt_id INTEGER PRIMARY KEY,call_id TEXT NOT NULL);
CREATE INDEX gateway_call ON gateway_attempt(call_id);
CREATE TABLE go_binding(attempt_id INTEGER PRIMARY KEY,call_id TEXT NOT NULL,generation INTEGER NOT NULL DEFAULT 4,model TEXT NOT NULL DEFAULT 'synthetic');
BEGIN;
"""


class Independent(unittest.TestCase):
    def setUp(self):
        self.d = d = sqlite3.connect(":memory:")
        self.addCleanup(d.close)
        d.executescript(DDL)
        for table in ("gateway_attempt", "go_binding"):
            d.executemany(
                f"INSERT INTO {table}(attempt_id,call_id) VALUES(?,?)",
                [
                    (1, "a"),
                    (2, "A"),
                    (3, "x'"),
                    (4, "!~"),
                    (5, "a\0x"),
                    (6, "\x7f"),
                    (7, b"a"),
                    (8, b"\xff"),
                    (2**63 - 1, "last"),
                ],
            )

    def test_unrelated_corruption(self):
        for table in ("gateway_attempt", "go_binding"):
            self.d.execute(
                f"INSERT INTO {table}(attempt_id,call_id) VALUES(9,cast(X'FF' AS text))"
            )
        self.assertEqual(unique_calls(self.d, [9, 1]), {9: None, 1: "a"})

    def test_sibling_anywhere(self):
        self.d.execute("INSERT INTO gateway_attempt VALUES(-1,'a')")
        self.d.execute("INSERT INTO go_binding VALUES(999,'A',0,'retired')")
        self.assertEqual(unique_calls(self.d, [1, 2, 3]), {1: None, 2: None, 3: "x'"})

    def test_boundaries(self):
        self.d.execute("PRAGMA query_only=ON")
        ids = [2**63 - 1, *range(127, 0, -1)]
        self.d.row_factory = sqlite3.Row
        trace = []
        self.d.set_trace_callback(trace.append)
        before = self.d.total_changes
        got = unique_calls(self.d, iter(ids))
        self.assertEqual(len(trace), 1)
        self.assertEqual(self.d.total_changes, before)
        self.assertTrue(self.d.in_transaction)
        valid = {1: "a", 2: "A", 3: "x'", 4: "!~", 2**63 - 1: "last"}
        self.assertEqual(list(got.items()), [(i, valid.get(i)) for i in ids])

    def test_collision_is_not_finality(self):
        self.assertEqual(unique_calls(self.d, [2]), {2: "A"})
        self.d.execute("SAVEPOINT retry")
        self.d.execute("INSERT INTO gateway_attempt VALUES(1000000,'A')")
        self.assertEqual(unique_calls(self.d, [2]), {2: None})
        self.d.execute("ROLLBACK TO retry")
        self.assertEqual(unique_calls(self.d, [2]), {2: "A"})

    def test_validate_first(self):
        class Integer(int):
            pass

        trace = []
        self.d.set_trace_callback(trace.append)
        for ids in (
            [Integer(1)],
            iter([*range(1, 128), 1]),
            iter([1, "private-marker"]),
            [[]],
            {7: 8},
        ):
            with self.assertRaises(ValueError) as err:
                unique_calls(self.d, ids)
            self.assertNotIn("private-marker", str(err.exception))
        self.assertEqual(trace, [])

    def test_driver_refusal(self):
        self.d.set_authorizer(lambda *args: sqlite3.SQLITE_DENY)
        with self.assertRaises(ValueError):
            unique_calls(self.d, [1])
        self.assertTrue(self.d.in_transaction)

    def test_two_connections_one_snapshot(self):
        import tempfile

        with tempfile.TemporaryDirectory() as td:
            source = td + "/calls.db"
            writer = sqlite3.connect(source)
            reader = sqlite3.connect(source)
            try:
                self.assertEqual(
                    writer.execute("PRAGMA journal_mode=WAL").fetchone(), ("wal",)
                )
                writer.executescript(
                    DDL
                    + """
                    INSERT INTO gateway_attempt VALUES(1,'late');
                    INSERT INTO go_binding(attempt_id,call_id) VALUES(1,'late');
                    COMMIT;
                    """
                )
                reader.execute("BEGIN")
                self.assertEqual(unique_calls(reader, [1]), {1: "late"})
                writer.execute("INSERT INTO gateway_attempt VALUES(999,'late')")
                writer.commit()
                self.assertEqual(unique_calls(reader, [1]), {1: "late"})
                reader.rollback()
                reader.execute("BEGIN")
                self.assertEqual(unique_calls(reader, [1]), {1: None})
            finally:
                writer.close()
                reader.close()
