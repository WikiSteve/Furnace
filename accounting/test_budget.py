"""Work budget for unique_calls when call_id is indexed in both tables.

SQLite's progress handler counts virtual machine steps, so this does not depend
on machine speed. With the indexes, finding siblings must not scan a whole table
or every row sharing a call. Without them, results must stay correct.
Call equality is exact binary text equality in every case.
"""

import sqlite3
import unittest
from collisions import unique_calls

ROWS = 20000
STEP = 100
BUDGET = 60000
TABLES = ("gateway_attempt", "go_binding")


def build(rows, indexed=TABLES, collate=""):
    db = sqlite3.connect(":memory:")
    for table in TABLES:
        db.execute(
            "CREATE TABLE %s(attempt_id INTEGER PRIMARY KEY,call_id TEXT NOT NULL %s)"
            % (table, collate)
        )
        db.executemany("INSERT INTO %s VALUES(?,?)" % table, rows)
    for table in indexed:
        db.execute("CREATE INDEX %s_call ON %s(call_id)" % (table, table))
    db.commit()
    db.execute("BEGIN")
    return db


class Budget(unittest.TestCase):
    def build(self, *args, **kwargs):
        db = build(*args, **kwargs)
        self.addCleanup(db.close)
        return db

    def within(self, db, ids):
        used = [0]

        def tick():
            used[0] += STEP
            return used[0] > BUDGET

        db.set_progress_handler(tick, STEP)
        try:
            got = unique_calls(db, ids)
        except ValueError:
            got = None
        finally:
            db.set_progress_handler(None, 0)
        if used[0] > BUDGET:
            self.fail(
                "more than %d SQLite steps for %d requested rows" % (BUDGET, len(ids))
            )
        self.assertIsNotNone(got, "unexpected ValueError")
        return got

    def test_indexed_page(self):
        db = self.build([(i, "id%08x" % i) for i in range(1, ROWS + 1)])
        ids = list(range(ROWS - 127, ROWS + 1))
        self.assertEqual(self.within(db, ids), {i: "id%08x" % i for i in ids})

    def test_indexed_siblings(self):
        db = self.build([(i, "id%08x" % i) for i in range(1, ROWS + 1)])
        db.execute("INSERT INTO gateway_attempt VALUES(900001,'id00000001')")
        db.execute("INSERT INTO go_binding VALUES(900002,'id00000002')")
        want = {i: "id%08x" % i for i in range(1, 129)}
        want.update({1: None, 2: None})
        self.assertEqual(self.within(db, list(range(1, 129))), want)

    def test_indexed_shared_call(self):
        db = self.build([(i, "shared") for i in range(1, ROWS + 1)])
        ids = list(range(1, 129))
        self.assertEqual(self.within(db, ids), dict.fromkeys(ids))

    def test_any_index_state(self):
        rows = [(1, "a"), (2, "A"), (3, "b"), (4, "b"), (5, "c")]
        for indexed in ((), TABLES[:1], TABLES[1:], TABLES):
            with self.subTest(indexed=indexed):
                db = self.build(rows, indexed)
                db.execute("INSERT INTO gateway_attempt VALUES(90,'c')")
                self.assertEqual(
                    unique_calls(db, [5, 4, 3, 2, 1, 6]),
                    {5: None, 4: None, 3: None, 2: "A", 1: "a", 6: None},
                )

    def test_binary_equality(self):
        rows = [(1, "a"), (2, "A"), (3, "a "), (4, "a\0x"), (5, "a\0y"), (6, b"a")]
        want = {1: "a", 2: "A", 3: None, 4: None, 5: None, 6: None}
        for collate in ("", "COLLATE NOCASE", "COLLATE RTRIM"):
            for indexed in ((), TABLES):
                with self.subTest(collate=collate, indexed=indexed):
                    db = self.build(rows, indexed, collate)
                    self.assertEqual(unique_calls(db, list(want)), want)
                    db.execute("UPDATE go_binding SET call_id='A' WHERE attempt_id=1")
                    self.assertEqual(unique_calls(db, [1]), {1: None})

    def test_malformed_text(self):
        for indexed in ((), TABLES):
            with self.subTest(indexed=indexed):
                db = self.build([(1, "a"), (2, "b")], indexed)
                for table in TABLES:
                    for i, raw in ((7, "FF"), (8, "FF"), (9, "61FF"), (10, "C0AF")):
                        db.execute(
                            "INSERT INTO %s VALUES(%d,CAST(X'%s' AS TEXT))"
                            % (table, i, raw)
                        )
                self.assertEqual(
                    unique_calls(db, [9, 1, 7, 10, 8, 2]),
                    {9: None, 1: "a", 7: None, 10: None, 8: None, 2: "b"},
                )
