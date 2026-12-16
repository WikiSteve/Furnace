"""Acceptance for provision(db). Synthetic in-memory or temporary SQLite only."""

import os
import sqlite3
import tempfile
import unittest
from binding_schema import provision

COLUMNS = (
    "attempt_id INTEGER PRIMARY KEY, call_id TEXT NOT NULL, "
    "generation INTEGER NOT NULL, model TEXT NOT NULL"
)
TABLE = "CREATE TABLE go_binding(%s)" % COLUMNS
INDEX = "CREATE INDEX binding_call ON go_binding(call_id)"
LEDGER = (
    "CREATE TABLE gateway_attempt(attempt_id INTEGER PRIMARY KEY,call_id TEXT NOT NULL)",
    "CREATE INDEX gateway_call ON gateway_attempt(call_id)",
    "INSERT INTO gateway_attempt VALUES(1,'a'),(2,'a'),(3,'b')",
)


def state(db):
    """Everything a caller could lose: schema text in every database, and rows."""
    out = []
    names = {tuple(r)[1] for r in db.execute("PRAGMA database_list").fetchall()} | {
        "temp"
    }
    for name in sorted(names):
        objects = [
            tuple(r)
            for r in db.execute(
                'SELECT type,name,tbl_name,sql FROM "%s".sqlite_master ORDER BY type,name'
                % name
            )
        ]
        out.append((name, objects))
        for kind, table, _, sql in objects:
            if kind == "table" and not sql.upper().startswith("CREATE VIRTUAL"):
                out.append(
                    (
                        name,
                        table,
                        [
                            tuple(r)
                            for r in db.execute(
                                'SELECT * FROM "%s"."%s"' % (name, table)
                            )
                        ],
                    )
                )
    return out


class Provision(unittest.TestCase):
    def build(self, *statements):
        db = sqlite3.connect(":memory:", isolation_level=None)
        self.addCleanup(db.close)
        for sql in LEDGER + statements:
            db.execute(sql)
        db.execute("BEGIN")
        db.execute("INSERT INTO gateway_attempt VALUES(50,'caller')")
        return db

    def assertProvisioned(self, db):
        info = [tuple(r)[1:6] for r in db.execute("PRAGMA main.table_info(go_binding)")]
        self.assertEqual(
            [(n.lower(), t.upper(), nn, d, pk) for n, t, nn, d, pk in info],
            [
                ("attempt_id", "INTEGER", 0, None, 1),
                ("call_id", "TEXT", 1, None, 0),
                ("generation", "INTEGER", 1, None, 0),
                ("model", "TEXT", 1, None, 0),
            ],
        )
        indexes = [
            tuple(r)[1:5] for r in db.execute("PRAGMA main.index_list(go_binding)")
        ]
        self.assertEqual(
            [(n.lower(), u, o, p) for n, u, o, p in indexes],
            [("binding_call", 0, "c", 0)],
        )
        keys = [tuple(r) for r in db.execute("PRAGMA main.index_xinfo(binding_call)")]
        self.assertEqual(
            [(k[1], k[3], k[4].upper()) for k in keys if k[5]], [(1, 0, "BINARY")]
        )

    def assertRefused(self, db):
        before, changes = state(db), db.total_changes
        with self.assertRaises(ValueError) as caught:
            provision(db)
        self.assertIsNone(caught.exception.__cause__)
        for word in ("go_binding", "binding_call", "marker", "CREATE"):
            self.assertNotIn(word, str(caught.exception))
        self.assertTrue(db.in_transaction, "caller transaction ended")
        self.assertEqual(state(db), before)
        self.assertEqual(db.total_changes, changes)
        db.execute("ROLLBACK")
        self.assertEqual(
            db.execute("SELECT count(*) FROM gateway_attempt").fetchone()[0], 3
        )

    def test_creates_both(self):
        db = self.build()
        before = state(db)
        self.assertIsNone(provision(db))
        self.assertTrue(db.in_transaction)
        self.assertProvisioned(db)
        self.assertEqual(db.execute("SELECT * FROM go_binding").fetchall(), [])
        db.execute("SAVEPOINT removed")
        db.execute("DROP TABLE go_binding")
        self.assertEqual(state(db), before)
        db.execute("ROLLBACK TO removed")
        db.execute("INSERT INTO go_binding VALUES(1,'a',1,'m'),(2,'a',1,'m')")
        for bad in (
            "(1,'z',1,'m')",
            "(9,NULL,1,'m')",
            "(9,'z',NULL,'m')",
            "(9,'z',1,NULL)",
        ):
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("INSERT INTO go_binding VALUES" + bad)

    def test_caller_owns_transaction(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "ledger.db")
            for ending, tables in (("ROLLBACK", 0), ("COMMIT", 1)):
                with self.subTest(ending=ending):
                    db = sqlite3.connect(path, isolation_level=None)
                    other = sqlite3.connect(path, isolation_level=None)
                    try:
                        db.execute("CREATE TABLE IF NOT EXISTS earlier(x)")
                        db.execute("BEGIN IMMEDIATE")
                        db.execute("INSERT INTO earlier VALUES(1)")
                        provision(db)
                        self.assertTrue(db.in_transaction)
                        seen = "SELECT (SELECT count(*) FROM sqlite_master WHERE name='go_binding'),(SELECT count(*) FROM earlier)"
                        self.assertEqual(other.execute(seen).fetchone(), (0, 0))
                        db.execute(ending)
                        self.assertEqual(
                            other.execute(seen).fetchone(), (tables, tables)
                        )
                    finally:
                        db.close()
                        other.close()

    def test_requires_transaction(self):
        db = self.build()
        db.execute("COMMIT")
        before, trace = state(db), []
        db.set_trace_callback(trace.append)
        with self.assertRaises(ValueError):
            provision(db)
        self.assertEqual(trace, [])
        db.set_trace_callback(None)
        self.assertEqual(state(db), before)
        self.assertFalse(db.in_transaction)

    def test_repeat_writes_nothing(self):
        db = self.build()
        provision(db)
        db.execute("INSERT INTO go_binding VALUES(1,'a',1,'m')")
        db.execute("COMMIT")
        version = db.execute("PRAGMA main.schema_version").fetchone()
        before, changes = state(db), db.total_changes
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        self.assertIsNone(provision(db))
        self.assertIsNone(provision(db))
        self.assertTrue(db.in_transaction)
        self.assertEqual(db.execute("PRAGMA query_only").fetchone(), (1,))
        self.assertEqual(db.execute("PRAGMA main.schema_version").fetchone(), version)
        self.assertEqual((state(db), db.total_changes), (before, changes))

    def test_populated_table_gets_index_only(self):
        db = self.build(
            TABLE,
            "INSERT INTO go_binding VALUES(1,'a',1,'m'),(2,'a',2,'n'),(-4,X'00FF','text','')",
        )
        rows = db.execute(
            "SELECT *,typeof(call_id),typeof(generation) FROM go_binding"
        ).fetchall()
        changes = db.total_changes
        provision(db)
        self.assertProvisioned(db)
        self.assertEqual(
            db.execute(
                "SELECT *,typeof(call_id),typeof(generation) FROM go_binding"
            ).fetchall(),
            rows,
        )
        self.assertEqual(db.total_changes, changes)
        db.execute("ROLLBACK")
        self.assertEqual(db.execute("PRAGMA index_list(go_binding)").fetchall(), [])
        self.assertEqual(db.execute("SELECT count(*) FROM go_binding").fetchone(), (3,))

    def test_compatible_spellings(self):
        tables = (
            TABLE,
            TABLE.lower(),
            TABLE.upper(),
            TABLE.replace(", ", ","),
            TABLE.replace(" ", "\n\t ").replace("(", " (\r\n").replace(")", "\f)"),
        )
        indexes = (
            None,
            INDEX,
            INDEX.upper(),
            INDEX.replace("call_id", "call_id COLLATE BINARY"),
            INDEX.replace("(", "\n( "),
        )
        for table in tables:
            for index in indexes:
                with self.subTest(table=table, index=index):
                    db = self.build(table, *([index] if index else []))
                    before = state(db)
                    provision(db)
                    self.assertProvisioned(db)
                    if index:
                        self.assertEqual(state(db), before)

    def test_incompatible_tables(self):
        def swap(old, new):
            assert old in TABLE
            return TABLE.replace(old, new, 1)

        cases = (
            swap("PRIMARY KEY", "PRIMARY KEY ON CONFLICT REPLACE"),
            swap("PRIMARY KEY", "PRIMARY KEY AUTOINCREMENT"),
            swap("PRIMARY KEY", "PRIMARY KEY DESC"),
            swap("attempt_id INTEGER", "attempt_id INT"),
            swap("call_id TEXT NOT NULL", "call_id TEXT"),
            swap("call_id TEXT NOT NULL", "call_id TEXTNOT NULL"),
            swap("call_id TEXT NOT NULL", "call_id TEXT NOT\u00a0NULL"),
            swap("call_id TEXT NOT NULL", "call_id TEXT NOT NULL ON CONFLICT IGNORE"),
            swap("call_id TEXT NOT NULL", "call_id TEXT NOT NULL COLLATE NOCASE"),
            swap("call_id TEXT NOT NULL", "call_id TEXT NOT NULL UNIQUE"),
            swap(
                "call_id TEXT NOT NULL",
                "call_id TEXT NOT NULL CHECK(call_id<>'marker')",
            ),
            swap(
                "call_id TEXT NOT NULL",
                "call_id TEXT NOT NULL REFERENCES gateway_attempt(call_id)",
            ),
            swap("call_id TEXT", "call_id VARCHAR"),
            swap("call_id", "call"),
            swap(
                "generation INTEGER NOT NULL", "generation INTEGER NOT NULL DEFAULT 4"
            ),
            swap(
                "generation INTEGER NOT NULL, model TEXT NOT NULL",
                "model TEXT NOT NULL, generation INTEGER NOT NULL",
            ),
            swap(", model TEXT NOT NULL", ""),
            swap("model TEXT NOT NULL", "model TEXT NOT NULL, marker TEXT"),
            swap("model TEXT NOT NULL", "model TEXT NOT NULL, marker AS (1)"),
            swap("model TEXT NOT NULL", "model TEXT NOT NULL /* marker */"),
            TABLE + " WITHOUT ROWID",
            TABLE + " STRICT",
            "CREATE VIEW go_binding AS SELECT 1 attempt_id,'a' call_id,1 generation,'m' model",
            "CREATE TABLE Go_Binding(marker)",
        )
        for table in cases:
            for index in ((), (INDEX,)):
                if index and ("call_id" not in table or "VIEW" in table):
                    continue
                with self.subTest(table=table, index=index):
                    self.assertRefused(self.build(table, *index))

    def test_incompatible_indexes(self):
        for index in (
            INDEX.replace("INDEX", "UNIQUE INDEX"),
            INDEX + " WHERE attempt_id>0",
            INDEX.replace("(call_id)", "(call_id,model)"),
            INDEX.replace("(call_id)", "(model)"),
            INDEX.replace("(call_id)", "(lower(call_id))"),
            INDEX.replace("(call_id)", "(call_id COLLATE NOCASE)"),
            INDEX.replace("(call_id)", "(call_id DESC)"),
            INDEX.replace("ON go_binding", "ON gateway_attempt"),
            "CREATE TABLE binding_call(marker)",
            "CREATE VIEW Binding_Call AS SELECT 1",
        ):
            with self.subTest(index=index):
                self.assertRefused(self.build(TABLE, index))
        for extra in (
            "CREATE INDEX marker ON go_binding(model)",
            "CREATE UNIQUE INDEX marker ON go_binding(call_id)",
        ):
            for statements in ((TABLE, extra), (TABLE, INDEX, extra)):
                with self.subTest(statements=statements):
                    self.assertRefused(self.build(*statements))
        with self.subTest("name taken while the table is missing"):
            self.assertRefused(
                self.build("CREATE INDEX binding_call ON gateway_attempt(attempt_id)")
            )

    def test_triggers_and_temp_shadows(self):
        trigger = (
            " AFTER INSERT ON main.go_binding BEGIN DELETE FROM gateway_attempt; END"
        )
        for statements in (
            (TABLE, INDEX, "CREATE TRIGGER marker" + trigger.replace("main.", "")),
            (
                TABLE,
                INDEX,
                "CREATE TRIGGER marker"
                + trigger.replace("main.go_binding", "GO_BINDING"),
            ),
            (TABLE, INDEX, "CREATE TEMP TRIGGER marker" + trigger),
            (TABLE, INDEX, TABLE.replace("TABLE", "TEMP TABLE")),
            (TABLE.replace("TABLE", "TEMP TABLE"),),
            (TABLE, INDEX, "CREATE TEMP TABLE GO_BINDING(marker)"),
            (
                TABLE,
                INDEX,
                "CREATE TEMP VIEW go_binding AS SELECT * FROM main.go_binding",
            ),
            ("CREATE TEMP TABLE binding_call(marker)",),
        ):
            with self.subTest(statements=statements):
                self.assertRefused(self.build(*statements))

    def test_unrelated_objects(self):
        db = self.build(
            "CREATE TABLE goXbinding(marker)",
            "CREATE INDEX bindingXcall ON goXbinding(marker)",
            "CREATE TABLE go_binding_old(marker)",
            "CREATE TEMP TABLE bindingXcall(marker)",
            "CREATE TRIGGER tidy AFTER DELETE ON gateway_attempt BEGIN SELECT 1; END",
            "ATTACH ':memory:' AS side",
            "CREATE TABLE side.go_binding(marker)",
            "CREATE INDEX side.binding_call ON go_binding(marker)",
            "INSERT INTO side.go_binding VALUES(7)",
        )
        side = [e for e in state(db) if e[0] == "side"]
        provision(db)
        self.assertProvisioned(db)
        self.assertEqual([e for e in state(db) if e[0] == "side"], side)

    def test_failure_is_undone(self):
        for denied in (sqlite3.SQLITE_CREATE_TABLE, sqlite3.SQLITE_CREATE_INDEX):
            with self.subTest(denied=denied):
                db = self.build()
                before = state(db)
                db.set_authorizer(
                    lambda action, *rest: (
                        sqlite3.SQLITE_DENY if action == denied else sqlite3.SQLITE_OK
                    )
                )
                with self.assertRaises(ValueError) as caught:
                    provision(db)
                db.set_authorizer(None)
                self.assertIsNone(caught.exception.__cause__)
                self.assertTrue(db.in_transaction)
                self.assertEqual(state(db), before)
                provision(db)
                self.assertProvisioned(db)

    def test_row_factory(self):
        for statements in ((), (TABLE,), (TABLE, INDEX)):
            with self.subTest(statements=statements):
                db = self.build(*statements)
                db.row_factory = sqlite3.Row
                provision(db)
                self.assertIs(db.row_factory, sqlite3.Row)
                self.assertProvisioned(db)
        db = self.build(TABLE.replace("model TEXT", "model BLOB"))
        db.row_factory = sqlite3.Row
        self.assertRefused(db)
