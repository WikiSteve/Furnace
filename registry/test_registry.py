import hashlib
import json
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

from registry import Registry, make_event, slug, validate_event


class RegistryTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "registry.db"
        self.r = Registry(self.path)
        self.rows = [
            {
                "provider": "Test Name",
                "lane": lane,
                "models": [{"id": "org/name", "pricing": {"input": "0"}}],
            }
            for lane in ("Main", "Second")
        ]

    def query(self, sql):
        with closing(sqlite3.connect(self.path)) as db, db:
            return db.execute(sql).fetchall()

    def test_offline_import(self):
        self.rows.append({"provider": "Other", "lane": "No Models"})
        for _ in range(2):
            self.assertEqual(self.r.import_matrix(self.rows), {"lanes": 3, "models": 2})
        self.assertEqual(slug("Test Name"), "test-name")
        self.assertEqual(self.r.pending(), [])
        self.assertIsNone(self.r.latest("test-name", "main"))
        self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(self.query("SELECT DISTINCT status FROM inventory"), [("unqualified",)])
        self.assertEqual(
            [json.loads(r[0]) for r in self.query("SELECT snapshot FROM catalog ORDER BY rowid")],
            self.rows,
        )

    def test_import_collision_rolls_back(self):
        self.rows.append(dict(self.rows[0], lane="main"))
        with self.assertRaises(ValueError):
            self.r.import_matrix(self.rows)
        self.assertEqual(self.query("SELECT * FROM inventory"), [])

    def test_rotation_retry_revoke_and_restart(self):
        first = self.r.enqueue("test-name", "main", 1, "upsert", ["z", "a", "z"])
        other = self.r.enqueue("test-name", "second", 1, "upsert", [])
        rotated = self.r.enqueue("test-name", "main", 2, "upsert", ["a", "z"])
        revoked = self.r.enqueue("test-name", "main", 3, "revoke", [])
        self.r = Registry(self.path)
        self.assertEqual(self.r.pending(), [first, other, rotated, revoked])
        for _ in range(2):
            self.r.ack(first["event_id"])
        self.assertEqual(first, self.r.enqueue("test-name", "main", 1, "upsert", ["a", "z"]))
        self.assertEqual(self.r.pending(), [other, rotated, revoked])
        self.r.import_matrix(self.rows)
        self.assertEqual(self.r.latest("test-name", "main"), revoked)
        self.assertEqual(self.query("SELECT * FROM models"), [])
        self.assertEqual(
            self.query("SELECT status FROM inventory WHERE lane='main'"), [("revoked",)]
        )
        self.r.ack(revoked["event_id"])
        self.assertEqual(self.r.latest("test-name", "main"), revoked)
        with self.assertRaises(ValueError):
            self.r.ack("0" * 64)

    def test_invalid(self):
        for value in (
            "../x",
            "sk-test",
            "a//b",
            "a/../b",
            "tmp/a",
            "/tmp/a",
            "x@example.org",
            "a b",
            "https://domain",
            5,
            "",
        ):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.r.enqueue("p", "l", 1, "upsert", [value])
        for generation in (True, 1.0, 0, -5, 2, 2**64):
            with self.assertRaises(ValueError):
                self.r.enqueue("p", "l", generation, "upsert", [])
        for args in (
            ("p", "l", 1, "revoke", ["a"]),
            ("p", "l", 1, "approve", []),
            ("meta", "l", 1, "upsert", []),
            ("p", "A", 1, "upsert", []),
        ):
            with self.assertRaises(ValueError):
                self.r.enqueue(*args)
        self.assertEqual(self.r.pending(), [])

    def test_digest(self):
        event = make_event("p", "l", 1, "upsert", ["z", "a", "a"])
        payload = b'{"action":"upsert","generation":1,"lane":"l","models":["a","z"],"provider":"p"}'
        self.assertEqual(event["event_id"], hashlib.sha256(payload).hexdigest())
        self.assertEqual(validate_event(event), event)
        for update in ({"generation": 2}, {"extra": 0}, {"models": ["z", "a"]}):
            with self.assertRaises(ValueError):
                validate_event(dict(event, **update))

    def test_concurrent_conflicts(self):
        def submit(model):
            try:
                return self.r.enqueue("p", "l", 1, "upsert", [model])
            except ValueError:
                return None

        with ThreadPoolExecutor(4) as pool:
            results = list(pool.map(submit, ["a", "b"] * 4))
        self.assertEqual(results.count(None), 4)
        self.assertEqual(len(self.r.pending()), 1)
        self.assertEqual(
            self.query("SELECT model FROM models")[0][0], self.r.pending()[0]["models"][0]
        )

    def test_outbox_failure_rolls_back_rotation(self):
        old = self.r.enqueue("p", "l", 1, "upsert", ["a"])
        self.query("""CREATE TRIGGER interrupt BEFORE INSERT ON outbox
                   BEGIN SELECT RAISE(ABORT, 'test failure'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.r.enqueue("p", "l", 2, "revoke", [])
        self.assertEqual(Registry(self.path).pending(), [old])
        self.assertEqual(self.query("SELECT model FROM models"), [("a",)])
        self.assertEqual(self.query("SELECT generation FROM inventory"), [(1,)])


if __name__ == "__main__":
    unittest.main()
