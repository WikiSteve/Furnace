import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from fixtures import tick
from operator_io import intake, save
from receiver import Receiver
from registry import Registry, make_event

DETAILS = dict(
    account="synthetic@example.invalid",
    login_method="email",
    plan="example-plan",
    quota="100 per day",
    pricing="included",
    expires_at=1900000000,
    notes="private observation",
)
KEY = b"synthetic-credential-value"


class Intake(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.db = Path(directory.name) / "registry"
        self.registry = Registry(self.db)
        self.vault = self.db.parent / "vault"

    def put(self, generation=1, details=DETAILS, key=KEY, lane="first"):
        return intake(self.registry, self.vault, "demo", lane, generation, ["wire"], key, details)

    def test_private_and_public(self):
        event = self.put()
        self.assertEqual(event, make_event("demo", "first", 1, "upsert", ["wire"]))
        self.assertEqual(self.registry.pending(), [event])
        self.assertEqual(
            Registry(self.db).private_account("demo", "first", 1),
            dict(DETAILS, secret_ref=event["event_id"]),
        )
        self.assertNotIn(KEY, self.db.read_bytes())
        self.assertEqual(self.db.stat().st_mode & 0o777, 0o600)
        self.assertEqual((self.vault / event["event_id"]).read_bytes(), KEY)

    def test_immutable_generation(self):
        self.assertEqual(self.put(), self.put())
        with self.assertRaises(ValueError):
            self.put(details=dict(DETAILS, notes="edit"))
        with self.assertRaises(ValueError):
            self.put(key=KEY + b"1")
        with self.assertRaises(ValueError):
            self.put(3)
        self.assertEqual(len(self.registry.pending()), 1)

    def test_rotation_revoke_retry(self):
        self.put()
        self.put(2, dict(DETAILS, plan="new"), KEY + b"2")
        for _ in range(2):
            save(self.registry, self.vault, "demo", "first", 3, [])
        self.assertEqual(
            self.registry.private_account("demo", "first", 3),
            dict(DETAILS, plan="new", secret_ref=None),
        )
        self.assertEqual(len(self.registry.pending()), 3)

    def test_no_downgrade(self):
        self.put()
        with self.assertRaises(ValueError):
            save(self.registry, self.vault, "demo", "first", 2, ["wire"], KEY)
        self.assertEqual(len(self.registry.pending()), 1)

    def test_no_partial_records(self):
        for details in [
            None,
            {},
            dict(DETAILS, notes=KEY.decode()),
            dict(DETAILS, extra=1),
            dict(DETAILS, expires_at=True),
            dict(DETAILS, account=""),
        ]:
            with self.assertRaises(ValueError):
                self.put(details=details)
        with self.assertRaises(ValueError):
            self.put(lane=KEY.decode())
        self.assertFalse(self.registry.pending())

    def test_rollback_and_orphan_recovery(self):
        with sqlite3.connect(self.db) as db:
            db.execute("""CREATE TRIGGER stop BEFORE INSERT ON account_notes
                BEGIN SELECT RAISE(ABORT,'fault'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.put()
        with sqlite3.connect(self.db) as db:
            for table in ["account_notes", "outbox", "inventory", "models"]:
                self.assertFalse(db.execute("SELECT * FROM " + table).fetchall())
            db.execute("DROP TRIGGER stop")
        with self.assertRaises(ValueError):
            self.put(key=KEY + b"2")
        self.assertEqual([self.put()], self.registry.pending())

    def test_lost_ack_order(self):
        e = self.put()
        self.put(2)
        independent = self.put(lane="other")
        target = Receiver(self.db.parent / "peer")

        def receive(row):
            return None if row == e else target.accept(row)

        report = tick(self.registry, target, receive)
        self.assertEqual(report["acked"], 1)
        self.assertEqual(report["alerts"][0]["reason"], "delivery_unconfirmed")
        rows = Registry(self.db).pending()
        self.assertEqual([r["generation"] for r in rows], [1, 2])
        self.assertNotIn(independent, rows)
        self.assertEqual(tick(self.registry, target, target.accept)["acked"], 2)

    def test_concurrent_writers(self):
        def submit(note):
            try:
                self.put(details=dict(DETAILS, notes=note))
                return True
            except ValueError:
                return False

        with ThreadPoolExecutor(4) as workers:
            self.assertEqual(sum(workers.map(submit, "abcd")), 1)
        self.assertEqual(len(self.registry.pending()), 1)

    def test_observation_preflight_and_replay(self):
        note = dict(
            provider="demo",
            model="wire",
            source="official_docs",
            source_url="https://example.org",
            observed_at=100,
            valid_until=200,
            status="discovered",
            note="historical",
        )

        def publish(notes):
            return intake(
                self.registry,
                self.vault,
                "demo",
                "first",
                1,
                ["wire"],
                KEY,
                DETAILS,
                observations=notes,
            )

        with self.assertRaises(ValueError):
            publish([dict(note, note=KEY.decode())])
        with self.assertRaises(ValueError):
            publish([dict(note, provider="different")])
        self.assertFalse(self.vault.exists())
        self.assertEqual(publish([note]), publish([note]))
        with self.assertRaises(ValueError):
            self.put()
        with self.assertRaises(ValueError):
            publish([dict(note, note="changed")])
        self.assertEqual(len(self.registry.pending()), 1)
