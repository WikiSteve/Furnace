import sqlite3
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

from fixtures import tick
from operator_io import intake
from receiver import Receiver
from registry import Registry, canonical
from research_notes import discover, history, validate_batch
from test_intake import DETAILS, KEY


class Notes(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.r = Registry(self.root / "reg")
        self.n = dict(
            provider="example",
            model="model-a",
            source="official_docs",
            source_url="https://example.org/models",
            observed_at=100,
            valid_until=150,
            status="trial",
            note="Public trial only",
        )

    def save(self, notes, lane="lane", generation=1):
        return intake(
            self.r,
            self.root / "vault",
            "example",
            lane,
            generation,
            ["model-a"],
            KEY,
            DETAILS,
            observations=notes,
        )

    def test_discovered_not_routable(self):
        self.assertEqual(history(self.r, "example"), [])
        discover(self.r, [self.n])
        self.assertEqual(self.r.pending(), [])
        with closing(self.r._connect()) as db:
            for table in ("inventory", "models", "outbox", "account_notes"):
                self.assertEqual(db.execute("SELECT count(*) FROM " + table).fetchone(), (0,))

    def test_expiry(self):
        discover(self.r, [self.n])
        self.assertEqual(history(self.r, "example", at=99), [])
        for at, fresh in [(100, True), (149, True), (150, False), (200, False)]:
            (row,) = history(self.r, "example", at=at)
            self.assertIs(row["fresh"], fresh)
            self.assertTrue(row["advisory_only"])

    def test_provider_and_model(self):
        discover(self.r, [self.n, dict(self.n, model=None), dict(self.n, model="model-b")])
        self.assertEqual(
            {v["observation"]["model"] for v in history(self.r, "example", model="model-a")},
            {"model-a", None},
        )

    def test_conflicts_preserved(self):
        notes = [self.n, dict(self.n, status="withdrawn")]
        ids = discover(self.r, notes)
        self.assertEqual(ids, discover(self.r, notes[::-1]))
        self.assertEqual(len(history(self.r, "example")), 2)

    def test_event_isolation(self):
        e = self.save([self.n])
        self.assertEqual(self.r.pending(), [e])
        self.assertEqual(set(e), {"provider", "lane", "action", "generation", "event_id", "models"})
        target = Receiver(self.root / "remote")

        def lost(payload):
            target.accept(payload)
            raise TimeoutError

        self.assertEqual(tick(self.r, target, lost)["alerts"][0]["reason"], "delivery_unconfirmed")
        self.assertEqual(tick(Registry(self.root / "reg"), target, target.accept)["acked"], 1)
        self.assertEqual(target.latest("example", "lane"), e)
        self.assertNotIn(b"Public trial only", (self.root / "remote").read_bytes())
        self.assertEqual(target.candidates("lead", "public", True, int(time.time())), [])

    def test_secret_preflight(self):
        with self.assertRaises(ValueError):
            self.save([dict(self.n, note=KEY.decode())])
        self.assertFalse((self.root / "vault").exists())

    def test_wrong_scope(self):
        for k in ("provider", "model"):
            with self.assertRaises(ValueError):
                self.save([dict(self.n, **{k: "another"})])
        self.assertEqual(self.r.pending(), [])

    def test_bad_rows(self):
        for change in [
            dict(source_url=u)
            for u in (
                "file:///etc/hosts",
                "http://example.org",
                "https://user@example.org",
                "https://example.org?a=1",
                "https://localhost",
                "https://10.0.0.1",
                "https://x.local/abc",
                "https://example.org/../x",
            )
        ] + [
            dict(note="x@y.example"),
            dict(note="sk-test"),
            dict(observed_at=True),
            dict(valid_until=100),
            dict(observed_at=int(time.time()) + 1000, valid_until=int(time.time()) + 1100),
            dict(status="approved"),
            dict(price=0),
            dict(source="unknown"),
        ]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                validate_batch([dict(self.n, **change)])

    def test_rotation_and_retry(self):
        e = self.save([self.n])
        self.assertEqual(self.save([self.n]), e)
        for v in [None, [], [dict(self.n, note="changed")]]:
            with self.assertRaises(ValueError):
                self.save(v)
        self.save([self.n], generation=2)
        self.save([self.n], lane="second")
        with closing(self.r._connect()) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM research_link").fetchone(), (3,))
            self.assertEqual(
                db.execute("SELECT count(*) FROM research_observation").fetchone(), (1,)
            )

    def test_rollback(self):
        discover(self.r, [])
        with closing(self.r._connect()) as db, db:
            db.execute(
                "CREATE TRIGGER refuse BEFORE INSERT ON research_link BEGIN SELECT RAISE(ABORT,'simulated'); END"
            )
        with self.assertRaises(sqlite3.IntegrityError):
            self.save([self.n])
        self.assertEqual(history(self.r, "example"), [])
        self.assertIsNone(self.r.latest("example", "lane"))
        self.assertIsNone(self.r.private_account("example", "lane", 1))
        with closing(self.r._connect()) as db, db:
            db.execute("DROP TRIGGER refuse")
        self.save([self.n])
        self.assertEqual(len(self.r.pending()), 1)

    def test_concurrent(self):
        with ThreadPoolExecutor(4) as ex:
            values = list(ex.map(lambda _: discover(self.r, [self.n]), range(8)))
        self.assertTrue(all(x == values[0] for x in values))
        self.assertEqual(len(history(self.r, "example")), 1)

    def test_corrupt(self):
        discover(self.r, [self.n])
        with closing(self.r._connect()) as db, db:
            db.execute(
                "UPDATE research_observation SET record=?",
                (canonical(dict(self.n, status="trial", note="tampered")),),
            )
        with self.assertRaises(ValueError):
            history(self.r, "example")

    def test_public_samples(self):
        samples = [dict(self.n, model=f"model-{i}") for i in range(5)]
        self.assertEqual(len(discover(self.r, samples)), 5)
        self.assertEqual(self.r.pending(), [])
