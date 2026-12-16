from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from fixtures import tick
from operator_io import deliver, receive, save
from receiver import Receiver
from registry import Registry


class Operator(TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.local = Registry(self.root / "local.db")
        self.remote = Receiver(self.root / "remote.db")
        self.vault = self.root / "local"
        self.store = self.root / "remote"
        self.fake = b"FAKE-fixture-value-only"

    def send(self, event):
        def exchange(frame):
            return receive(
                BytesIO(frame), self.remote, self.store, crypt=lambda mode, name, data: data[::-1]
            )

        return deliver(event, self.vault, exchange)

    def register(self, generation, key):
        return save(self.local, self.vault, "tokenharbor", "first", generation, [], key)

    def test_disconnect_after_commit(self):
        e = self.register(1, self.fake)

        def lost(event):
            self.send(event)
            raise TimeoutError

        self.assertEqual(
            tick(self.local, self.remote, lost)["alerts"][0]["reason"], "delivery_unconfirmed"
        )
        self.assertEqual(self.remote.latest("tokenharbor", "first"), e)
        self.assertEqual(tick(Registry(self.root / "local.db"), self.remote, self.send)["acked"], 1)
        self.assertEqual(len(list(self.store.glob("*.cred"))), 1)
        for path in self.root.glob("*.db*"):
            self.assertNotIn(self.fake, path.read_bytes())

    def test_generation_and_revoke(self):
        self.register(1, self.fake)
        with self.assertRaises(ValueError):
            self.register(1, b"different")
        self.register(2, b"different")
        self.register(3, None)
        self.assertEqual(tick(self.local, self.remote, self.send)["acked"], 3)
        self.assertEqual(list(self.remote.unresolved()), [])

    def test_missing_credential(self):
        e = self.register(1, self.fake)
        (self.vault / e["event_id"]).unlink()
        self.assertEqual(
            tick(self.local, self.remote, self.send)["alerts"][0]["reason"], "delivery_unconfirmed"
        )
        self.assertIsNone(self.remote.latest("tokenharbor", "first"))

    def test_invalid_value(self):
        for key in (b"", b"a\nb", b"x" * 16385):
            with self.assertRaises(ValueError):
                self.register(1, key)
        self.assertFalse(self.local.pending())
