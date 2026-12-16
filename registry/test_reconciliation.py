"""No live transport, secrets, account details or external credentials."""

import json
import unittest
from contextlib import closing
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

import operator_io
import receiver
import reconciliation as sync
import registry


class Repair(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.peer = receiver.Receiver(self.root / "peer")
        self.source = registry.Registry(self.root / "source")
        self.sent = []
        self.now = 500
        self.good = True
        self.key = ("tokenharbor", "first")
        self.event = self.append(1)

    def append(self, n, action="upsert", lane="first"):
        return self.source.enqueue(
            "tokenharbor", lane, n, action, [] if action == "revoke" else ["model"]
        )

    def probe(self, packet):
        return sync.exchange(
            self.peer, packet, credential_ready=lambda e: self.good, clock=lambda: self.now
        )

    def send(self, e):
        self.sent.append(e["event_id"])
        return self.peer.accept(e)

    def tick(self, probe=None, send=None):
        return sync.reconcile(
            self.source, probe or self.probe, send or self.send, clock=lambda: self.now
        )

    def reason(self, report):
        self.assertTrue(report["alerts"])
        return report["alerts"][0]["reason"]

    def test_missing_network_exceptions_sanitized(self):
        def offline(_):
            raise OSError("private value")

        output = self.tick(probe=offline)
        self.assertEqual(self.reason(output), "peer_unavailable")
        self.assertNotIn("private value", json.dumps(output))
        self.assertEqual(self.sent, [])
        self.assertEqual(self.tick()["converged"], 1)

    def test_ack_loss_and_restart_operator_io(self):
        src = self.root / "local"
        store = self.root / "remote"
        registry2 = registry.Registry(self.root / "src2")
        self.source = registry2
        event = operator_io.save(self.source, src, *self.key, 1, ["model"], b"synthetic")

        def deliver(e):
            def transfer(frame):
                return operator_io.receive(
                    BytesIO(frame), self.peer, store, lambda op, name, data: data[::-1]
                )

            return operator_io.deliver(e, src, transfer)

        def fail(e):
            deliver(e)
            raise TimeoutError

        self.assertEqual(self.reason(self.tick(send=fail)), "delivery_unconfirmed")
        self.peer = receiver.Receiver(self.root / "peer")
        self.source = registry.Registry(self.root / "src2")
        self.assertEqual(self.tick(send=deliver)["acked"], 1)
        self.assertEqual(list(self.peer.active()), [event])
        self.assertEqual(self.tick(send=deliver)["acked"], 0)
        self.assertEqual(len(list(store.glob("*.cred"))), 1)

    def test_unconfirmed_head_held_until_exact_receipt(self):
        self.assertEqual(
            self.reason(self.tick(send=lambda e: (self.send(e), "bad")[1])), "delivery_unconfirmed"
        )

        def conflict(e):
            self.assertFalse(list(self.peer.active()))
            raise ValueError

        self.assertEqual(self.reason(self.tick(send=conflict)), "delivery_unconfirmed")
        self.assertFalse(list(self.peer.active()))
        self.assertEqual(self.tick()["converged"], 1)
        self.assertEqual(list(self.peer.active()), [self.event])

    def test_confirmation_lost_before_remote(self):
        def probe(packet):
            if not self.source.pending():
                raise TimeoutError
            return self.probe(packet)

        report = self.tick(probe=probe)
        self.assertEqual(report["acked"], 1)
        self.assertEqual(report["converged"], 0)
        self.assertFalse(list(self.peer.active()))
        self.assertEqual(self.tick()["converged"], 1)
        self.assertEqual(len(self.sent), 1)

    def test_false_receipt(self):
        self.assertEqual(
            self.reason(self.tick(send=lambda e: e["event_id"])), "delivery_unconfirmed"
        )
        self.assertEqual(self.source.pending(), [self.event])
        self.assertEqual(self.tick()["acked"], 1)

    def test_duplicate_acknowledged(self):
        self.assertEqual(self.tick()["acked"], 1)
        self.assertEqual(self.tick()["acked"], 0)
        self.assertEqual(self.sent, [self.event["event_id"]])

    def test_stale_and_ahead(self):
        self.tick()
        cached = self.probe(sync.challenge(sync.source(self.source), lambda: 500))
        self.assertEqual(self.reason(self.tick(probe=lambda p: cached)), "stale_reply")
        for patch, reason in [
            ({"at": 439}, "stale_reply"),
            ({"at": 561}, "stale_reply"),
            ({"version": True}, "version_skew"),
            ({"version": 2}, "version_skew"),
            ({"unexpected": 1}, "peer_invalid"),
        ]:
            self.assertEqual(
                self.reason(self.tick(probe=lambda p: dict(self.probe(p), **patch))), reason
            )

    def test_missing_acknowledged(self):
        self.tick()
        with closing(self.peer.connect()) as db, db:
            db.execute("DELETE FROM registrations")
        self.assertEqual(self.reason(self.tick()), "acked_missing")
        self.assertEqual(self.sent, [self.event["event_id"]])

    def test_peer_ahead_and_revocation(self):
        self.tick()
        revoke = self.append(2, "revoke")
        self.tick()
        self.source = registry.Registry(self.root / "older")
        self.append(1)
        self.assertEqual(self.reason(self.tick()), "peer_ahead")
        self.assertEqual(self.peer.latest(*self.key), revoke)
        self.assertEqual(list(self.peer.active()), [])

    def test_conflicting_history_even_with_same_latest(self):
        self.tick()
        self.append(2)
        self.tick()
        other = registry.make_event(*self.key, 1, "upsert", ["wrong"])
        with closing(self.peer.connect()) as db, db:
            db.execute(
                "UPDATE registrations SET event_id=?,payload=? WHERE generation=1",
                (other["event_id"], receiver.canonical(other)),
            )
        self.assertEqual(self.reason(self.tick()), "prefix_conflict")
        self.assertEqual(list(self.peer.active()), [])

    def test_no_intermediate_resurrection(self):
        self.tick()
        self.append(2)
        self.append(3, "revoke")

        def stop_at_two(event):
            result = self.send(event)
            self.assertEqual(list(self.peer.active()), [])
            if event["generation"] == 2:
                raise TimeoutError
            return result

        self.assertEqual(self.reason(self.tick(send=stop_at_two)), "delivery_unconfirmed")
        self.peer = receiver.Receiver(self.root / "peer")
        self.assertEqual(list(self.peer.active()), [])
        self.assertEqual(self.tick()["revoked"], 1)
        self.assertEqual(self.peer.accept(self.event), self.event["event_id"])
        self.assertEqual(list(self.peer.active()), [])
        with self.assertRaises(ValueError):
            self.peer.accept(registry.make_event(*self.key, 4, "upsert", ["model"]))

    def test_monotonic_with_same_generation_conflict(self):
        self.tick()
        old = self.source
        self.source = registry.Registry(self.root / "fork")
        self.source.enqueue(*self.key, 1, "upsert", ["new"])
        self.assertEqual(self.reason(self.tick()), "prefix_conflict")
        self.assertEqual(list(self.peer.active()), [])
        self.source = old
        self.assertEqual(self.tick()["converged"], 1)

    def test_readiness_is_explicit(self):
        self.good = 1
        self.assertEqual(self.reason(self.tick()), "credential_unverified")
        self.assertEqual(list(self.peer.active()), [])
        self.good = True
        self.assertEqual(self.tick()["acked"], 1)
        self.good = False
        self.assertEqual(self.reason(self.tick()), "credential_unverified")
        self.assertEqual(list(self.peer.active()), [])
        self.append(2, "revoke")
        self.assertEqual(self.tick()["revoked"], 1)

    def test_stale_source_during_send(self):
        def changed(e):
            result = self.send(e)
            self.append(2, "revoke")
            return result

        self.assertEqual(self.reason(self.tick(send=changed)), "source_changed")
        self.assertEqual(list(self.peer.active()), [])
        self.assertEqual(self.tick()["revoked"], 1)

    def test_other_lane_continues(self):
        self.append(1, lane="second")

        def unstable(e):
            if e["lane"] == "first":
                raise TimeoutError
            return self.send(e)

        report = self.tick(send=unstable)
        self.assertEqual(report["acked"], 1)
        self.assertEqual(report["converged"], 1)
        self.assertEqual(self.reason(report), "delivery_unconfirmed")

    def test_corruption_local(self):
        with self.source._write() as db:
            db.execute("DELETE FROM outbox")
        self.assertEqual(self.reason(self.tick()), "source_invalid")
        self.assertFalse(self.sent)

    def check_damage(self, sql, expected):
        self.append(2)
        independent = self.append(1, lane="second")
        self.assertEqual(self.tick()["acked"], 3)
        before = list(self.sent)
        with closing(self.peer.connect()) as db, db:
            db.execute(sql)
        self.assertEqual(list(self.peer.active()), [independent])
        self.assertTrue(sync.watch(self.peer, clock=lambda: self.now))
        self.assertEqual(self.reason(self.tick()), expected)
        self.assertEqual(self.sent, before)
        reopened = receiver.Receiver(self.root / "peer")
        self.assertEqual(list(reopened.active()), [independent])
        alerts = sync.watch(reopened, clock=lambda: self.now)
        self.assertIn("head_pending", {a["reason"] for a in alerts})
        with closing(reopened.connect()) as db:
            self.assertEqual(
                db.execute("SELECT lane,verified FROM sync_target ORDER BY lane").fetchall(),
                [("first", 0), ("second", 1)],
            )

    def test_missing_prefix(self):
        self.check_damage(
            "DELETE FROM registrations WHERE lane='first' AND generation=1", "peer_invalid"
        )

    def test_invalid_prefix_payload(self):
        self.check_damage(
            "UPDATE registrations SET payload='{}' WHERE lane='first' AND generation=1",
            "peer_invalid",
        )

    def test_missing_tail(self):
        self.check_damage(
            "DELETE FROM registrations WHERE lane='first' AND generation=2", "acked_missing"
        )

    def test_watch(self):
        self.assertEqual(sync.watch(self.peer)[0]["reason"], "version_skew")
        self.tick()
        self.assertEqual(sync.watch(self.peer, clock=lambda: 2300), [])
        self.assertEqual(sync.watch(self.peer, clock=lambda: 2301)[0]["reason"], "heartbeat_stale")
        self.assertEqual(list(self.peer.active()), [self.event])
        self.append(2, "revoke")
        self.tick(send=lambda e: None)
        self.assertEqual(sync.watch(self.peer, clock=lambda: 500)[0]["reason"], "head_pending")
        self.assertEqual(list(self.peer.active()), [])
        self.assertEqual(self.tick()["revoked"], 1)
        self.assertEqual(sync.watch(self.peer, clock=lambda: 500), [])

    def test_wire_no_models(self):
        def remote(data):
            self.assertNotIn(b"model", data)
            output = sync.remote(self.peer, data, credential_ready=lambda e: True)
            self.assertNotIn(b"model", output)
            return output

        for corrupt in [
            lambda raw: raw[:-1],
            lambda raw: raw + raw,
            lambda raw: b'{"a":1,"a":2}\n',
        ]:
            report = sync.tick(self.source, lambda frame: corrupt(remote(frame)), self.send)
            self.assertEqual(self.reason(report), "peer_invalid")
        self.assertFalse(self.sent)
        self.assertEqual(sync.tick(self.source, remote, self.send)["converged"], 1)

    def test_duplicate_in_flight_update(self):
        self.tick()
        self.append(2, "revoke")
        stale = sync.challenge(sync.source(self.source), lambda: 500)
        self.assertEqual(self.tick()["revoked"], 1)
        self.append(3)
        self.assertEqual(self.tick()["converged"], 1)
        self.probe(stale)
        self.assertEqual(self.peer.latest(*self.key)["generation"], 3)
        self.assertEqual(list(self.peer.active()), [])
        self.assertEqual(self.tick()["converged"], 1)

    def test_protocol_mismatch_on_disk(self):
        self.tick()
        with closing(self.peer.connect()) as db, db:
            db.execute("UPDATE sync_protocol SET version=9")
        self.assertEqual(self.reason(self.tick()), "version_skew")
        self.assertEqual(list(self.peer.active()), [])

    def test_unseen_peer(self):
        self.peer.accept(registry.make_event("tokenharbor", "other", 1, "upsert", ["unknown"]))
        self.assertEqual(self.reason(self.tick()), "peer_ahead")
        self.assertEqual(list(self.peer.active()), [self.event])

    def test_only_committed_readback(self):
        n = 0

        def lose(packet):
            nonlocal n
            result = self.probe(packet)
            n += 1
            if n == 2:
                raise TimeoutError
            return result

        self.assertEqual(self.reason(self.tick(probe=lose)), "peer_unavailable")
        self.assertEqual(self.source.pending(), [self.event])
        self.assertEqual(self.tick()["acked"], 1)
        self.assertEqual(len(self.sent), 2)
