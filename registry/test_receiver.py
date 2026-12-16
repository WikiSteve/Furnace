"""Offline receiver and real controller interface checks with synthetic metadata."""

import hashlib
import json
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path

from receiver import Qualification, Ready, Receiver, canonical, validate_event

ROOT = Path(__file__).resolve().parent


def event(n=1, lane="first", provider="tokenharbor", models=None, action="upsert"):
    body = dict(
        provider=provider,
        lane=lane,
        generation=n,
        action=action,
        models=["example:free"] if models is None else models,
    )
    return dict(body, event_id=hashlib.sha256(canonical(body).encode()).hexdigest())


class Inbox(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(folder) / "inbox.sqlite"
        self.inbox = Receiver(self.path)
        self.e = event()
        self.ready = Ready(self.e["event_id"], "main", 1000, True, 2)
        self.q = Qualification(
            self.e["event_id"],
            "main",
            "example:free",
            "unversioned",
            1000,
            "lead",
            "public",
            True,
            True,
            False,
            "responses",
        )

    def project(self, ready=None, proof=None, now=1000):
        return self.inbox.candidates(
            "lead",
            "public",
            True,
            now,
            readiness={("tokenharbor", "first"): ready or self.ready},
            qualifications=[proof or self.q],
        )

    def test_parallel_retries_and_conflicts(self):
        with ThreadPoolExecutor(6) as pool:
            results = list(pool.map(self.inbox.accept, [self.e] * 12))
        self.assertEqual(results, [self.e["event_id"]] * 12)
        for bad in [event(3), event(models=[]), event(action="revoke", models=[])]:
            with self.assertRaises(ValueError):
                self.inbox.accept(bad)
        self.assertEqual(Receiver(self.path).latest("tokenharbor", "first"), self.e)
        self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)

    def test_drift(self):
        for bad in [
            dict(self.e, extra=False),
            dict(self.e, models=[]),
            event(True),
            event(0),
            event(provider="meta"),
            event(lane="direct-meta"),
            event(provider="Meta"),
            event(action="revoke"),
            event(action="sync"),
            event(models=["beta", "alpha"]),
            event(models=["alpha", "alpha"]),
            event(models=["a/../b"]),
            event(models=["a//b"]),
            event(models=["home/a"]),
            event(models=["sk-dummy"]),
        ]:
            with self.assertRaises(ValueError):
                self.inbox.accept(bad)
        self.assertFalse(list(self.inbox.active()))
        valid = event(models=["@cf/a.b", "org/rev(1)", "~a:free"])
        self.assertEqual(validate_event(valid), valid)

    def test_candidates_are_unique_across_repeated_proofs(self):
        self.inbox.accept(self.e)
        revised = replace(self.q, revision="revision-2")
        candidates = self.inbox.candidates(
            "lead",
            "public",
            True,
            1000,
            readiness={("tokenharbor", "first"): self.ready},
            qualifications=[self.q, revised, self.q, replace(revised, at=999)],
        )
        self.assertEqual(candidates, self.project() + self.project(proof=revised))

    def test_lanes_rotation_revoke_and_old_ack(self):
        self.inbox.accept(self.e)
        self.assertEqual(self.inbox.candidates("lead", "public", True, 1000), [])
        self.assertEqual(len(self.project()), 1)
        other = event(lane="second")
        self.inbox.accept(other)
        second = replace(self.ready, account="secondary", event_id=other["event_id"])
        second_q = replace(self.q, account="secondary", event_id=other["event_id"])
        inputs = dict(
            readiness={("tokenharbor", "first"): self.ready, ("tokenharbor", "second"): second},
            qualifications=[self.q, second_q],
        )

        def accounts():
            return [
                t["account"] for t in self.inbox.candidates("lead", "public", True, 1000, **inputs)
            ]

        self.assertEqual(accounts(), ["main", "secondary"])
        two = event(2)
        self.inbox.accept(two)
        self.assertEqual(accounts(), ["secondary"])
        self.assertFalse(self.project(ready=replace(self.ready, event_id=two["event_id"])))
        self.inbox.accept(event(3, models=[], action="revoke"))
        self.assertEqual(self.inbox.accept(self.e), self.e["event_id"])
        self.assertEqual(accounts(), ["secondary"])
        self.assertEqual([r["lane"] for r in self.inbox.unresolved()], ["second"])
        self.inbox.accept(event(4))
        self.assertEqual(accounts(), ["secondary"])

    def test_trusted_gates(self):
        self.inbox.accept(self.e)
        for changes in [
            dict(credential_ready=False),
            dict(at=99),
            dict(at=1001),
            dict(quota=-1),
            dict(quota=True),
            dict(quota=None),
            dict(quota=None, settled_zero_at=99),
            dict(quota=0, settled_zero_at=1000),
            dict(account="other"),
        ]:
            self.assertFalse(self.project(ready=replace(self.ready, **changes)), changes)
        self.assertTrue(self.project(ready=replace(self.ready, quota=None, settled_zero_at=1000)))
        for changes in [
            dict(privacy="private"),
            dict(tools=False),
            dict(tools=1),
            dict(role="peer"),
            dict(paid_fallback=True),
            dict(free=False),
            dict(wire="chat"),
            dict(at=1001),
            dict(at=99),
            dict(model="unknown"),
            dict(account="other"),
            dict(revision=""),
        ]:
            self.assertFalse(self.project(proof=replace(self.q, **changes)), changes)

    def test_route_ceiling(self):
        for provider in ["vercel", "unknown", "opencode-go"]:
            eid = self.inbox.accept(event(provider=provider))
            got = self.inbox.candidates(
                "lead",
                "public",
                True,
                1000,
                readiness={(provider, "first"): replace(self.ready, event_id=eid)},
                qualifications=[replace(self.q, event_id=eid)],
            )
            self.assertEqual(bool(got), provider == "opencode-go")

    def test_cli(self):
        def run(command, raw=""):
            return subprocess.run(
                [sys.executable, "-B", str(ROOT / "receiver.py"), "--db", str(self.path), command],
                input=raw,
                text=True,
                capture_output=True,
            )

        data = canonical(self.e)
        bad = run("accept", '{"lane":"first",' + data[1:])
        self.assertNotEqual(bad.returncode, 0)
        self.assertEqual(bad.stdout, "")
        self.assertEqual(run("accept", data).stdout, self.e["event_id"] + "\n")
        self.assertEqual(json.loads(run("unresolved").stdout), list(self.inbox.unresolved()))
