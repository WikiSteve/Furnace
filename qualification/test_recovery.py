import asyncio
import tempfile
import threading
import unittest
from pathlib import Path

import scheduler as s


class Recovery(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.db = Path(self.enterContext(tempfile.TemporaryDirectory())) / "db"
        self.jobs = [s.Job("ci" + str(i), "example", "main", "m" + str(i), "g") for i in range(3)]

    async def go(self, fn, **kw):
        return await s.run(
            self.jobs,
            fn,
            journal=self.db,
            group_caps={"g": 1},
            limits=s.Limits(total=2, provider=1, account=1, timeout=0.05),
            **kw,
        )

    async def test_unhinted_outage_paces_account(self):
        async def down(j):
            return s.Reply(503)

        r = await self.go(down)
        self.assertEqual(r["counts"], {"uncertain": 1, "deferred": 2})

    async def test_outage_leaves_other_providers_ready(self):
        self.jobs = [s.Job(p, p, "main", "shared-model", "g") for p in ("ci", "cc", "ve")]

        async def send(j):
            return s.Reply(503, retry_after="60") if j.provider == "ci" else s.Reply(200, True)

        self.assertEqual((await self.go(send))["counts"], dict(verified=2, uncertain=1))

    async def test_timeout_holds_capacity(self):
        gate = threading.Event()
        active = peak = 0

        def blocking(j):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            gate.wait(2)
            active -= 1
            return s.Reply(200, True)

        async def send(j):
            return await asyncio.to_thread(blocking, j)

        try:
            r = await self.go(send)
            self.assertEqual(peak, 1)
            self.assertEqual((await self.go(send))["sent"], 0)
            self.assertEqual(r["counts"], dict(uncertain=1, deferred=2))
        finally:
            gate.set()
            while active:
                await asyncio.sleep(0.005)

    async def test_only_confirmed_unsent_can_return(self):
        self.assertIn("sent", s.Reply.__dataclass_fields__)
        self.jobs = self.jobs[:1]

        async def busy(j):
            return s.Reply(503, retry_after="0", sent=False, reason="bridge_saturated")

        async def done(j):
            return s.Reply(200, True)

        def reader(c):
            return s.Evidence(c, True, 503, False, "bridge_saturated", 0, 0, 0, "b" * 64)

        self.assertEqual((await self.go(busy, observe=reader))["counts"], dict(unsent=1))
        self.assertEqual((await self.go(done, observe=reader))["counts"], dict(verified=1))
        self.assertEqual((await self.go(done, observe=reader))["sent"], 0)

    async def test_real_cross_process_timeout(self):
        import subprocess
        import sys

        p = await asyncio.to_thread(
            subprocess.run,
            [
                sys.executable,
                "-B",
                str(Path(__file__).with_name("timeout_fixture.py")),
                str(self.db.parent),
                "original",
            ],
            capture_output=True,
            text=True,
            timeout=8,
        )
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertIn(
            "peak 1, alive restart 0, unconfirmed restart 0, confirmed 1, replay 0", p.stdout
        )

    async def test_untrusted_unsent(self):
        from dataclasses import replace

        self.jobs = self.jobs[:1]
        for k, v in dict(
            provider_attempts=1,
            delivered_turns=1,
            debits=1,
            status=403,
            reason="policy",
            sent=True,
            digest="wrong",
            terminated=False,
            provider_count=False,
            nonce="wrong",
            mistype=False,
        ).items():
            db = self.db.parent / k

            async def send(j):
                return s.Reply(503, sent=False, reason="catalog_unavailable")

            def reader(c):
                e = s.Evidence(c, True, 503, False, "catalog_unavailable", 0, 0, 0, "3" * 64)
                if k == "provider_count":
                    return replace(e, provider_attempts=False)
                if k == "mistype":
                    return replace(e, status=503.0)
                if k == "nonce":
                    return replace(e, claim=replace(c, nonce="2" * 32))
                return replace(e, **{k: v})

            r = await s.run(self.jobs, send, journal=db, group_caps={"g": 1}, observe=reader)
            self.assertEqual(r["counts"], dict(uncertain=1), k)
            self.assertEqual(
                (await s.run(self.jobs, send, journal=db, group_caps={"g": 1}, observe=reader))[
                    "sent"
                ],
                0,
                k,
            )

    async def test_no_denied_recovery(self):
        for reason in ("unknown", "access", "billing", "policy", "quota_exhausted"):

            async def send(j):
                return s.Reply(503, sent=False, reason=reason)

            def reader(c):
                return s.Evidence(c, True, 503, False, reason, 0, 0, 0, "1" * 64)

            r = await s.run(
                self.jobs[:1],
                send,
                journal=self.db.parent / reason,
                group_caps={"g": 1},
                observe=reader,
            )
            self.assertEqual(r["counts"], dict(uncertain=1))

    async def test_distinct_model_after_short_pacing(self):
        async def send(j):
            return s.Reply(503) if j.id == "ci0" else s.Reply(200, True)

        r = await s.run(
            self.jobs,
            send,
            journal=self.db,
            group_caps={"g": 1},
            limits=s.Limits(pacing=0.02, fallback=60, wait=0.1),
        )
        self.assertEqual(r["counts"], dict(verified=2, uncertain=1))

    async def test_prior_proof_drift(self):
        self.jobs = self.jobs[:1]

        async def send(j):
            return s.Reply(503, retry_after="0", sent=False, reason="catalog_unavailable")

        digest = "c" * 64

        def read(c):
            return s.Evidence(c, True, 503, False, "catalog_unavailable", 0, 0, 0, digest)

        self.assertEqual((await self.go(send, observe=read))["counts"], dict(unsent=1))
        digest = "b" * 64
        self.assertEqual((await self.go(send, observe=read))["sent"], 0)
        self.assertEqual((await self.go(send))["sent"], 0)

    async def test_last_check_revoked(self):
        self.order = []
        self.jobs = self.jobs[:1]
        count = 0

        async def busy(j):
            self.order.append(j.id)
            return s.Reply(503, retry_after="0", sent=False, reason="bridge_saturated")

        def evidence(c):
            nonlocal count
            count += 1
            if count < 3:
                return s.Evidence(c, True, 503, False, "bridge_saturated", 0, 0, 0, "b" * 64)

        self.assertEqual((await self.go(busy, observe=evidence))["counts"], dict(unsent=1))
        with self.assertRaises(ValueError):
            await self.go(busy, observe=evidence)
        self.assertEqual(self.order, ["ci0"])

    async def test_cooling_model_does_not_block_sibling_on_restart(self):
        def observe(claim):
            return s.Evidence(claim, True, 503, False, "bridge_saturated", 0, 0, 0, "c" * 64)

        async def busy(job):
            return s.Reply(503, retry_after="90", sent=False, reason="bridge_saturated")

        first = await s.run(
            self.jobs[:1], busy, journal=self.db, group_caps={"g": 1}, observe=observe
        )
        self.assertEqual(first["counts"], {"unsent": 1})
        calls = []

        async def success(job):
            calls.append(job.id)
            return s.Reply(200, True)

        result = await self.go(success, observe=observe)
        self.assertEqual(calls, ["ci1", "ci2"])
        self.assertEqual(result["counts"], {"verified": 2, "deferred": 1})
