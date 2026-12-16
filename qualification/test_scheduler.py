import asyncio
import sqlite3
import tempfile
import unittest
from contextlib import closing
from dataclasses import replace
from pathlib import Path

from scheduler import Job, Limits, Reply, delay, run

a = Job("a", "first", "one", "m1", "shared")
b = Job("b", "first", "two", "m1", "shared")
c = Job("c", "other", "one", "m1", "other")
d = Job("d", "first", "one", "m2", "shared")
e = Job("e", "third", "one", "m1", "shared")


class Schedule(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.journal = Path(self.enterContext(tempfile.TemporaryDirectory())) / "receipts"
        self.order = []
        self.caps = {"shared": 1, "other": 1}

    async def send(self, j):
        self.order.append(j.id)
        return Reply(200, True)

    async def go(self, jobs, send=None, **kw):
        return await run(
            jobs, send or self.send, journal=self.journal, group_caps=self.caps, limits=Limits(**kw)
        )

    async def test_provider_account_rr(self):
        await self.go([a, d, b, c], total=1)
        self.assertEqual(self.order, ["a", "c", "b", "d"])

    async def test_cross_provider_group(self):
        active = set()

        async def send(j):
            self.assertNotIn(j.group, active)
            active.add(j.group)
            await asyncio.sleep(0.005)
            active.remove(j.group)
            return Reply(200, True)

        result = await self.go([a, b, c, d, e], send)
        self.assertEqual(result["counts"], {"verified": 5})
        self.assertEqual(result["peak"], 2)

    async def test_429_and_restart(self):
        async def send(j):
            self.order.append(j.id)
            return Reply(429, retry_after="60") if j == a else Reply(200, True)

        result = await self.go([a, b, c, d, e], send)
        self.assertEqual(result["counts"], {"verified": 1, "rate_limited": 1, "deferred": 3})
        self.assertEqual((await self.go([a, b, c, d, e]))["sent"], 0)
        self.assertEqual(self.order, ["a", "c"])
        with closing(sqlite3.connect(self.journal)) as db, db:
            db.execute("UPDATE cooldowns SET until=0")
        self.assertEqual((await self.go([a, b, c, d, e]))["sent"], 3)
        self.assertEqual(self.order.count("a"), 1)

    async def test_wait(self):
        async def send(j):
            self.order.append(j.id)
            return Reply(429) if j == a else Reply(200, True)

        result = await self.go([a, b], send, fallback=0.03, wait=0.1)
        self.assertEqual(result["counts"], {"verified": 1, "rate_limited": 1})
        self.assertEqual(self.order, ["a", "b"])

    async def test_retry_after_date(self):
        self.assertEqual(delay("Sun, 06 Nov 1994 08:49:37 GMT", 784111770, 5), 7)
        for invalid in ("NaN", "-3", "0.5", None, False, "Mon, 12 Nov"):
            self.assertEqual(delay(invalid, 1, 5), 5)

    async def test_ambiguous(self):
        async def send(j):
            self.order.append(j.id)
            if j == a:
                raise TimeoutError("hidden")
            if j == c:
                await asyncio.sleep(5)
            return Reply(503, retry_after="20")

        result = await self.go([a, b, c, d], send, timeout=0.03)
        self.assertEqual(result["counts"], {"uncertain": 2, "deferred": 2})
        self.assertNotIn("hidden", repr(result))
        self.assertEqual((await self.go([a, b, c, d]))["sent"], 0)

    async def test_durable_before_effect(self):
        async def send(j):
            with closing(sqlite3.connect(self.journal)) as db:
                self.assertEqual(
                    db.execute("select state from attempts where id=?", (j.id,)).fetchone(),
                    ("uncertain",),
                )
            return Reply(200)

        self.assertEqual((await self.go([a], send))["counts"], {"unverified": 1})

    async def test_duplicate(self):
        for jobs in (
            [a, a],
            [a, replace(b, id="a")],
            [a, replace(a, id="x")],
            [a, replace(d, group="other")],
            [replace(a, group="unmapped")],
        ):
            with self.assertRaises(ValueError):
                await self.go(jobs)
        self.assertEqual(self.order, [])

    async def test_later_tuple_swap(self):
        await self.go([a])
        for changed in [replace(a, id="x"), replace(a, account="two"), replace(d, group="other")]:
            with self.assertRaises(ValueError):
                await self.go([changed])
        self.assertEqual(self.order, ["a"])

    async def test_terminate_and_collision(self):
        started = asyncio.Event()

        async def send(j):
            started.set()
            await asyncio.Event().wait()

        task = asyncio.create_task(self.go([a], send))
        await asyncio.wait_for(started.wait(), 1)
        with self.assertRaises(BlockingIOError):
            await self.go([a, b])
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual((await self.go([a, b]))["counts"], {"uncertain": 1, "deferred": 1})
        self.assertEqual(self.order, [])

    async def test_counters_and_status(self):
        async def send(j):
            return {"a": Reply(403, True), "b": Reply(200, 1), "c": Reply(200, True), "d": None}[
                j.id
            ]

        self.assertEqual(
            (await self.go([a, b, c, d], send))["counts"],
            {"rejected": 1, "unverified": 1, "verified": 1, "uncertain": 1},
        )

    async def test_bad_config(self):
        for kw in (dict(total=False), dict(total=-1), dict(timeout=float("inf")), dict(account=0)):
            with self.assertRaises(ValueError):
                await self.go([a], **kw)
        self.assertFalse(self.order)

    async def test_malformed_date_429_restart(self):
        async def send(j):
            return Reply(429, retry_after="Wed, 21 Oct 2015 07:28:00 GMT trailing junk")

        self.assertEqual((await self.go([a], send))["sent"], 1)
        self.assertEqual((await self.go([b]))["counts"], {"deferred": 1})
        self.assertFalse(self.order)

    async def test_bad_hints_still_pace_503_siblings(self):
        for i, hint in enumerate(("", " \t", "broken", "Wed, 21 Oct 2015 07:28:00 GMT junk")):
            with self.subTest(hint=hint):

                async def send(j):
                    return Reply(503, retry_after=hint) if j == a else Reply(200, True)

                result = await run(
                    [a, d],
                    send,
                    journal=self.journal.with_name(str(i)),
                    group_caps=self.caps,
                    limits=Limits(pacing=15),
                )
                self.assertEqual(result["counts"], {"uncertain": 1, "deferred": 1})

    def test_complete_http_date_only(self):
        for text in (
            "Sun, 06 Nov 1994 08:49:37 GMT",
            "Sunday, 06-Nov-94 08:49:37 GMT",
            "Sun Nov  6 08:49:37 1994",
        ):
            self.assertEqual(delay(text, 784111770, 5), 7)
        for text in (
            "Mon, 06 Nov 1994 08:49:37 GMT",
            "Sun, 06 Nov 1994 08:49:37 UTC",
            "7\r\n",
            "Sun, 06 Nov 1994 08:49:37 GMT junk",
        ):
            self.assertEqual(delay(text, 784111770, 5), 5)
        self.assertEqual(delay(" 0\t", 1, 5), 0)
