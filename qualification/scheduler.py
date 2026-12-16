"""Bounded public-probe scheduling. One owner per durable journal. No endpoint here."""

import asyncio
import fcntl
import math
import os
import re
import secrets
import sqlite3
import stat
import time
from collections import Counter, deque
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path


@dataclass(frozen=True)
class Job:
    id: str
    provider: str
    account: str
    model: str
    group: str


@dataclass(frozen=True)
class Reply:
    status: int
    verified: bool = False
    retry_after: str | None = None
    sent: bool | None = None
    reason: str | None = None


@dataclass(frozen=True)
class Claim:
    job: Job
    nonce: str


@dataclass(frozen=True)
class Evidence:
    claim: Claim
    terminated: bool
    status: int | None = None
    sent: bool | None = None
    reason: str | None = None
    provider_attempts: int | None = None
    debits: int | None = None
    delivered_turns: int | None = None
    digest: str = ""


def proof(observe, claim, refusal=None):
    if observe is None:
        return None
    try:
        record = observe(claim)
        require(type(record) is Evidence and type(record.claim) is Claim and record.claim == claim)
        require(record.terminated is True and re.fullmatch("[a-f0-9]{64}", record.digest))
        if refusal is not None:
            require(refusal in ("catalog_unavailable", "bridge_saturated"))
            require(
                type(record.status) is int
                and record.status == 503
                and record.sent is False
                and record.reason == refusal
            )
            require(
                all(
                    type(x) is int and x == 0
                    for x in (record.provider_attempts, record.debits, record.delivered_turns)
                )
            )
        return record.digest
    except Exception:
        return None


@dataclass(frozen=True)
class Limits:
    total: int = 32
    provider: int = 6
    account: int = 2
    timeout: float = 630
    fallback: float = 30
    wait: float = 0
    pacing: float = 0.25


def require(condition):
    if not condition:
        raise ValueError("invalid scheduler input")


MONTHS = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()
WEEKDAYS = "Monday Tuesday Wednesday Thursday Friday Saturday Sunday".split()


def http_timestamp(text, now):
    """Match all three HTTP-date forms without accepting trailing email date syntax."""
    modern = re.fullmatch(
        r"(\w{3}), (\d{2}) (\w{3}) (\d{4}) (\d{2}:\d{2}:\d{2}) GMT", text, re.ASCII
    )
    legacy = re.fullmatch(
        r"(\w{6,9}), (\d{2})-(\w{3})-(\d{2}) (\d{2}:\d{2}:\d{2}) GMT", text, re.ASCII
    )
    if modern:
        weekday, day, month, year, clock = modern.groups()
    elif legacy:
        weekday, day, month, year, clock = legacy.groups()
        upper = datetime.fromtimestamp(now, timezone.utc).year + 50
        year = upper - (upper - int(year)) % 100
    else:
        old = re.fullmatch(
            r"(\w{3}) (\w{3}) ( [1-9]|[12]\d|3[01]) (\d{2}:\d{2}:\d{2}) (\d{4})", text, re.ASCII
        )
        if not old:
            raise ValueError("invalid HTTP-date")
        weekday, month, day, clock, year = old.groups()
    instant = datetime(
        int(year),
        MONTHS.index(month) + 1,
        int(day),
        *map(int, clock.split(":")),
        tzinfo=timezone.utc,
    )
    expected = WEEKDAYS[instant.weekday()]
    if weekday != (expected if legacy else expected[:3]):
        raise ValueError("invalid weekday")
    return instant.timestamp()


def delay(value, now, fallback):
    """RFC 9110 delta seconds or HTTP-date. A malformed hint never makes a lane immediately ready."""
    if type(value) is str:
        text = value.strip(" \t")
        if re.fullmatch("[0-9]+", text):
            return int(text) if len(text) < 16 else 10**15
        try:
            return max(0, http_timestamp(text, now) - now)
        except (ValueError, OverflowError, TypeError, OSError):
            pass
    return fallback


def validate(jobs, limits, caps):
    for n in [limits.total, limits.provider, limits.account, *caps.values()]:
        require(type(n) is int and 0 < n <= 1024)
    for n in (limits.timeout, limits.fallback, limits.wait, limits.pacing):
        require(type(n) in (int, float) and math.isfinite(n) and n >= 0)
    require(limits.timeout > 0 and limits.fallback > 0 and limits.pacing > 0)
    ids = set()
    tuples = set()
    mapping = {}
    for j in jobs:
        require(type(j) is Job)
        for field in vars(j).values():
            require(type(field) is str and re.fullmatch("[a-zA-Z0-9_@./():~-]{1,255}", field))
        lane = (j.provider, j.account)
        target = (*lane, j.model)
        require(j.id not in ids and target not in tuples and j.group in caps)
        require(mapping.setdefault(lane, j.group) == j.group)
        ids.add(j.id)
        tuples.add(target)


def initialize(db, jobs):
    db.executescript("""
        PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS attempts(
            id TEXT PRIMARY KEY,provider TEXT,account TEXT,model TEXT,bucket TEXT,
            state TEXT NOT NULL,status INTEGER,elapsed_ms REAL,
            nonce TEXT UNIQUE NOT NULL,held INTEGER NOT NULL,reason TEXT,proof TEXT,
            UNIQUE(provider,account,model));
        CREATE TABLE IF NOT EXISTS history (id TEXT,nonce TEXT PRIMARY KEY,reason TEXT,proof TEXT,status INTEGER,elapsed_ms REAL);
        CREATE TABLE IF NOT EXISTS cooldowns(bucket TEXT PRIMARY KEY,until REAL NOT NULL);
    """)
    known = {}
    targets = {}
    lanes = {}
    for i, p, a, m, g, state in db.execute(
        "select id,provider,account,model,bucket,state from attempts"
    ):
        known[i] = ((p, a, m, g), state)
        targets[p, a, m] = i
        lanes[p, a] = g
    for j in jobs:
        require(lanes.get((j.provider, j.account), j.group) == j.group)
        require(targets.get((j.provider, j.account, j.model), j.id) == j.id)
        if j.id in known:
            require(known[j.id][0] == (j.provider, j.account, j.model, j.group))
    return known


class Rotation:
    def __init__(self, jobs):
        self.providers = deque()
        self.accounts = {}
        self.queues = {}
        self.running = Counter()
        for j in jobs:
            p = j.provider
            lane = p, j.account
            if p not in self.accounts:
                self.providers.append(p)
                self.accounts[p] = deque()
            if lane not in self.queues:
                self.accounts[p].append(lane)
                self.queues[lane] = deque()
            self.queues[lane].append(j)

    def take(self, limits, caps, until, now):
        for _ in range(len(self.providers)):
            p = self.providers[0]
            self.providers.rotate(-1)
            if self.running[p] >= limits.provider:
                continue
            accounts = self.accounts[p]
            for _ in range(len(accounts)):
                lane = accounts[0]
                accounts.rotate(-1)
                q = self.queues[lane]
                if not q or self.running[lane] >= limits.account:
                    continue
                group = q[0].group
                bucket = (group,)
                quota, account, _ = scopes(q[0])
                if (
                    self.running[bucket] >= caps[group]
                    or until.get(quota, 0) > now
                    or until.get(account, 0) > now
                ):
                    continue
                # A recoverable refusal may still be cooling at the queue head.
                # Rotate only within this account, leaving the shared caps intact.
                for _ in range(len(q)):
                    if until.get(scopes(q[0])[2], 0) <= now:
                        self.running.update([p, lane, bucket])
                        return q.popleft()
                    q.rotate(-1)
        return None

    def finish(self, j):
        self.running.subtract([j.provider, (j.provider, j.account), (j.group,)])

    def pending(self):
        return (j for q in self.queues.values() for j in q)


def scopes(j):
    # Components may themselves include delimiters. Labels cannot contain a space.
    base = f"{j.provider} {j.account}"
    return "quota " + j.group, "lane " + base, "model " + base + " " + j.model


def pause(db, cold, key, seconds):
    cold[key] = max(cold.get(key, 0), time.monotonic() + seconds)
    db.execute(
        "insert into cooldowns values(?,?) on conflict(bucket) do update set until=max(until,excluded.until)",
        (key, time.time() + seconds),
    )


async def attempt(send, claim, limits, with_claim):
    start = time.monotonic()
    reply = None
    try:
        async with asyncio.timeout(limits.timeout) as timer:
            value = await send(claim if with_claim else claim.job)
        require(
            not timer.expired()
            and type(value) is Reply
            and type(value.status) is int
            and 200 <= value.status <= 599
        )
        require(value.sent is None or type(value.sent) is bool)
        reply = value
    except Exception:
        pass
    return reply, (time.monotonic() - start) * 1000


def settle(db, claim, reply, elapsed, limits, observe, cold):
    j = claim.job
    state = "uncertain"
    status = None
    rejected = None
    evidence = None
    if reply is None:
        # Losing an awaitable does not imply that the underlying work has died.
        evidence = proof(observe, claim)
        held = evidence is None
    else:
        held = False
        status = reply.status
        quota, lane, model = scopes(j)
        if status == 429:
            state = "rate_limited"
            pause(db, cold, quota, delay(reply.retry_after, time.time(), limits.fallback))
        elif status == 503:
            hint = delay(reply.retry_after, time.time(), None)
            seconds = limits.fallback if hint is None else hint
            if (
                reply.sent is False
                and reply.verified is False
                and reply.reason in ("catalog_unavailable", "bridge_saturated")
            ):
                evidence = proof(observe, claim, reply.reason)
                if evidence:
                    state = "unsent"
                    rejected = reply.reason
            # Catalog scope must be proven. Bare 503 briefly paces launch on this lane.
            pause(db, cold, model, seconds)
            if rejected == "catalog_unavailable":
                pause(db, cold, lane, seconds)
            elif hint is None:
                pause(db, cold, lane, limits.pacing)
        elif status == 200:
            state = (
                "verified"
                if reply.verified is True and reply.sent is not False and reply.reason is None
                else "unverified"
            )
        elif 400 <= status < 500 and status != 408:
            state = "rejected"
    require(
        db.execute(
            "update attempts set state=?,status=?,elapsed_ms=?,held=?,reason=?,proof=? where id=? and nonce=? and held=1",
            (state, status, elapsed, int(held), rejected, evidence, j.id, claim.nonce),
        ).rowcount
        == 1
    )
    return state, held


def restore(db, previous, observe):
    holds = []
    ready = {}
    with db:
        for i, p, a, m, g, nonce, held, state, reason, digest, status in db.execute(
            "SELECT id,provider,account,model,bucket,nonce,held,state,reason,proof,status FROM attempts"
        ).fetchall():
            claim = Claim(Job(i, p, a, m, g), nonce)
            require(held in (0, 1) and re.fullmatch("[0-9a-f]{32}", nonce))
            if held:
                require(state == "uncertain")
                confirmation = proof(observe, claim)
                if confirmation:
                    db.execute(
                        "update attempts set held=0,proof=? where nonce=?", (confirmation, nonce)
                    )
                else:
                    holds.append(claim.job)
            elif state == "unsent":
                require(
                    status == 503
                    and reason in ("bridge_saturated", "catalog_unavailable")
                    and digest
                )
                if proof(observe, claim, reason) == digest:
                    del previous[i]
                    ready[i] = (nonce, reason, digest)
    return holds, ready


def reserve(db, job, recoverable, observe):
    if job.id in recoverable:
        old, reason, digest = recoverable[job.id]
        require(proof(observe, Claim(job, old), reason) == digest)
        require(
            db.execute(
                "insert into history select id,nonce,reason,proof,status,elapsed_ms from attempts where id=? and nonce=? and state='unsent' and held=0",
                (job.id, old),
            ).rowcount
            == 1
        )
        db.execute("delete from attempts where nonce=?", (old,))
    nonce = secrets.token_hex(16)
    db.execute(
        "insert into attempts(id,provider,account,model,bucket,state,nonce,held) values(?,?,?,?,?,'uncertain',?,1)",
        (job.id, job.provider, job.account, job.model, job.group, nonce),
    )
    return Claim(job, nonce)


async def run(jobs, send, *, journal, group_caps, limits=Limits(), observe=None, with_claim=False):
    """Admit each eligible tuple at most once per invocation. Reuse the journal on restart.

    Only supply approved opaque labels. Bounded scheduling, not permission to probe.
    The adapter must enforce entitlement, cost, network deadlines and actual completion proof.
    """
    jobs = tuple(jobs)
    caps = dict(group_caps)
    validate(jobs, limits, caps)
    path = Path(journal)
    folder = path.parent.lstat()
    require(
        stat.S_ISDIR(folder.st_mode)
        and folder.st_uid == os.geteuid()
        and not folder.st_mode & 0o077
    )
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "r+b") as lock:
        st = os.fstat(lock.fileno())
        require(
            stat.S_ISREG(st.st_mode)
            and st.st_uid == os.geteuid()
            and st.st_nlink == 1
            and not st.st_mode & 0o077
        )
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with closing(sqlite3.connect(path, timeout=1)) as db:
            previous = initialize(db, jobs)
            holds, recoverable = restore(db, previous, observe)
            states = {j.id: previous[j.id][1] for j in jobs if j.id in previous}
            rotation = Rotation(j for j in jobs if j.id not in states)
            for j in holds:
                rotation.running.update([j.provider, (j.provider, j.account), (j.group,)])
            cold = {
                g: time.monotonic() + max(0, due - time.time())
                for g, due in db.execute("select bucket,until from cooldowns")
            }
            running = {}
            sent = peak = 0
            idle_budget = limits.wait
            try:
                while True:
                    batch = []
                    while len(holds) + len(running) + len(batch) < limits.total:
                        j = rotation.take(limits, caps, cold, time.monotonic())
                        if j is None:
                            break
                        batch.append(j)
                    if batch:
                        with db:
                            claims = [reserve(db, j, recoverable, observe) for j in batch]
                        for claim in claims:
                            running[
                                asyncio.create_task(attempt(send, claim, limits, with_claim))
                            ] = claim
                        sent += len(batch)
                        peak = max(peak, len(running))
                    now = time.monotonic()
                    wake = min((v - now for v in cold.values() if v > now), default=None)
                    if not running:
                        if wake is None or wake > idle_budget or not any(rotation.queues.values()):
                            break
                        idle_budget -= wake
                        await asyncio.sleep(wake)
                        continue
                    done, _ = await asyncio.wait(
                        running, timeout=wake, return_when=asyncio.FIRST_COMPLETED
                    )
                    if not done:
                        continue
                    with db:
                        for task in done:
                            claim = running.pop(task)
                            reply, elapsed = task.result()
                            state, held = settle(db, claim, reply, elapsed, limits, observe, cold)
                            states[claim.job.id] = state
                            if held:
                                holds.append(claim.job)
                            else:
                                rotation.finish(claim.job)
            finally:
                for task in running:
                    task.cancel()
                await asyncio.gather(*running, return_exceptions=True)
            states.update({j.id: "deferred" for j in rotation.pending()})
            return dict(
                sent=sent,
                peak=peak,
                held=len(holds),
                counts=dict(Counter(states.values())),
                states=states,
            )
