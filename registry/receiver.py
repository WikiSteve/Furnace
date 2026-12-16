"""Remote metadata inbox. Receiving a registration never confers authority."""

import argparse
import hashlib
import json
import os
import re
import sqlite3
import sys
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

NAME = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
MODEL = re.compile(r"[A-Za-z0-9@~][A-Za-z0-9_:@./()~-]{0,254}")
SENSITIVE = re.compile(
    r"(^|/)(sk[-_]|gh[pousr]_|github_pat_|AIza|AKIA|xox[baprs]-|"
    r"(api[-_]?key|bearer|secret|password|token)[-_]|eyJ[\w-]+\.)",
    re.I,
)
FIELDS = {"event_id", "provider", "lane", "generation", "action", "models"}
ROUTES = {"opencode-go": "go", "tokenharbor": "tokenharbor"}
TTL = 900
EXCLUDED = frozenset({"meta", "direct-meta", "meta-direct"})
META_PROVIDER, META_LANE, META_MODEL = "meta", "monitored", "muse-ember-1.1"


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


def validate_event(event):
    if type(event) is not dict or event.keys() != FIELDS:
        raise ValueError("event schema")
    body = event.copy()
    eid = body.pop("event_id")
    meta = (body.get("provider"), body.get("lane")) == (META_PROVIDER, META_LANE)
    for key in ("provider", "lane"):
        if (
            type(body[key]) is not str
            or not NAME.fullmatch(body[key])
            or SENSITIVE.search(body[key])
            or (body[key] in EXCLUDED and not meta)
        ):
            raise ValueError("invalid name")
    if type(body["generation"]) is not int or not 1 <= body["generation"] < 2**63:
        raise ValueError("generation")
    if meta and body["models"] != ([META_MODEL] if body["action"] == "upsert" else []):
        raise ValueError("invalid monitored model")
    models = body["models"]
    if type(models) is not list or len(models) > 10000:
        raise ValueError("model count")
    models = body["models"] = models.copy()
    if any(
        type(m) is not str
        or not MODEL.fullmatch(m)
        or SENSITIVE.search(m)
        or ":/" in m
        or re.search(r"@(?![0-9]+$)[^/]*\.", m)
        or m.startswith(("etc/", "home/", "root/", "tmp/", "var/", "usr/"))
        or any(part in ("", ".", "..") for part in m.split("/"))
        for m in models
    ):
        raise ValueError("invalid model")
    if sorted(set(models)) != models:
        raise ValueError("model order")
    if body["action"] not in ("upsert", "revoke") or (body["action"] == "revoke" and models):
        raise ValueError("action")
    if type(eid) is not str or eid != hashlib.sha256(canonical(body).encode()).hexdigest():
        raise ValueError("event digest")
    return dict(body, event_id=eid)


MAX_EVENTS = 20000


def checked(row):
    provider, lane, generation, event_id, payload = row
    event = validate_event(json.loads(payload, object_pairs_hook=unique))
    if payload != canonical(event) or (provider, lane, generation, event_id) != tuple(
        event[k] for k in ("provider", "lane", "generation", "event_id")
    ):
        raise ValueError("invalid journal entry")
    return event


def read_journal(db):
    """Validate every generation, even when the final row still matches the target."""
    histories = defaultdict(list)
    latest = {}
    damaged = set()
    rows = db.execute(
        """SELECT provider,lane,generation,event_id,payload FROM registrations
           ORDER BY provider,lane,generation LIMIT ?""",
        (MAX_EVENTS + 1,),
    )
    for count, row in enumerate(rows, 1):
        if count > MAX_EVENTS:
            raise ValueError("journal limit exceeded")
        key = row[:2]
        if key in damaged:
            continue
        history = histories[key]
        try:
            event = checked(row)
            if row[2] != len(history) + 1:
                raise ValueError("missing generation")
        except (ValueError, TypeError, RecursionError):
            damaged.add(key)
            latest.pop(key, None)
            continue
        history.append(row[3])
        latest[key] = event
    return histories, latest, damaged


@dataclass(frozen=True)
class Ready:
    event_id: str
    account: str
    at: int
    credential_ready: bool
    quota: int | None
    settled_zero_at: int | None = None


@dataclass(frozen=True)
class Qualification:
    event_id: str
    account: str
    model: str
    revision: str
    at: int
    role: str
    privacy: str
    tools: bool
    free: bool
    paid_fallback: bool
    wire: str


def fresh(at, now):
    return type(at) is int and 0 <= now - at <= TTL


def eligible(event, ready, proof, now):
    if not isinstance(ready, Ready) or not isinstance(proof, Qualification):
        return False
    if event["provider"] in EXCLUDED or (
        isinstance(proof.account, str) and proof.account in EXCLUDED
    ):
        return False
    if not (
        ready.event_id == proof.event_id == event["event_id"]
        and ready.account == proof.account
        and type(ready.account) is str
        and NAME.fullmatch(ready.account)
        and not SENSITIVE.search(ready.account)
        and ready.account not in ("unscoped", "meta", "direct-meta", "meta-direct")
        and ready.credential_ready is True
        and fresh(ready.at, now)
        and fresh(proof.at, now)
        and proof.model in event["models"]
        and type(proof.revision) is str
        and MODEL.fullmatch(proof.revision)
        and proof.wire == "responses"
        and proof.role in ("lead", "peer")
        and proof.privacy == "public"
        and proof.tools is True
        and proof.free is True
        and proof.paid_fallback is False
    ):
        return False
    if ready.quota is None:
        return fresh(ready.settled_zero_at, now)
    return type(ready.quota) is int and ready.quota > 0


class Receiver:
    def __init__(self, path):
        self.path = Path(path)
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        os.close(fd)
        with closing(self.connect()) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS registrations(
                provider TEXT NOT NULL, lane TEXT NOT NULL, generation INTEGER NOT NULL,
                event_id TEXT NOT NULL UNIQUE, payload TEXT NOT NULL,
                PRIMARY KEY(provider,lane,generation))""")

            db.execute("CREATE TABLE IF NOT EXISTS sync_protocol(version INTEGER PRIMARY KEY)")
            db.execute("""CREATE TABLE IF NOT EXISTS sync_target(
                provider TEXT NOT NULL,lane TEXT NOT NULL,generation INTEGER NOT NULL,
                event_id TEXT NOT NULL,verified INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(provider,lane))""")

    def connect(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.execute("PRAGMA synchronous=FULL")
        return db

    def accept(self, event):
        event = validate_event(event)
        pair = event["provider"], event["lane"]
        n = event["generation"]
        payload = canonical(event)
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            (last,) = db.execute(
                "SELECT coalesce(max(generation),0) FROM registrations WHERE provider=? AND lane=?",
                pair,
            ).fetchone()
            versions = db.execute("SELECT version FROM sync_protocol").fetchall()
            if versions and n > last:
                target = db.execute(
                    "SELECT generation,event_id FROM sync_target WHERE provider=? AND lane=?",
                    pair,
                ).fetchone()
                if (
                    versions != [(1,)]
                    or not target
                    or n > target[0]
                    or n == target[0]
                    and event["event_id"] != target[1]
                ):
                    raise ValueError("unconfirmed remote head")
            if n == last + 1:
                db.execute(
                    "INSERT INTO registrations VALUES(?,?,?,?,?)",
                    (*pair, n, event["event_id"], payload),
                )
            elif db.execute(
                "SELECT payload FROM registrations WHERE event_id=?",
                (event["event_id"],),
            ).fetchone() != (payload,):
                raise ValueError("generation gap or conflict")
        return event["event_id"]

    def latest(self, provider, lane):
        with closing(self.connect()) as db:
            row = db.execute(
                "SELECT payload FROM registrations WHERE provider=? AND lane=? "
                "ORDER BY generation DESC LIMIT 1",
                (provider, lane),
            ).fetchone()
        return validate_event(json.loads(row[0])) if row else None

    def active(self):
        with closing(self.connect()) as db:
            db.execute("BEGIN")
            versions = db.execute("SELECT version FROM sync_protocol").fetchall()
            if versions and versions != [(1,)]:
                return
            _, latest, _ = read_journal(db)
            verified = {
                (p, lane): (n, eid)
                for p, lane, n, eid in db.execute(
                    "SELECT provider,lane,generation,event_id FROM sync_target WHERE verified=1"
                )
            }
        for key, event in latest.items():
            if versions and verified.get(key) != (
                event["generation"],
                event["event_id"],
            ):
                continue
            if event["action"] == "upsert":
                yield event

    def unresolved(self):
        """The inbox has no grants. Every active lane needs external verification."""
        for event in self.active():
            models = event.pop("models")
            reason = "trusted_checks_required"
            if (event["provider"], event["lane"]) == (META_PROVIDER, META_LANE):
                reason = "monitored_postpaid_checks_required"
            elif event["provider"] not in ROUTES:
                reason = "unsupported_route"
            elif not models:
                reason = "discovery_required"
            yield dict(event, reason=reason, model_count=len(models))

    def monitored(self):
        """The active monitored postpaid Meta lane, if registered and not revoked. Metadata only: no grant, no
        credential, no eligibility. Billing is postpaid and cost unknown until Furnace Monitor observes it."""
        for event in self.active():
            if (event["provider"], event["lane"]) == (META_PROVIDER, META_LANE):
                yield dict(
                    provider=META_PROVIDER,
                    lane=META_LANE,
                    generation=event["generation"],
                    event_id=event["event_id"],
                    model=META_MODEL,
                    billing="postpaid",
                    free=False,
                    cost_usd=None,
                    cost_status="unknown",
                    monitor="required",
                )

    def candidates(self, role, privacy, tools, now, *, readiness=None, qualifications=()):
        """Return exact controller tuples only, never issue catalog or approval signatures."""
        if type(now) is not int or privacy != "public" or tools is not True:
            return []
        readiness = readiness or {}
        proofs = tuple(qualifications)
        seen = set()
        result = []
        for event in self.active():
            provider = event["provider"]
            if provider not in ROUTES:
                continue
            ready = readiness.get((provider, event["lane"]))
            for q in proofs:
                if eligible(event, ready, q, now) and q.role == role:
                    key = (provider, q.account, q.model, q.revision, role)
                    if key in seen:
                        continue
                    seen.add(key)
                    result.append(
                        dict(
                            provider=provider,
                            account=q.account,
                            model=q.model,
                            revision=q.revision,
                            role=role,
                        )
                    )
        return result


def unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate field")
    return obj


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", required=True)
    parser.add_argument("command", choices=("accept", "unresolved"))
    args = parser.parse_args()
    try:
        inbox = Receiver(args.db)
        if args.command == "accept":
            raw = sys.stdin.buffer.read(3_000_001)
            if len(raw) > 3_000_000:
                raise ValueError("oversize")
            print(inbox.accept(json.loads(raw.decode(), object_pairs_hook=unique)))
        else:
            print(canonical(list(inbox.unresolved())))
    except (ValueError, RecursionError, OSError, sqlite3.Error):
        parser.exit(1, "receiver refused operation\n")


if __name__ == "__main__":
    main()
