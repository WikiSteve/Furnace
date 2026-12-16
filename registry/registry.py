"""Private account inventory and durable, credential-free change events."""

import argparse
import hashlib
import json
import os
import re
import sqlite3
from contextlib import closing, contextmanager

NAME = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
MODEL = re.compile(r"[A-Za-z0-9@~][A-Za-z0-9_:@./()~-]{0,254}")
SENSITIVE = re.compile(
    r"(^|/)(sk[-_]|gh[pousr]_|github_pat_|AIza|AKIA|xox[baprs]-|"
    r"(api[-_]?key|bearer|secret|password|token)[-_]|eyJ[\w-]+\.)",
    re.I,
)
FIELDS = {"event_id", "provider", "lane", "generation", "action", "models"}


EXCLUDED = frozenset({"meta", "direct-meta", "meta-direct"})
META_PROVIDER, META_LANE, META_MODEL = "meta", "monitored", "muse-ember-1.1"


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def check_name(value):
    if type(value) is not str or not NAME.fullmatch(value) or SENSITIVE.search(value):
        raise ValueError("invalid opaque name")
    if value in EXCLUDED:
        raise ValueError("excluded route")
    return value


def is_meta(provider, lane):
    return provider == META_PROVIDER and lane == META_LANE


def check_pair(provider, lane):
    """(provider, lane) for registration events and heads: opaque names, or exactly the monitored Meta lane."""
    if is_meta(provider, lane):
        return provider, lane
    return check_name(provider), check_name(lane)


def check_meta_models(action, models):
    if type(models) is not list or models != ([META_MODEL] if action == "upsert" else []):
        raise ValueError("meta lane carries exactly " + META_MODEL)


POSTPAID = re.compile(r"\bpostpaid\b", re.I)
FREE_CLAIM = re.compile(
    r"\bfree\b|\bno[- ]?cost\b|\bzero[- ]?(?:cost|rate|price)\b|\$\s*0(?:\.0+)?\b(?!\.\d)|"
    r"\b0(?:\.0+)?\s*(?:usd|\$)",
    re.I,
)


def check_meta_details(details):
    """Monitored postpaid: pricing must say postpaid and must never claim free or zero cost."""
    if not POSTPAID.search(details["pricing"]) or any(
        FREE_CLAIM.search(details[k]) for k in ("pricing", "plan", "quota", "notes")
    ):
        raise ValueError("meta lane requires postpaid, never-free account notes")


def slug(label):
    if type(label) is not str or not label.isascii():
        raise ValueError("invalid inventory label")
    return check_name(re.sub(" +", "-", label.strip().lower()))


def model_ids(models):
    if type(models) is not list or len(models) > 10000:
        raise ValueError("expected a bounded model list")
    for item in models:
        if (
            type(item) is not str
            or not MODEL.fullmatch(item)
            or SENSITIVE.search(item)
            or ":/" in item
            or re.search(r"@(?![0-9]+$)[^/]*\.", item)
            or item.startswith(("etc/", "home/", "root/", "tmp/", "var/", "usr/"))
            or any(part in {"", ".", ".."} for part in item.split("/"))
        ):
            raise ValueError("invalid model identifier")
    return sorted(set(models))


def make_event(provider, lane, generation, action, models):
    if type(generation) is not int or not 1 <= generation <= 2**63 - 1:
        raise ValueError("invalid generation")
    if action not in ("upsert", "revoke") or (action == "revoke" and models):
        raise ValueError("invalid action or revoke payload")
    provider, lane = check_pair(provider, lane)
    if is_meta(provider, lane):
        check_meta_models(action, models)
    data = dict(
        provider=provider,
        lane=lane,
        generation=generation,
        action=action,
        models=model_ids(models),
    )
    data["event_id"] = hashlib.sha256(canonical(data).encode()).hexdigest()
    return data


def validate_event(event):
    if type(event) is not dict or event.keys() != FIELDS:
        raise ValueError("invalid event fields")
    expected = make_event(**{k: v for k, v in event.items() if k != "event_id"})
    if event != expected:
        raise ValueError("noncanonical event or wrong digest")
    return expected


NOTE_FIELDS = {
    "account",
    "login_method",
    "plan",
    "quota",
    "pricing",
    "expires_at",
    "notes",
}


def private_record(event, details):
    monitored = is_meta(event["provider"], event["lane"]) and event["action"] == "upsert"
    if details is None and not monitored:
        return None
    if type(details) is not dict or details.keys() != NOTE_FIELDS:
        raise ValueError("invalid private account fields")
    expiry = details["expires_at"]
    if expiry is not None and (type(expiry) is not int or not 0 < expiry <= 253402300799):
        raise ValueError("expected UTC epoch seconds or null")
    for field in NOTE_FIELDS - {"expires_at"}:
        value = details[field]
        if (
            type(value) is not str
            or not value.strip()
            or len(value) > 4096
            or "\0" in value
            or SENSITIVE.search(value)
        ):
            raise ValueError("invalid private account text")
    if monitored:
        check_meta_details(details)
    return canonical(
        dict(
            details,
            secret_ref=event["event_id"] if event["action"] == "upsert" else None,
        )
    )


SCHEMA = """
CREATE TABLE IF NOT EXISTS inventory (
 provider TEXT, lane TEXT, generation INTEGER NOT NULL,
 status TEXT NOT NULL CHECK(status IN ('unqualified','revoked')),
 PRIMARY KEY(provider,lane)
);
CREATE TABLE IF NOT EXISTS account_notes (
 provider TEXT NOT NULL, lane TEXT NOT NULL, generation INTEGER NOT NULL,
 record TEXT NOT NULL, PRIMARY KEY(provider,lane,generation),
 FOREIGN KEY(provider,lane,generation) REFERENCES outbox(provider,lane,generation)
);
CREATE TABLE IF NOT EXISTS models (
 provider TEXT, lane TEXT, model TEXT, PRIMARY KEY(provider,lane,model),
 FOREIGN KEY(provider,lane) REFERENCES inventory
);
CREATE TABLE IF NOT EXISTS catalog (
 provider TEXT, lane TEXT, snapshot TEXT NOT NULL,
 PRIMARY KEY(provider,lane), FOREIGN KEY(provider,lane) REFERENCES inventory
);
CREATE TABLE IF NOT EXISTS outbox (
 seq INTEGER PRIMARY KEY, event_id TEXT UNIQUE NOT NULL,
 provider TEXT, lane TEXT, generation INTEGER NOT NULL,
 payload TEXT NOT NULL, acked INTEGER NOT NULL DEFAULT 0,
 UNIQUE(provider,lane,generation), FOREIGN KEY(provider,lane) REFERENCES inventory
);
"""


class Registry:
    def __init__(self, path):
        self.path = os.fspath(path)
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            os.fchmod(fd, 0o600)
        finally:
            os.close(fd)
        with closing(self._connect()) as db:
            db.executescript(SCHEMA)

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=15)
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA synchronous=FULL")
        return db

    @contextmanager
    def _write(self):
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            yield db

    @staticmethod
    def _replace(db, provider, lane, generation, status, models):
        db.execute(
            """INSERT INTO inventory VALUES (?,?,?,?)
                   ON CONFLICT(provider,lane) DO UPDATE SET
                   generation=excluded.generation, status=excluded.status""",
            (provider, lane, generation, status),
        )
        db.execute("DELETE FROM models WHERE provider=? AND lane=?", (provider, lane))
        db.executemany(
            "INSERT INTO models VALUES (?,?,?)",
            ((provider, lane, model) for model in models),
        )

    def import_matrix(self, rows):
        if type(rows) is not list:
            raise ValueError("expected inventory list")
        seen = set()
        count = 0
        with self._write() as db:
            for row in rows:
                key = slug(row["provider"]), slug(row["lane"])
                if key in seen:
                    raise ValueError("duplicate inventory lane")
                seen.add(key)
                ids = model_ids([m["id"] for m in row.get("models", [])])
                count += len(ids)
                old = db.execute(
                    "SELECT snapshot FROM catalog WHERE provider=? AND lane=?", key
                ).fetchone()
                if old:
                    prior = json.loads(old[0])
                    if any(row[k] != prior[k] for k in ("provider", "lane")):
                        raise ValueError("inventory label collision")
                current = db.execute(
                    "SELECT generation FROM inventory WHERE provider=? AND lane=?", key
                ).fetchone()
                if not current or current[0] == 0:
                    self._replace(db, *key, 0, "unqualified", ids)
                db.execute(
                    "INSERT OR REPLACE INTO catalog VALUES (?,?,?)",
                    (*key, canonical(row)),
                )
        return {"lanes": len(seen), "models": count}

    def enqueue(
        self,
        provider,
        lane,
        generation,
        action,
        models,
        *,
        details=None,
        observations=None,
    ):
        event = make_event(provider, lane, generation, action, models)
        record = private_record(event, details)
        key = provider, lane
        with self._write() as db:
            existing = db.execute(
                """SELECT event_id FROM outbox
                                  WHERE provider=? AND lane=? AND generation=?""",
                (*key, generation),
            ).fetchone()
            latest_note = db.execute(
                """SELECT generation,record FROM account_notes
                                      WHERE provider=? AND lane=? ORDER BY generation DESC LIMIT 1""",
                key,
            ).fetchone()
            if latest_note and record is None:
                if action != "revoke":
                    raise ValueError("private notes required")
                record = canonical(dict(json.loads(latest_note[1]), secret_ref=None))
            if existing:
                if existing[0] != event["event_id"]:
                    raise ValueError("conflicting generation")
                if record is not None and latest_note != (generation, record):
                    raise ValueError("conflicting private details")
                if (
                    observations is not None
                    or db.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='research_link'"
                    ).fetchone()
                ):
                    from research_notes import attach

                    attach(
                        db,
                        event,
                        [] if observations is None else observations,
                        existing=True,
                    )
                return event
            current = db.execute(
                "SELECT generation FROM inventory WHERE provider=? AND lane=?", key
            ).fetchone()
            if generation != (current[0] if current else 0) + 1:
                raise ValueError("generation gap")
            status = "revoked" if action == "revoke" else "unqualified"
            self._replace(db, *key, generation, status, event["models"])
            db.execute(
                """INSERT INTO outbox(event_id,provider,lane,generation,payload)
                       VALUES (?,?,?,?,?)""",
                (event["event_id"], *key, generation, canonical(event)),
            )
            if record is not None:
                db.execute(
                    "INSERT INTO account_notes VALUES (?,?,?,?)",
                    (*key, generation, record),
                )
            if observations is not None:
                from research_notes import attach

                attach(db, event, observations, existing=False)
        return event

    def private_account(self, provider, lane, generation):
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT record FROM account_notes WHERE provider=? AND lane=? AND generation=?",
                (provider, lane, generation),
            ).fetchone()
        return json.loads(row[0]) if row else None

    def latest(self, provider, lane):
        with closing(self._connect()) as db:
            row = db.execute(
                """SELECT payload FROM outbox WHERE provider=? AND lane=?
                              ORDER BY generation DESC LIMIT 1""",
                check_pair(provider, lane),
            ).fetchone()
            return validate_event(json.loads(row[0])) if row else None

    def pending(self):
        with closing(self._connect()) as db:
            return [
                validate_event(json.loads(row[0]))
                for row in db.execute("SELECT payload FROM outbox WHERE acked=0 ORDER BY seq")
            ]

    def ack(self, event_id):
        with self._write() as db:
            if not db.execute("UPDATE outbox SET acked=1 WHERE event_id=?", (event_id,)).rowcount:
                raise ValueError("unknown event")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("database")
    parser.add_argument("matrix")
    args = parser.parse_args()
    with open(args.matrix, encoding="utf-8") as source:
        print(canonical(Registry(args.database).import_matrix(json.load(source))))
