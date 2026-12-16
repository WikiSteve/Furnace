"""Advisory evidence in the local registry. Never loads a URI or creates eligibility."""

import argparse
import hashlib
import json
import re
import time
from contextlib import closing
from pathlib import Path
from urllib.parse import urlsplit

from registry import Registry, canonical, check_name, model_ids, validate_event

FIELDS = {
    "provider",
    "model",
    "source",
    "source_url",
    "observed_at",
    "valid_until",
    "status",
    "note",
}
SOURCES = {"official_docs", "official_catalog", "provider_status", "public_report", "public_trial"}
STATUSES = {
    "discovered",
    "advertised_free",
    "trial",
    "quota_shared",
    "quota_unknown",
    "withdrawn",
    "rate_limited",
    "unavailable",
    "price_unknown",
    "conflict",
}
HOST = re.compile(r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}")
PRIVATE = re.compile(
    r"@|\b(?:bearer|password|secret|authorization|api[_ -]?key)\s*[:= ]\S|"
    r"\b(?:sk[-_]|github_pat_|gh[pousr]_|AIza|AKIA|xox[baprs]-|eyJ[\w-]+\.)|"
    r"\b[a-f0-9]{32,}\b",
    re.I,
)


def _require(ok):
    if not ok:
        raise ValueError("invalid research observation")


def _check_note(item, now):
    _require(type(item) is dict and item.keys() == FIELDS)
    check_name(item["provider"])
    if item["model"] is not None:
        model_ids([item["model"]])
    _require(type(item["source"]) is str and item["source"] in SOURCES)
    _require(type(item["status"]) is str and item["status"] in STATUSES)
    start, end = item["observed_at"], item["valid_until"]
    _require(type(start) is int and type(end) is int and 0 < start <= now and start < end < 2**63)
    url = item["source_url"]
    _require(
        type(url) is str
        and 0 < len(url) <= 1024
        and url.isascii()
        and re.fullmatch(r"https://[a-z0-9.-]+(?:/[A-Za-z0-9_/.:~-]*)?", url)
    )
    origin = urlsplit(url)
    _require(
        HOST.fullmatch(origin.netloc)
        and not origin.netloc.endswith((".local", ".internal", ".localhost"))
        and not set(origin.path.split("/")) & {".", ".."}
        and not PRIVATE.search(url)
    )
    note = item["note"]
    _require(
        type(note) is str
        and note == note.strip()
        and note.isprintable()
        and 0 < len(note) <= 1024
        and not PRIVATE.search(note)
    )


def validate_batch(observations, event=None):
    """Validate evidence before any secret write. Empty list explicitly means none."""
    _require(type(observations) is list and len(observations) <= 1000)
    if event is not None:
        validate_event(event)
    now = int(time.time())
    seen = set()
    for item in observations:
        _check_note(item, now)
        if event is not None:
            _require(
                item["provider"] == event["provider"]
                and (item["model"] is None or item["model"] in event["models"])
            )
        record = canonical(item)
        _require(record not in seen)
        seen.add(record)
    return observations


def _schema(db):
    # executescript() would commit the registry's active writer transaction.
    db.execute("""CREATE TABLE IF NOT EXISTS research_observation(
       id TEXT PRIMARY KEY,provider TEXT NOT NULL,model TEXT,observed INTEGER NOT NULL,
       expires INTEGER NOT NULL,record TEXT NOT NULL)""")
    db.execute("""CREATE TABLE IF NOT EXISTS research_link(
       event TEXT REFERENCES outbox(event_id), observation TEXT REFERENCES research_observation(id),
       PRIMARY KEY(event,observation))""")
    db.execute(
        "CREATE INDEX IF NOT EXISTS research_scope ON research_observation(provider,model,observed)"
    )


def _store(db, observations, event=None, existing=False):
    _require(db.in_transaction and type(existing) is bool)
    validate_batch(observations, event)
    _schema(db)
    records = {hashlib.sha256(canonical(o).encode()).hexdigest(): o for o in observations}
    if event is not None:
        row = db.execute(
            "SELECT payload FROM outbox WHERE event_id=?", (event["event_id"],)
        ).fetchone()
        _require(row == (canonical(event),))
        linked = {
            r[0]
            for r in db.execute(
                "SELECT observation FROM research_link WHERE event=?", (event["event_id"],)
            )
        }
        _require(linked == (set(records) if existing else set()))
    for key, o in records.items():
        row = (key, o["provider"], o["model"], o["observed_at"], o["valid_until"], canonical(o))
        if not existing:
            db.execute(
                "INSERT INTO research_observation VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING",
                row,
            )
        _require(
            db.execute("SELECT * FROM research_observation WHERE id=?", (key,)).fetchone() == row
        )
        if event is not None and not existing:
            db.execute("INSERT INTO research_link VALUES(?,?)", (event["event_id"], key))
    return sorted(records)


def attach(db, event, observations, *, existing):
    """Caller owns the same SQLite transaction as Registry.enqueue."""
    _require(event is not None)
    return _store(db, observations, event, existing)


def discover(registry, observations):
    """Append vetted public notes even for a provider with no key or lane."""
    with registry._write() as db:
        return _store(db, observations)


def history(registry, provider, *, model=None, at=None):
    """Keep all contradictory/expired observations visible. Never infer a winner."""
    check_name(provider)
    if model is not None:
        model_ids([model])
    at = int(time.time()) if at is None else at
    _require(type(at) is int and 0 < at < 2**63)
    with closing(registry._connect()) as db:
        db.execute("PRAGMA query_only=ON")
        if not db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='research_observation'"
        ).fetchone():
            return []
        rows = db.execute(
            """SELECT * FROM research_observation WHERE provider=? AND observed<=?
            AND (? IS NULL OR model IS NULL OR model=?) ORDER BY observed DESC,id""",
            (provider, at, model, model),
        )
        result = []
        for key, p, m, start, end, raw in rows:
            item = json.loads(raw)
            _check_note(item, int(time.time()))
            _require(
                hashlib.sha256(raw.encode()).hexdigest() == key
                and canonical(item) == raw
                and (p, m, start, end)
                == (item["provider"], item["model"], item["observed_at"], item["valid_until"])
            )
            result.append(
                dict(id=key, observation=item, fresh=start <= at < end, advisory_only=True)
            )
        return result


def _unique(pairs):
    obj = dict(pairs)
    _require(len(obj) == len(pairs))
    return obj


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("registry")
    args = parser.add_mutually_exclusive_group(required=True)
    args.add_argument("--append", type=Path)
    args.add_argument("--history")
    parser.add_argument("--model")
    opts = parser.parse_args()
    if opts.append:
        _require(opts.model is None and opts.append.stat().st_size <= 4 * 1024 * 1024)
        rows = json.loads(opts.append.read_text(encoding="utf8"), object_pairs_hook=_unique)
        print(canonical(discover(Registry(opts.registry), rows)))
    else:
        print(canonical(history(Registry(opts.registry), opts.history, model=opts.model)))
