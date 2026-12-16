"""Metadata reconciliation over an independently authenticated channel.

One registry owns all lanes of one receiver. Operator delivery is separate.
No key material, model names, provider replies or exceptions are logged.
"""

import hashlib
import json
import re
import secrets
import time
from collections import defaultdict
from contextlib import closing

from receiver import MAX_EVENTS, canonical, checked, read_journal, unique
from registry import check_pair

VERSION = 1
FRESH_SECONDS = 60
ACTIONS = {
    "heartbeat_stale": "Check the source sync timer, network and last successful authenticated exchange.",
    "head_pending": "Deliver outstanding generations before considering this lane for admission.",
    "source_invalid": "Repair the source history before sending.",
    "peer_unavailable": "Restore the authenticated transport and run another reconciliation.",
    "version_skew": "Install matching reconciliation versions on both hosts.",
    "stale_reply": "Check peer clocks, transport delay and response binding.",
    "peer_invalid": "Check receiver journal integrity and the authenticated channel.",
    "peer_ahead": "Recover the missing authoritative source history. Do not overwrite the peer.",
    "prefix_conflict": "Freeze this lane and compare both immutable histories.",
    "acked_missing": "Restore the acknowledged peer journal. Do not replay acknowledged changes.",
    "delivery_unconfirmed": "Reconcile the same pending event on the next tick before advancing.",
    "credential_unverified": "Verify the current sealed credential with the operator.",
    "source_changed": "Refresh the intended head on the next tick.",
}


class Refuse(ValueError):
    pass


def require(condition, reason="peer_invalid"):
    if not condition:
        raise Refuse(reason)


def identifier(value):
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value) is not None


def source(registry):
    lanes = defaultdict(list)
    with closing(registry._connect()) as db:
        db.execute("BEGIN")
        for row in db.execute(
            """SELECT provider,lane,generation,event_id,payload,acked
                                  FROM outbox ORDER BY seq LIMIT ?""",
            (MAX_EVENTS + 1,),
        ):
            event = checked(row[:-1])
            history = lanes[row[:2]]
            require(row[2] == len(history) + 1 and row[-1] in (0, 1))
            history.append((event, row[-1]))
        require(sum(map(len, lanes.values())) <= MAX_EVENTS)
        inventory = {
            (provider, lane): (n, status)
            for provider, lane, n, status in db.execute(
                "SELECT provider,lane,generation,status FROM inventory WHERE generation>0"
            )
        }
        require(
            inventory
            == {
                k: (
                    len(h),
                    "revoked" if h[-1][0]["action"] == "revoke" else "unqualified",
                )
                for k, h in lanes.items()
            }
        )
    return dict(lanes)


def fingerprint(ids):
    return hashlib.sha256(canonical(ids).encode()).hexdigest()


def challenge(lanes, clock):
    heads = [
        [
            provider,
            lane,
            len(history),
            history[-1][0]["event_id"],
            fingerprint([e["event_id"] for e, _ in history]),
            all(acked for _, acked in history),
        ]
        for (provider, lane), history in sorted(lanes.items())
    ]
    return dict(version=VERSION, nonce=secrets.token_hex(32), at=int(clock()), heads=heads)


def parse_head(row):
    require(type(row) is list and len(row) == 4)
    provider, lane, n, eid = row
    require(type(n) is int and 1 <= n <= MAX_EVENTS and identifier(eid))
    return check_pair(provider, lane), (n, eid)


def exchange(receiver, request, *, credential_ready, clock=time.time):
    """Run on the receiver, only after authenticating the sole source.

    Fence newer desired heads before delivery. Hold earlier generations even
    if the incoming revoke is still behind an undelivered intermediate entry.
    """
    require(type(request) is dict and set(request) == {"version", "nonce", "at", "heads"})
    require(
        type(request["version"]) is int and request["version"] == VERSION,
        "version_skew",
    )
    require(
        identifier(request["nonce"])
        and type(request["at"]) is int
        and abs(int(clock()) - request["at"]) <= FRESH_SECONDS,
        "stale_reply",
    )
    require(type(request["heads"]) is list and len(request["heads"]) <= MAX_EVENTS)
    desired = {}
    chains = {}
    confirmed = {}
    for row in request["heads"]:
        require(type(row) is list and len(row) == 6 and identifier(row[4]) and type(row[5]) is bool)
        pair, target = parse_head(row[:4])
        desired[pair] = target
        chains[pair] = row[4]
        confirmed[pair] = row[5]
    require(len(desired) == len(request["heads"]))
    with closing(receiver.connect()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        require(
            db.execute("SELECT version FROM sync_protocol").fetchall() in ([], [(VERSION,)]),
            "version_skew",
        )
        db.execute("INSERT OR IGNORE INTO sync_protocol VALUES(?)", (VERSION,))
        old = {
            (provider, lane): (n, eid)
            for provider, lane, n, eid in db.execute(
                "SELECT provider,lane,generation,event_id FROM sync_target"
            )
        }
        for key, (number, eid) in desired.items():
            if number > old.get(key, (0, None))[0]:
                db.execute(
                    "INSERT OR REPLACE INTO sync_target VALUES(?,?,?,?,0)",
                    (*key, number, eid),
                )
        for key, prior in old.items():
            if desired.get(key) != prior or not confirmed[key]:
                db.execute("UPDATE sync_target SET verified=0 WHERE provider=? AND lane=?", key)
    # This separate transaction leaves prior intended heads fenced if reading
    # a damaged journal fails, or the credential checker never returns.
    with closing(receiver.connect()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        histories, latest, damaged = read_journal(db)
        if damaged:
            # Persist only affected holds before notifying the caller. Raising
            # inside an uncommitted transaction would restore stale approvals.
            db.executemany("UPDATE sync_target SET verified=0 WHERE provider=? AND lane=?", damaged)
            db.commit()
            raise Refuse("peer_invalid")
        targets = {
            (provider, lane): (n, eid)
            for provider, lane, n, eid in db.execute(
                "SELECT provider,lane,generation,event_id FROM sync_target"
            )
        }
        db.execute("UPDATE sync_target SET verified=0")
        db.execute(
            "CREATE TABLE IF NOT EXISTS sync_seen(id INTEGER PRIMARY KEY,at INTEGER NOT NULL)"
        )
        db.execute("INSERT OR REPLACE INTO sync_seen VALUES(1,?)", (int(clock()),))
        result = []
        for key in sorted(set(histories) | targets.keys()):
            ids = histories[key]
            head = targets.get(key)
            verified = False
            if (
                ids
                and head
                and desired.get(key) == head == (len(ids), ids[-1])
                and fingerprint(ids) == chains[key]
            ):
                try:
                    verified = (
                        latest[key]["action"] == "revoke" or credential_ready(latest[key]) is True
                    )
                except Exception:
                    verified = False
                if verified and confirmed[key]:
                    db.execute(
                        "UPDATE sync_target SET verified=1 WHERE provider=? AND lane=?",
                        key,
                    )
            result.append([*key, list(head) if head else None, ids, verified])
    return dict(version=VERSION, nonce=request["nonce"], at=int(clock()), lanes=result)


def readback(lanes, probe, clock):
    packet = challenge(lanes, clock)
    nonce = packet["nonce"]
    try:
        response = probe(packet)
    except Refuse:
        raise
    except Exception:
        raise Refuse("peer_unavailable") from None
    require(
        type(response) is dict
        and type(response.get("version")) is int
        and response["version"] == VERSION,
        "version_skew",
    )
    require(set(response) == {"version", "nonce", "at", "lanes"})
    require(
        response["nonce"] == nonce
        and type(response["at"]) is int
        and abs(int(clock()) - response["at"]) <= FRESH_SECONDS,
        "stale_reply",
    )
    require(type(response["lanes"]) is list and len(response["lanes"]) <= MAX_EVENTS)
    result = {}
    total = 0
    for row in response["lanes"]:
        require(type(row) is list and len(row) == 5)
        provider, lane, head, ids, verified = row
        key = check_pair(provider, lane)
        require(key not in result and type(verified) is bool and type(ids) is list)
        total += len(ids)
        require(total <= MAX_EVENTS and all(identifier(i) for i in ids))
        if head is not None:
            require(type(head) is list)
            parse_head([provider, lane, *head])
        result[key] = (head, ids, verified)
    require(lanes.keys() <= result.keys())
    return result


def compare(history, row):
    head, ids, verified = row
    if not history or not head or head[0] > len(history) or len(ids) > len(history):
        return "peer_ahead"
    if head != [len(history), history[-1][0]["event_id"]] or ids != [
        e["event_id"] for e, _ in history[: len(ids)]
    ]:
        return "prefix_conflict"
    if any(acked for _, acked in history[len(ids) :]):
        return "acked_missing"
    if len(ids) == len(history) and not verified:
        return "credential_unverified"
    if len(ids) < len(history) and verified:
        return "peer_invalid"


def reconcile(registry, probe, deliver, *, clock=time.time):
    """Bounded snapshot, one attempt per pending event per invocation.

    probe and deliver must use the same authenticated peer. Lost ACKs still
    require an exact duplicate receipt, since event IDs exclude key bytes.
    """
    report = dict(acked=0, converged=0, revoked=0, alerts=[])

    def alert(reason, key=None):
        row = dict(reason=reason, action=ACTIONS[reason])
        if key:
            row.update(provider=key[0], lane=key[1])
        if row not in report["alerts"]:
            report["alerts"].append(row)

    try:
        lanes = source(registry)
    except Exception:
        alert("source_invalid")
        return report
    try:
        peer = readback(lanes, probe, clock)
        for key in sorted(peer):
            history = lanes.get(key)
            reason = compare(history, peer[key])
            if reason:
                alert(reason, key)
                continue
            for event, acked in history:
                if acked:
                    continue
                if registry.latest(*key) != history[-1][0]:
                    break
                try:
                    receipt = deliver(event.copy())
                    require(type(receipt) is str and receipt == event["event_id"])
                except Exception:
                    alert("delivery_unconfirmed", key)
                    break
                peer = readback(lanes, probe, clock)
                reason = compare(history, peer[key])
                if reason or len(peer[key][1]) < event["generation"]:
                    alert(reason or "delivery_unconfirmed", key)
                    break
                registry.ack(event["event_id"])
                report["acked"] += 1
        # Keep a delivered head unavailable until exact ACK is durable on the source.
        final = source(registry)
        if final != lanes:
            peer = readback(final, probe, clock)
        if [r[:5] for r in challenge(final, clock)["heads"]] != [
            r[:5] for r in challenge(lanes, clock)["heads"]
        ]:
            alert("source_changed")
            return report
        for key, history in final.items():
            reason = compare(history, peer[key])
            if reason:
                alert(reason, key)
            elif all(acked for _, acked in history):
                report["converged"] += 1
                if history[-1][0]["action"] == "revoke":
                    report["revoked"] += 1
    except Refuse as exc:
        code = exc.args[0] if exc.args else ""
        alert(code if type(code) is str and code in ACTIONS else "peer_invalid")
    except Exception:
        alert("peer_invalid")
    return report


def watch(receiver, *, clock=time.time, max_age=1800):
    """Observe a stale sync separately from free-route qualification expiry.

    Disconnected source hosts never revoke a working remote account implicitly.
    """
    alerts = []

    def alert(reason, **labels):
        alerts.append(dict(reason=reason, action=ACTIONS[reason], **labels))

    now = int(clock())
    require(type(max_age) is int and max_age > 0)
    with closing(receiver.connect()) as db:
        db.execute("BEGIN")
        if db.execute("SELECT version FROM sync_protocol").fetchall() != [(VERSION,)]:
            alert("version_skew")
            return alerts
        found = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='sync_seen'"
        ).fetchone()
        last = db.execute("SELECT at FROM sync_seen WHERE id=1").fetchone() if found else None
        if not last or type(last[0]) is not int or not 0 <= now - last[0] <= max_age:
            alert("heartbeat_stale")
        _, latest, damaged = read_journal(db)
        if damaged:
            alert("peer_invalid")
        for provider, lane, generation, event_id, verified in db.execute(
            "SELECT provider,lane,generation,event_id,verified FROM sync_target ORDER BY provider,lane"
        ):
            event = latest.get((provider, lane))
            if (
                verified != 1
                or not event
                or (generation, event_id) != (event["generation"], event["event_id"])
            ):
                check_pair(provider, lane)
                alert("head_pending", provider=provider, lane=lane)
    return alerts


def frame(obj):
    wire = canonical(obj).encode("ascii") + b"\n"
    require(len(wire) <= 8 * 1024 * 1024)
    return wire


def parse(data):
    require(type(data) is bytes and len(data) <= 8 * 1024 * 1024)
    obj = json.loads(data, object_pairs_hook=unique)
    require(frame(obj) == data)
    return obj


def remote(receiver, data, *, credential_ready, clock=time.time):
    """Separate metadata-only frame on the authenticated operator channel."""
    return frame(exchange(receiver, parse(data), credential_ready=credential_ready, clock=clock))


def tick(registry, request, deliver, *, clock=time.time):
    """Bind the readback channel. deliver is the existing operator_io path."""

    def probe(packet):
        response = request(frame(packet))
        try:
            return parse(response)
        except Exception:
            raise Refuse("peer_invalid") from None

    return reconcile(registry, probe, deliver, clock=clock)
