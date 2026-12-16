"""Operator-only integration. Keys enter over stdin and never enter the event log."""

import fcntl
import hmac
import json
import os
import stat
import subprocess
import tempfile

from registry import canonical, make_event, private_record, validate_event

LIMIT = 16384


def private_dir(root):
    root.mkdir(mode=0o700, exist_ok=True)
    st = root.lstat()
    if (
        not stat.S_ISDIR(st.st_mode)
        or st.st_uid != os.geteuid()
        or stat.S_IMODE(st.st_mode) != 0o700
    ):
        raise PermissionError("private directory required")


def key_bytes(data):
    if not data or len(data) > LIMIT or any(x < 33 or x > 126 for x in data):
        raise ValueError("expected one nonempty ASCII API token")
    return data


def persist(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent) as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
        os.link(f.name, path)
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def intake(registry, vault, provider, lane, generation, models, key, details, *, observations=None):
    """Register one complete private record. The caller supplies a stable generation on retries."""
    if details is None or key is None:
        raise ValueError("key and account details required")
    return save(
        registry,
        vault,
        provider,
        lane,
        generation,
        models,
        key,
        details=details,
        observations=observations,
    )


def save(
    registry,
    vault,
    provider,
    lane,
    generation,
    models,
    key=None,
    *,
    details=None,
    observations=None,
):
    action = "revoke" if key is None else "upsert"
    event = make_event(provider, lane, generation, action, models)
    if type(details) is dict:
        details = details.copy()
    record = private_record(event, details)
    if observations is not None:
        from research_notes import validate_batch

        validate_batch(observations, event)
        observations = json.loads(canonical(observations))
    if key is not None:
        key_bytes(key)
        encoded = canonical(key.decode("ascii"))[1:-1]
        if (
            encoded in canonical(event)
            or (record and encoded in record)
            or (observations is not None and encoded in canonical(observations))
        ):
            raise ValueError("credential in metadata")
    private_dir(vault)
    with (vault / "writer.lock").open("ab") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        prior = registry.latest(provider, lane)
        current = prior["generation"] if prior else 0
        if generation != current + 1 and event != prior:
            raise ValueError("generation conflict")
        if key is not None:
            if prior and record is None and registry.private_account(provider, lane, current):
                raise ValueError("private notes required")
            path = vault / event["event_id"]
            if path.exists():
                if not hmac.compare_digest(path.read_bytes(), key):
                    raise ValueError("rotation requires a new generation")
            elif prior == event:
                raise ValueError("committed key missing")
            else:
                persist(path, key)
        return registry.enqueue(
            provider, lane, generation, action, models, details=details, observations=observations
        )


def deliver(event, vault, exchange):
    event = validate_event(event)
    # The SSH stream is private. Only the first line is metadata.
    key = b""
    if event["action"] == "upsert":
        private_dir(vault)
        key = key_bytes((vault / event["event_id"]).read_bytes())
    return exchange(canonical(event).encode() + b"\n" + key)


def system_credential(mode, name, data):
    return subprocess.run(
        ["/usr/bin/systemd-creds", mode, "--name=" + name, "-", "-"],
        input=data,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        check=True,
        timeout=10,
    ).stdout


def receive(stream, receiver, store, crypt=system_credential):
    line = stream.readline(4 * 1024 * 1024)
    event = validate_event(json.loads(line))
    if canonical(event).encode() + b"\n" != line:
        raise ValueError("bad frame")
    data = stream.read(LIMIT + 1)
    private_dir(store)
    with (store / "writer.lock").open("ab") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if event["action"] == "upsert":
            key_bytes(data)
            name = event["event_id"]
            path = store / (name + ".cred")
            if path.exists():
                if not hmac.compare_digest(crypt("decrypt", name, path.read_bytes()), data):
                    raise ValueError("credential generation conflict")
            else:
                sealed = crypt("encrypt", name, data)
                if not sealed or not hmac.compare_digest(crypt("decrypt", name, sealed), data):
                    raise ValueError("credential verification failed")
                persist(path, sealed)
        elif data:
            raise ValueError("unexpected revoke payload")
        return receiver.accept(event)
