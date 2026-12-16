"""Publish registry changes over an existing authenticated SSH master.

Set FURNACE_SYNC_HOST and FURNACE_SYNC_SOCKET on the publisher. The remote
peer runs the same sources under /opt/furnace/registry. Both private state
roots must contain an identical sync.epoch (64 lowercase hexadecimal digits
and one newline, mode 0600). Operators provision and verify the SSH master,
release and state pair separately. A registration never grants a route.
"""

import fcntl
import hashlib
import io
import json
import os
import re
import secrets
import selectors
import signal
import stat
import subprocess
import sys
import time
from contextlib import closing, contextmanager
from pathlib import Path

import operator_io
import reconciliation as sync
from receiver import Receiver
from registry import Registry

REMOTE = Path("/var/lib/furnace-registry")
SOURCE = Path.home() / ".local/state/furnace-portable-registry"
HERE = Path(__file__).resolve().parent
MAX = 8 * 1024 * 1024
FORMAT = "furnace-registry-v1"


def check(ok):
    if not ok:
        raise ValueError("invalid boundary")


def protected(path, mode, directory=False):
    st = path.lstat()
    check(st.st_uid == os.geteuid() and stat.S_IMODE(st.st_mode) == mode)
    check(stat.S_ISDIR(st.st_mode) if directory else stat.S_ISREG(st.st_mode) and st.st_nlink == 1)


def epoch(root):
    protected(root, 0o700, True)
    path = root / "sync.epoch"
    protected(path, 0o600)
    value = path.read_bytes()
    check(re.fullmatch(rb"[0-9a-f]{64}\n", value))
    return value[:-1].decode("ascii")


SOURCES = (
    "operator_io.py",
    "receiver.py",
    "reconciliation.py",
    "registry.py",
    "registry_sync.py",
    "research_notes.py",
)


def manifest():
    return "".join(
        f"{hashlib.sha256((HERE / name).read_bytes()).hexdigest()}  {name}\n" for name in SOURCES
    )


def release():
    return hashlib.sha256(manifest().encode("ascii")).hexdigest()


@contextmanager
def exclusive(root):
    with (root / "sync.lock").open("ab") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def bounded(argv, payload, timeout):
    check(0 < timeout <= 35 and len(payload) <= MAX + 256)
    until = time.monotonic() + timeout
    with subprocess.Popen(
        argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0
    ) as p:
        try:
            result = bytearray()
            todo = memoryview(payload)
            with selectors.DefaultSelector() as sel:
                sel.register(p.stdin, selectors.EVENT_WRITE)
                sel.register(p.stdout, selectors.EVENT_READ)
                while sel.get_map():
                    events = sel.select(until - time.monotonic())
                    if not events or time.monotonic() >= until:
                        raise TimeoutError
                    for event, _ in events:
                        if event.fileobj == p.stdin:
                            todo = todo[os.write(event.fd, todo[:4096]) :]
                            if not todo:
                                sel.unregister(event.fd)
                                p.stdin.close()
                        else:
                            data = os.read(event.fd, 65536)
                            if not data:
                                sel.unregister(event.fd)
                            result.extend(data)
                            check(len(result) <= MAX + 256)
            check(p.wait(timeout=until - time.monotonic()) == 0)
            return bytes(result)
        finally:
            if p.poll() is None:
                p.kill()


def ssh(payload, timeout):
    host = os.environ["FURNACE_SYNC_HOST"]
    check(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]*", host))
    sock = Path(os.environ["FURNACE_SYNC_SOCKET"])
    check(sock.is_absolute() and "%" not in str(sock))
    st = sock.lstat()
    check(stat.S_ISSOCK(st.st_mode) and st.st_uid == os.geteuid() and not st.st_mode & 0o077)
    # Only fixed source basenames and hexadecimal digests enter the shell.
    command = (
        "ulimit -c 0 && cd /opt/furnace/registry && "
        f"printf '%s' '{manifest()}' | /usr/bin/sha256sum -c --quiet - && "
        "exec /usr/bin/python3 -EsB registry_sync.py receive"
    )
    return bounded(
        [
            "/usr/bin/ssh",
            "-F",
            "/dev/null",
            "-T",
            "-S",
            str(sock),
            "-oBatchMode=yes",
            "-oStrictHostKeyChecking=yes",
            "-oProxyCommand=false",
            host,
            command,
        ],
        payload,
        timeout,
    )


def peer(root, wire, crypt=operator_io.system_credential):
    header, raw = wire.split(b"\n", 1)
    check(len(raw) <= MAX and len(header) < 256)
    version, pin, generation, nonce, kind = header.decode("ascii").split()
    check(version == FORMAT and pin == release() and generation == epoch(root))
    check(re.fullmatch("[0-9a-f]{64}", nonce))
    with exclusive(root):
        store = root / "sealed"
        operator_io.private_dir(store)
        receiver = Receiver(root / "receiver.sqlite")
        if kind == "probe":

            def ready(event):
                name = event["event_id"]
                path = store / (name + ".cred")
                protected(path, 0o600)
                operator_io.key_bytes(crypt("decrypt", name, path.read_bytes()))
                return True

            output = sync.remote(receiver, raw, credential_ready=ready)
        else:
            check(kind == "deliver")
            with closing(receiver.connect()) as db:
                check(
                    db.execute("select version from sync_protocol").fetchall() == [(sync.VERSION,)]
                )
            output = operator_io.receive(io.BytesIO(raw), receiver, store, crypt).encode("ascii")
    return header + b"\n" + output


def publish(root, transport=ssh):
    check(root.name == SOURCE.name and root.resolve(strict=True) == root)
    generation = epoch(root)
    end = time.monotonic() + 105

    def exchange(kind, raw):
        check(len(raw) <= MAX)
        prefix = f"{FORMAT} {release()} {generation} {secrets.token_hex(32)} {kind}\n".encode(
            "ascii"
        )
        remaining = end - time.monotonic()
        check(remaining > 0)
        reply = transport(prefix + raw, min(35, remaining))
        check(reply.startswith(prefix) and len(reply) <= MAX + len(prefix))
        return reply[len(prefix) :]

    with exclusive(root):
        db = root / "registry.sqlite"
        protected(db, 0o600)
        vault = root / "vault"
        protected(vault, 0o700, True)

        def deliver(event):
            if event["action"] == "upsert":
                protected(vault / event["event_id"], 0o600)
            return operator_io.deliver(
                event, vault, lambda data: exchange("deliver", data).decode("ascii")
            )

        return sync.tick(Registry(str(db)), lambda data: exchange("probe", data), deliver)


def summary(report):
    # No event, alias, provider response, subprocess message or exception in logs.
    return {**report, "alerts": sorted({a["reason"] for a in report["alerts"]})}


def main(mode):
    os.umask(0o077)
    signal.alarm(32 if mode == "receive" else 115)
    try:
        if mode == "receive":
            wire = sys.stdin.buffer.read(MAX + 257)
            check(len(wire) <= MAX + 256)
            sys.stdout.buffer.write(peer(REMOTE, wire))
            return 0
        if mode == "watch":
            epoch(REMOTE)
            protected(REMOTE / "receiver.sqlite", 0o600)
            report = {"alerts": sync.watch(Receiver(REMOTE / "receiver.sqlite"))}
        else:
            check(mode == "publish")
            report = publish(SOURCE)
        print(json.dumps(summary(report)))
        return int(bool(report["alerts"]))
    except Exception:
        if mode != "receive":
            print('{"alerts":["operator_check_failed"]}')
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) == 2 else "invalid"))
