import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import operator_io as op
import registry_sync as w
from receiver import Qualification, Ready, Receiver


class Trial(unittest.TestCase):
    def setUp(self):
        parent = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.src = parent.resolve() / "furnace-portable-registry"
        self.dst = parent / "dst"
        for root in (self.src, self.dst):
            root.mkdir(mode=0o700)
            self.write_epoch(root)
        self.reg = w.Registry(self.src / "registry.sqlite")
        self.e = self.save(1)
        self.transport = []

    def write_epoch(self, root, c="a"):
        ep = root / "sync.epoch"
        ep.write_text(c * 64 + "\n")
        ep.chmod(0o600)

    def save(self, n, revoke=False):
        return op.save(
            self.reg,
            self.src / "vault",
            "tokenharbor",
            "first",
            n,
            [] if revoke else ["example:free"],
            None if revoke else b"synthetic-fixture-%d" % n,
        )

    def send(self, data, timeout):
        self.assertTrue(0 < timeout <= 35)
        self.transport.append(data.split(b"\n")[0].split()[-1])
        return w.peer(self.dst, data, lambda mode, name, b: b[::-1])

    def runone(self, send=None):
        return w.publish(self.src, send or self.send)

    def active(self):
        return list(Receiver(self.dst / "receiver.sqlite").active())

    def test_reopen(self):
        self.save(2)
        self.assertEqual(self.runone()["acked"], 2)
        self.assertEqual(self.runone()["converged"], 1)
        self.assertEqual(self.transport.count(b"deliver"), 2)
        self.assertEqual(self.active()[0]["generation"], 2)

    def test_lost_ack(self):
        def drop(d, t):
            reply = self.send(d, t)
            if self.transport[-1] == b"deliver":
                raise TimeoutError
            return reply

        self.assertEqual(self.runone(drop)["acked"], 0)
        self.assertFalse(self.active())
        self.assertEqual(self.runone()["acked"], 1)
        self.assertEqual(len(list((self.dst / "sealed").glob("*.cred"))), 1)

    def test_revocation(self):
        self.runone()
        self.save(2)
        self.save(3, True)

        def stop(d, t):
            if b" deliver\n" in d:
                raise ConnectionError
            return self.send(d, t)

        self.assertEqual(self.runone(stop)["acked"], 0)
        self.assertFalse(self.active())
        self.assertEqual(self.runone()["revoked"], 1)
        self.assertFalse(self.active())

    def test_wrong_epoch(self):
        self.write_epoch(self.dst, "b")
        self.assertEqual(self.runone()["acked"], 0)
        self.assertEqual(self.transport, [b"probe"])

    def test_unsafe_key(self):
        (self.src / "vault" / self.e["event_id"]).chmod(0o644)
        self.assertEqual(self.runone()["acked"], 0)
        self.assertNotIn(b"deliver", self.transport)

    def test_no_credential(self):
        self.runone()
        next((self.dst / "sealed").glob("*.cred")).unlink()
        self.assertIn("credential_unverified", w.summary(self.runone())["alerts"])
        self.assertFalse(self.active())

    def test_rolled_response(self):
        reply = []

        def old(d, t):
            reply.append(self.send(d, t))
            return reply[0]

        self.assertEqual(self.runone(old)["acked"], 0)
        self.assertFalse(self.active())
        self.assertEqual(self.runone()["acked"], 1)

    def test_release_mismatch(self):
        def changed(d, t):
            return self.send(d.replace(w.release().encode(), b"0" * 64), t)

        self.assertEqual(self.runone(changed)["acked"], 0)
        self.assertEqual(self.transport, [b"probe"])
        self.assertFalse((self.dst / "receiver.sqlite").exists())

    def test_lock(self):
        with w.exclusive(self.src):
            self.assertRaises(BlockingIOError, self.runone)
        with w.exclusive(self.dst):
            self.assertEqual(self.runone()["acked"], 0)
        self.assertEqual(self.runone()["acked"], 1)

    def test_quota(self):
        self.runone()
        r = Receiver(self.dst / "receiver.sqlite")
        e = self.e["event_id"]
        a = Ready(e, "main", 1000, True, 1)
        q = Qualification(
            e, "main", "example:free", "r1", 1000, "lead", "public", True, True, False, "responses"
        )

        def ok(ready, now=1000):
            return list(
                r.candidates(
                    "lead",
                    "public",
                    True,
                    now,
                    readiness={("tokenharbor", "first"): ready},
                    qualifications=[q],
                )
            )

        self.assertTrue(ok(a))
        self.assertFalse(ok(a, 2000))
        self.assertFalse(ok(replace(a, quota=0, settled_zero_at=1000)))
        self.assertFalse(ok(replace(a, quota=None)))
        self.assertFalse(ok(replace(a, quota=False)))
        self.save(2)
        self.runone()
        self.assertFalse(ok(a))

    def test_subprocess(self):
        def run(script, t=2):
            return w.bounded([sys.executable, "-IB", "-c", script], b"x" * 100000, t)

        self.assertEqual(run("import sys; print(len(sys.stdin.buffer.read()))"), b"100000\n")
        self.assertRaises(TimeoutError, run, "import time;time.sleep(30)", 0.05)
        with patch.object(w, "MAX", 100000):
            self.assertRaises(ValueError, run, "import sys; sys.stdout.write('x'*120000)")

    def test_operator_log(self):
        out = io.StringIO()
        with (
            patch.object(w, "publish", side_effect=Exception("synthetic-fixture")),
            patch.object(w.signal, "alarm"),
            redirect_stdout(out),
        ):
            self.assertEqual(w.main("publish"), 1)
        self.assertEqual(json.loads(out.getvalue()), {"alerts": ["operator_check_failed"]})
        self.assertNotIn("tokenharbor", json.dumps(w.summary(self.runone())))

    def test_exact_ssh(self):
        with (
            patch.dict(
                os.environ,
                FURNACE_SYNC_HOST="peer.invalid",
                FURNACE_SYNC_SOCKET="/run/example.sock",
            ),
            patch.object(
                w.Path,
                "lstat",
                return_value=type("S", (), {"st_mode": 0o140600, "st_uid": os.geteuid()})(),
            ),
            patch.object(w, "bounded", return_value=b"") as call,
        ):
            w.ssh(b"fixture", 1)
        cmd = call.call_args.args[0]
        self.assertIn("-oProxyCommand=false", cmd)
        self.assertEqual(cmd[-2], "peer.invalid")
        self.assertNotIn("fixture", str(cmd))
        self.assertIn(w.manifest(), cmd[-1])
        self.assertEqual(cmd[1:3], ["-F", "/dev/null"])

    def test_invalid_ssh_configuration(self):
        for host, path in [
            ("-invalid", "/run/example.sock"),
            ("bad host", "/run/example.sock"),
            ("peer.invalid", "relative"),
            ("peer.invalid", "/run/%h"),
        ]:
            with (
                patch.dict(os.environ, FURNACE_SYNC_HOST=host, FURNACE_SYNC_SOCKET=path),
                patch.object(w, "bounded") as run,
            ):
                with self.assertRaises(ValueError):
                    w.ssh(b"fixture", 1)
                run.assert_not_called()

    def test_source_check_preserves_input_and_rejects_changed_peer(self):
        import shlex
        import shutil

        with (
            patch.dict(
                os.environ,
                FURNACE_SYNC_HOST="peer.invalid",
                FURNACE_SYNC_SOCKET="/run/example.sock",
            ),
            patch.object(
                w.Path,
                "lstat",
                return_value=type("S", (), {"st_mode": 0o140600, "st_uid": os.geteuid()})(),
            ),
            patch.object(w, "bounded") as run,
        ):
            w.ssh(b"fixture", 1)
        command = run.call_args.args[0][-1]
        code = self.dst / "fixture"
        code.mkdir()
        for name in w.SOURCES:
            shutil.copyfile(w.HERE / name, code / name)
        command = command.replace("/opt/furnace/registry", shlex.quote(str(code))).replace(
            "/usr/bin/python3 -EsB registry_sync.py receive", "cat"
        )
        payload = b"header\nbody"
        self.assertEqual(w.bounded(["/bin/sh", "-c", command], payload, 2), payload)
        (code / "receiver.py").write_text("# different version")
        with self.assertRaises(ValueError):
            w.bounded(["/bin/sh", "-c", command], payload, 2)

    def test_socket_permissions(self):
        with (
            patch.dict(
                os.environ,
                FURNACE_SYNC_HOST="peer.invalid",
                FURNACE_SYNC_SOCKET="/run/example.sock",
            ),
            patch.object(
                w.Path,
                "lstat",
                return_value=type("S", (), {"st_mode": 0o140660, "st_uid": os.geteuid()})(),
            ),
            patch.object(w, "bounded") as run,
        ):
            with self.assertRaises(ValueError):
                w.ssh(b"fixture", 1)
            run.assert_not_called()

    def test_portable_root(self):
        self.assertEqual(w.SOURCE, Path.home() / ".local/state/furnace-portable-registry")
        wrong = self.src.with_name("furnace-registry")
        self.src.rename(wrong)
        with self.assertRaises(ValueError):
            w.publish(wrong, self.send)
        self.src.symlink_to(wrong, target_is_directory=True)
        with self.assertRaises(ValueError):
            w.publish(self.src, self.send)
        self.assertFalse(self.transport)
