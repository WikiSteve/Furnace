"""Run focused negative controls in new temporary directories. No package changes."""

import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent
CASES = [
    ("unhinted_outage_paces_account", "pause(db, cold, lane, limits.pacing)", "pass"),
    (
        "outage_leaves_other_providers_ready",
        "pause(db, cold, model, seconds)",
        "pause(db, cold, quota, seconds)",
    ),
    ("timeout_holds_capacity", "held = evidence is None", "held = False"),
    ("only_confirmed_unsent_can_return", "del previous[i]", "pass"),
    ("untrusted_unsent", "evidence = proof(observe, claim, reply.reason)", 'evidence = "b" * 64'),
    (
        "cooling_model_does_not_block_sibling_on_restart",
        "for _ in range(len(q)):",
        "for _ in range(1):",
    ),
]


def check():
    original = (ROOT / "scheduler.py").read_text()
    with tempfile.TemporaryDirectory() as work:
        path = Path(work)
        shutil.copyfile(ROOT / "test_recovery.py", path / "test_recovery.py")
        for name, old, new in CASES:
            if original.count(old) != 1:
                raise RuntimeError(f"Update the mutation target for {name}")
            for replacement, expected in ((old, 0), (new, 1)):
                (path / "scheduler.py").write_text(original.replace(old, replacement))
                result = subprocess.run(
                    [
                        sys.executable,
                        "-EsB",
                        "-m",
                        "unittest",
                        "test_recovery.Recovery.test_" + name,
                    ],
                    cwd=path,
                    capture_output=True,
                    text=True,
                    timeout=15,
                )
                if result.returncode != expected or (
                    expected and "FAILED (failures=1)" not in result.stderr
                ):
                    raise RuntimeError(f"Unexpected test outcome for {name}\n{result.stderr}")
            print(f"{name} rejected regression")


if __name__ == "__main__":
    check()
