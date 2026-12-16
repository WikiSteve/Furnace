"""Separate coordinators and a real surviving subprocess. No network."""

import asyncio
import json
import subprocess
import sys
import time
from pathlib import Path

from scheduler import Evidence, Job, Limits, Reply, run

p = Path(sys.argv[1])
phase = sys.argv[2]
jobs = [Job(i, "provider", "account", i, "bucket") for i in ["first", "second"]]
cmd = [sys.executable, "-B", __file__, str(p)]


def file(n):
    return p / n


def wait_for(name):
    for i in range(500):
        if file(name).exists():
            return
        time.sleep(0.01)
    raise AssertionError("gate timeout")


async def send(claim):
    if claim.job.id == "first":

        def child():
            subprocess.run(cmd + ["child"], check=True, timeout=8)
            file("terminal").write_text(claim.nonce)
            file("terminal").rename(file("closed"))

        await asyncio.to_thread(child)
    else:
        if not file("closed").exists():
            file("overlap").touch()
        with file("jobs").open("a") as f:
            f.write(claim.job.id + "\n")
    return Reply(200, True)


def observe(claim):
    if phase == "confirmed" and file("closed").read_text() == claim.nonce:
        return Evidence(claim, True, digest="8" * 64)
    return None


if phase == "child":
    file("started").touch()
    with file("jobs").open("a") as f:
        f.write("first\n")
    wait_for("release")

elif phase == "original":

    async def first():
        report = await run(
            jobs,
            send,
            journal=p / "db",
            limits=Limits(total=1, timeout=0.15),
            group_caps={"bucket": 1},
            with_claim=True,
        )
        assert report["held"] == 1
        wait_for("started")
        assert not file("closed").exists()

        def rerun(phase):
            return json.loads(subprocess.check_output(cmd + [phase], timeout=3))

        try:
            assert rerun("while_alive")["sent"] == 0
        finally:
            file("release").touch()
        wait_for("closed")
        assert rerun("unconfirmed")["sent"] == 0
        assert rerun("confirmed")["sent"] == 1
        assert rerun("again")["sent"] == 0
        assert not file("overlap").exists()
        assert file("jobs").read_text() == "first\nsecond\n"
        print("peak 1, alive restart 0, unconfirmed restart 0, confirmed 1, replay 0")

    asyncio.run(first())
else:
    print(
        json.dumps(
            asyncio.run(
                run(
                    jobs,
                    send,
                    journal=p / "db",
                    limits=Limits(total=1),
                    group_caps={"bucket": 1},
                    with_claim=True,
                    observe=observe,
                )
            )
        )
    )
