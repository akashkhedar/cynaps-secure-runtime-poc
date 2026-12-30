"""A reproducible, zero-cloud demo with a separate mock external provider."""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from cynaps import Blocked, Outcome, OutcomeKind, PolicyDecision, Runtime, Tool, Uncertain


class MockProvider:
    def __init__(self, path: Path):
        self.path = path
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS transfers (key TEXT PRIMARY KEY, destination TEXT, amount INTEGER)")

    def execute(self, key, args):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("INSERT OR IGNORE INTO transfers VALUES(?,?,?)", (key, args["destination"], args["amount"]))
            record = db.execute("SELECT destination,amount FROM transfers WHERE key=?", (key,)).fetchone()
            if record != (args["destination"], args["amount"]):
                raise RuntimeError("Idempotency key reused with different payload")
        return {"receipt": key, "destination": record[0], "amount": record[1]}

    def reconcile(self, key, args):
        with closing(sqlite3.connect(self.path)) as db:
            record = db.execute("SELECT destination,amount FROM transfers WHERE key=?", (key,)).fetchone()
        if record is None:
            return Outcome(OutcomeKind.ABSENT)
        if record != (args["destination"], args["amount"]):
            return Outcome(OutcomeKind.UNKNOWN)
        return Outcome(OutcomeKind.APPLIED, {"receipt": key, "destination": record[0], "amount": record[1]})

    def count(self):
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute("SELECT count(*) FROM transfers").fetchone()[0]


def transfer_policy(context, args):
    attributes = context["attributes"]
    if type(args.get("amount")) is not int or not 0 < args["amount"] <= attributes["max_amount"]:
        return PolicyDecision(False, "amount outside approved budget")
    if args.get("destination") not in attributes["destinations"]:
        return PolicyDecision(False, "destination not permitted")
    return PolicyDecision(True, "budget and destination verified")


def setup(directory: Path, *, clock, fault: str | None = None):
    directory.mkdir(parents=True, exist_ok=True)
    provider = MockProvider(directory / "provider.db")
    runtime = Runtime(directory / "runtime.db", clock=clock)

    def execute(key, args):
        if fault == "before":
            raise TimeoutError("simulated network interruption before provider receives request")
        result = provider.execute(key, args)
        if fault == "crash":
            # Deliberately terminate the worker after the provider commits, before runtime records result.
            os._exit(77)
        if fault == "after":
            raise TimeoutError("simulated response lost after commit")
        return result

    runtime.register("transfer", Tool(execute, provider.reconcile, "transfer:create", transfer_policy, idempotent=True))
    return runtime, provider


def workflow(runtime, run_id, amount=10):
    return runtime.step(run_id, "send-transfer", "transfer", {"destination": "sandbox-vendor", "amount": amount})


def multi_step_workflow(runtime, run_id):
    first = runtime.step(run_id, "deposit", "transfer", {"destination": "sandbox-vendor", "amount": 10})
    second = runtime.step(run_id, "balance", "transfer", {"destination": "sandbox-vendor", "amount": first["amount"] + 5})
    return [first, second]


def expect_error(error, operation):
    try:
        operation()
    except error as exc:
        print(f"  {type(exc).__name__}: {exc}")
    else:
        raise AssertionError(f"Expected {error.__name__}")


def demo(directory: Path):
    now = 1000.0
    clock = lambda: now
    runtime, provider = setup(directory, clock=clock)
    context = {"max_amount": 50, "destinations": ["sandbox-vendor"]}

    def start(name, expiry=2000):
        run = runtime.start("demo-user", context, run_id=name)
        runtime.approve(run, "transfer:create", expires_at=expiry, actor="demo-user")
        return run

    print("1. Normal execution and replay")
    run = start("normal")
    first = workflow(runtime, run)
    assert workflow(runtime, run) == first and provider.count() == 1

    print("2. Expired approval blocks a new side effect")
    run = start("expiry", 1001)
    now = 1002
    expect_error(Blocked, lambda: workflow(runtime, run))
    assert provider.count() == 1
    runtime.approve(run, "transfer:create", expires_at=2000, actor="demo-user")
    workflow(runtime, run)
    assert provider.count() == 2

    print("3. Domain policy and revocation")
    run = start("domain-denied")
    expect_error(Blocked, lambda: workflow(runtime, run, 100))
    run = start("revoked")
    runtime.revoke(run, "transfer:create")
    expect_error(Blocked, lambda: workflow(runtime, run))
    assert provider.count() == 2

    print("4. Real worker death after provider commit")
    run = start("crash")
    child = subprocess.run([sys.executable, str(Path(__file__).resolve()), "--crash-worker", str(directory)], check=False)
    assert child.returncode == 77 and provider.count() == 3
    assert runtime.inspect(run)["actions"][0]["state"] == "in_flight"
    recovered = workflow(runtime, run)
    assert recovered["amount"] == 10 and provider.count() == 3
    assert runtime.inspect(run)["actions"][0]["attempts"] == 1

    print("5. Timeout before provider commit, then safe retry")
    run = start("safe-retry")
    failing, _ = setup(directory, clock=clock, fault="before")
    expect_error(Uncertain, lambda: workflow(failing, run))
    assert provider.count() == 3
    workflow(runtime, run)
    assert provider.count() == 4 and runtime.inspect(run)["actions"][0]["attempts"] == 2

    print("6. Timeout followed by revocation blocks retry")
    run = start("retry-revoked")
    expect_error(Uncertain, lambda: workflow(failing, run))
    runtime.revoke(run, "transfer:create")
    expect_error(Blocked, lambda: workflow(runtime, run))
    assert provider.count() == 4

    print("7. Unresolved outcome stops automatic retry")
    run = start("unknown")
    expect_error(Uncertain, lambda: workflow(failing, run))
    runtime.register("transfer", Tool(provider.execute, lambda *_: Outcome(OutcomeKind.UNKNOWN),
                                      "transfer:create", transfer_policy, idempotent=True))
    expect_error(Uncertain, lambda: workflow(runtime, run))
    assert provider.count() == 4

    print("8. Multi-step recovery with completed checkpoint and expired approval")
    run = start("multi-step", 1003)
    runtime, _ = setup(directory, clock=clock)
    runtime.step(run, "deposit", "transfer", {"destination": "sandbox-vendor", "amount": 10})
    now = 1004
    expect_error(Blocked, lambda: multi_step_workflow(runtime, run))
    assert provider.count() == 5
    runtime.approve(run, "transfer:create", expires_at=2000, actor="demo-user")
    assert [x["amount"] for x in multi_step_workflow(runtime, run)] == [10, 15]
    assert provider.count() == 6
    assert all(x["attempts"] == 1 for x in runtime.inspect(run)["actions"])

    names = ["normal", "expiry", "domain-denied", "revoked", "crash", "safe-retry", "retry-revoked", "unknown", "multi-step"]
    report = [runtime.inspect(name) for name in names]
    (directory / "audit.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"PASS: 8 scenarios; {provider.count()} sandbox transfers; audit exported to {directory / 'audit.json'}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--directory", type=Path, help="New or empty directory for demo state")
    parser.add_argument("--crash-worker", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.crash_worker:
        worker, _ = setup(args.crash_worker, clock=lambda: 1002, fault="crash")
        workflow(worker, "crash")
    else:
        location = args.directory or Path(tempfile.mkdtemp(prefix="cynaps-demo-"))
        if location.exists() and any(location.iterdir()):
            parser.error("Demo directory must be empty (existing state is preserved)")
        demo(location.resolve())
