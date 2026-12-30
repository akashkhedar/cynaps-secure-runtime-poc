"""Local durable execution for explicitly registered external actions."""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Iterator


class Blocked(RuntimeError):
    """The action cannot be authorized now."""


class Uncertain(RuntimeError):
    """The external outcome could not be established; automatic retry stopped."""


class OutcomeKind(str, Enum):
    APPLIED = "applied"
    ABSENT = "absent"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class Outcome:
    kind: OutcomeKind
    result: Any = None


@dataclass(frozen=True)
class PolicyDecision:
    allowed: bool
    reason: str


@dataclass(frozen=True)
class Tool:
    execute: Callable[[str, dict], Any]
    reconcile: Callable[[str, dict], Outcome]
    scope: str
    policy: Callable[[dict, dict], PolicyDecision]
    # Only set this when the external provider guarantees deduplication for this key.
    idempotent: bool = False


def encode(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


@contextmanager
def execution_lock(path: Path) -> Iterator[None]:
    """Serialize local workers; the OS releases this lock on process death."""
    with path.open("a+b") as handle:
        if os.name == "nt":
            import msvcrt

            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write(b"\0")
                handle.flush()
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            try:
                yield
            finally:
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                yield
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


class Runtime:
    def __init__(self, database: str | Path, *, clock: Callable[[], float] = time.time):
        self.database = Path(database).resolve()
        self.database.parent.mkdir(parents=True, exist_ok=True)
        self.clock = clock
        self.tools: dict[str, Tool] = {}
        self.lock_path = self.database.with_suffix(self.database.suffix + ".lock")
        with self._db() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS runs (
                    id TEXT PRIMARY KEY, actor TEXT NOT NULL, context TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS approvals (
                    run_id TEXT NOT NULL REFERENCES runs(id), scope TEXT NOT NULL,
                    actor TEXT NOT NULL, expires REAL NOT NULL, revoked INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY(run_id, scope)
                );
                CREATE TABLE IF NOT EXISTS actions (
                    run_id TEXT NOT NULL REFERENCES runs(id), step TEXT NOT NULL,
                    tool TEXT NOT NULL, arguments TEXT NOT NULL, operation_key TEXT NOT NULL UNIQUE,
                    state TEXT NOT NULL, result TEXT, attempts INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY(run_id, step)
                );
                CREATE TABLE IF NOT EXISTS audit (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT, timestamp REAL NOT NULL,
                    run_id TEXT NOT NULL, step TEXT, event TEXT NOT NULL, details TEXT NOT NULL
                );
            """)

    @contextmanager
    def _db(self) -> Iterator[sqlite3.Connection]:
        db = sqlite3.connect(self.database, timeout=10)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA synchronous=FULL")
        try:
            with db:
                yield db
        finally:
            db.close()

    def _event(self, db, run_id, step, event, **details):
        db.execute("INSERT INTO audit(timestamp,run_id,step,event,details) VALUES(?,?,?,?,?)",
                   (self.clock(), run_id, step, event, encode(details)))

    def register(self, name: str, tool: Tool) -> None:
        self.tools[name] = tool

    def start(self, actor: str, context: dict | None = None, *, run_id: str | None = None) -> str:
        run_id = run_id or str(uuid.uuid4())
        serialized = encode(context or {})
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
            if existing:
                if (existing["actor"], existing["context"]) != (actor, serialized):
                    raise ValueError("Run identity and context are immutable")
            else:
                db.execute("INSERT INTO runs VALUES(?,?,?)", (run_id, actor, serialized))
                self._event(db, run_id, None, "run_started", actor=actor)
        return run_id

    def approve(self, run_id: str, scope: str, *, expires_at: float, actor: str) -> None:
        """Trusted application/operator entry point; never expose directly to the model."""
        if expires_at <= self.clock():
            raise ValueError("Approval must expire in the future")
        with self._db() as db:
            db.execute("BEGIN IMMEDIATE")
            run = db.execute("SELECT actor FROM runs WHERE id=?", (run_id,)).fetchone()
            if not run or run["actor"] != actor:
                raise ValueError("Approval actor must match run actor")
            db.execute("INSERT INTO approvals VALUES(?,?,?,?,0) ON CONFLICT(run_id,scope) "
                       "DO UPDATE SET actor=excluded.actor, expires=excluded.expires, revoked=0",
                       (run_id, scope, actor, expires_at))
            self._event(db, run_id, None, "approval_granted", scope=scope, actor=actor, expires_at=expires_at)

    def revoke(self, run_id: str, scope: str) -> None:
        with self._db() as db:
            db.execute("UPDATE approvals SET revoked=1 WHERE run_id=? AND scope=?", (run_id, scope))
            self._event(db, run_id, None, "approval_revoked", scope=scope)

    def _authorize(self, db, run_id: str, step: str, tool: Tool, args: dict) -> PolicyDecision:
        run = db.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
        approval = db.execute("SELECT * FROM approvals WHERE run_id=? AND scope=?",
                              (run_id, tool.scope)).fetchone()
        if not approval or approval["actor"] != run["actor"]:
            decision = PolicyDecision(False, "missing or mismatched approval")
        elif approval["revoked"]:
            decision = PolicyDecision(False, "approval revoked")
        elif approval["expires"] <= self.clock():
            decision = PolicyDecision(False, "approval expired")
        else:
            try:
                decision = tool.policy({"actor": run["actor"], "attributes": json.loads(run["context"])}, args)
                if not isinstance(decision, PolicyDecision) or type(decision.allowed) is not bool:
                    raise TypeError("policy must return PolicyDecision")
                if not isinstance(decision.reason, str):
                    raise TypeError("policy reason must be a string")
            except Exception as exc:
                decision = PolicyDecision(False, f"policy error: {type(exc).__name__}")
        self._event(db, run_id, step, "authorization_allowed" if decision.allowed else "authorization_denied",
                    scope=tool.scope, reason=decision.reason)
        return decision

    def step(self, run_id: str, step: str, tool_name: str, arguments: dict) -> Any:
        """Call a tool once per completed step; re-run the same workflow to resume."""
        tool = self.tools[tool_name]
        serialized = encode(arguments)
        with execution_lock(self.lock_path):
            with self._db() as db:
                db.execute("BEGIN IMMEDIATE")
                action = db.execute("SELECT * FROM actions WHERE run_id=? AND step=?", (run_id, step)).fetchone()
                if action is None:
                    key = hashlib.sha256(encode([run_id, step]).encode()).hexdigest()
                    db.execute("INSERT INTO actions(run_id,step,tool,arguments,operation_key,state) VALUES(?,?,?,?,?,?)",
                               (run_id, step, tool_name, serialized, key, "prepared"))
                    self._event(db, run_id, step, "intent_persisted", tool=tool_name, operation_key=key)
                    action = db.execute("SELECT * FROM actions WHERE run_id=? AND step=?", (run_id, step)).fetchone()
                if (action["tool"], action["arguments"]) != (tool_name, serialized):
                    raise ValueError("Step tool and arguments cannot change on resume")
                if action["state"] == "completed":
                    return json.loads(action["result"])
            key = action["operation_key"]
            if action["state"] in ("in_flight", "unknown"):
                # Reconciliation is a read-only provider lookup via trusted adapter credentials.
                # It establishes prior outcome even if approval has since expired.
                try:
                    outcome = tool.reconcile(key, json.loads(serialized))
                    if not isinstance(outcome, Outcome) or not isinstance(outcome.kind, OutcomeKind):
                        raise TypeError("invalid reconciliation outcome")
                except Exception:
                    outcome = Outcome(OutcomeKind.UNKNOWN)
                with self._db() as db:
                    self._event(db, run_id, step, "reconciled", outcome=outcome.kind.value)
                    if outcome.kind == OutcomeKind.APPLIED:
                        self._complete(db, run_id, step, outcome.result)
                    else:
                        db.execute("UPDATE actions SET state='unknown' WHERE run_id=? AND step=?", (run_id, step))
                if outcome.kind == OutcomeKind.APPLIED:
                    return outcome.result
                if outcome.kind != OutcomeKind.ABSENT or not tool.idempotent:
                    raise Uncertain("External outcome uncertain or provider lacks deduplication; manual resolution required")

            with self._db() as db:
                db.execute("BEGIN IMMEDIATE")
                decision = self._authorize(db, run_id, step, tool, json.loads(serialized))
                if decision.allowed:
                    db.execute("UPDATE actions SET state='in_flight', attempts=attempts+1 WHERE run_id=? AND step=?",
                               (run_id, step))
                    self._event(db, run_id, step, "attempt_started", operation_key=key)
            if not decision.allowed:
                raise Blocked(decision.reason)
            try:
                result = tool.execute(key, json.loads(serialized))
                encode(result)
            except Exception as exc:
                with self._db() as db:
                    db.execute("UPDATE actions SET state='unknown' WHERE run_id=? AND step=?", (run_id, step))
                    self._event(db, run_id, step, "attempt_uncertain", error=type(exc).__name__)
                raise Uncertain("Tool outcome uncertain; resume to reconcile before retry") from exc
            with self._db() as db:
                self._complete(db, run_id, step, result)
            return result

    def _complete(self, db, run_id, step, result):
        db.execute("UPDATE actions SET state='completed',result=? WHERE run_id=? AND step=?",
                   (encode(result), run_id, step))
        self._event(db, run_id, step, "action_completed")

    def inspect(self, run_id: str) -> dict:
        with self._db() as db:
            actions = [dict(row) for row in db.execute("SELECT step,tool,state,attempts,operation_key FROM actions WHERE run_id=?", (run_id,))]
            events = [dict(row) for row in db.execute("SELECT * FROM audit WHERE run_id=? ORDER BY sequence", (run_id,))]
        for event in events:
            event["details"] = json.loads(event["details"])
        return {"run_id": run_id, "actions": actions, "audit": events}
