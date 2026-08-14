#!/usr/bin/env python3
"""A local production-skill demo combining idempotency, leases, retries, a breaker, verification, and audit evidence."""

from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any


RETRYABLE = {408, 429, 500, 502, 503, 504}


def canonical_hash(value: Any) -> str:
    raw = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def connect(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=5, isolation_level=None)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(
        """
        CREATE TABLE IF NOT EXISTS runs (
          idempotency_key TEXT PRIMARY KEY,
          payload_hash TEXT NOT NULL,
          status TEXT NOT NULL,
          owner_token TEXT NOT NULL,
          result_json TEXT,
          updated_at REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS resource_locks (
          resource TEXT PRIMARY KEY,
          owner_token TEXT NOT NULL,
          expires_at REAL NOT NULL,
          fence INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS fence_counters (
          resource TEXT PRIMARY KEY,
          value INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS breaker (
          endpoint TEXT PRIMARY KEY,
          state TEXT NOT NULL,
          failures INTEGER NOT NULL,
          open_until REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS effects (
          effect_id INTEGER PRIMARY KEY AUTOINCREMENT,
          idempotency_key TEXT NOT NULL UNIQUE,
          resource TEXT NOT NULL,
          payload_hash TEXT NOT NULL,
          fence INTEGER NOT NULL,
          created_at REAL NOT NULL
        );
        """
    )
    return db


def append_audit(path: Path, event: str, details: dict[str, Any]) -> dict[str, Any]:
    path.parent.mkdir(parents=True, exist_ok=True)
    previous = "0" * 64
    if path.exists():
        lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
        if lines:
            previous = json.loads(lines[-1])["hash"]
    body = {"event": event, "details": details, "previous_hash": previous}
    digest = canonical_hash(body)
    record = {**body, "hash": digest}
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")
    return record


def claim_run(db: sqlite3.Connection, key: str, payload_hash: str, owner: str, now: float) -> tuple[str, dict[str, Any] | None]:
    db.execute("BEGIN IMMEDIATE")
    try:
        row = db.execute("SELECT * FROM runs WHERE idempotency_key=?", (key,)).fetchone()
        if row is None:
            db.execute(
                "INSERT INTO runs VALUES (?,?,?,?,?,?)",
                (key, payload_hash, "processing", owner, None, now),
            )
            db.execute("COMMIT")
            return "execute", None
        if row["payload_hash"] != payload_hash:
            db.execute("ROLLBACK")
            return "conflict", None
        if row["status"] == "completed":
            result = json.loads(row["result_json"])
            db.execute("ROLLBACK")
            return "replay", result
        if row["status"] == "processing":
            db.execute("ROLLBACK")
            return "in_progress", None
        db.execute(
            "UPDATE runs SET status='processing', owner_token=?, updated_at=? WHERE idempotency_key=?",
            (owner, now, key),
        )
        db.execute("COMMIT")
        return "execute", None
    except Exception:
        db.execute("ROLLBACK")
        raise


def acquire_lock(db: sqlite3.Connection, resource: str, owner: str, lease_seconds: float, now: float) -> int | None:
    db.execute("BEGIN IMMEDIATE")
    try:
        current = db.execute("SELECT * FROM resource_locks WHERE resource=?", (resource,)).fetchone()
        if current is not None and current["expires_at"] > now:
            db.execute("ROLLBACK")
            return None
        counter = db.execute("SELECT value FROM fence_counters WHERE resource=?", (resource,)).fetchone()
        fence = (counter["value"] if counter else 0) + 1
        db.execute(
            "INSERT INTO fence_counters(resource,value) VALUES(?,?) ON CONFLICT(resource) DO UPDATE SET value=excluded.value",
            (resource, fence),
        )
        db.execute(
            "INSERT INTO resource_locks(resource,owner_token,expires_at,fence) VALUES(?,?,?,?) "
            "ON CONFLICT(resource) DO UPDATE SET owner_token=excluded.owner_token, expires_at=excluded.expires_at, fence=excluded.fence",
            (resource, owner, now + lease_seconds, fence),
        )
        db.execute("COMMIT")
        return fence
    except Exception:
        db.execute("ROLLBACK")
        raise


def release_lock(db: sqlite3.Connection, resource: str, owner: str) -> bool:
    result = db.execute("DELETE FROM resource_locks WHERE resource=? AND owner_token=?", (resource, owner))
    return result.rowcount == 1


def breaker_before(db: sqlite3.Connection, endpoint: str, now: float) -> tuple[bool, str]:
    row = db.execute("SELECT * FROM breaker WHERE endpoint=?", (endpoint,)).fetchone()
    if row is None or row["state"] == "closed":
        return True, "closed"
    if row["state"] == "open" and now < row["open_until"]:
        return False, "open"
    db.execute("UPDATE breaker SET state='half_open' WHERE endpoint=?", (endpoint,))
    return True, "half_open"


def breaker_success(db: sqlite3.Connection, endpoint: str) -> None:
    db.execute(
        "INSERT INTO breaker VALUES(?,?,?,?) ON CONFLICT(endpoint) DO UPDATE SET state='closed', failures=0, open_until=0",
        (endpoint, "closed", 0, 0),
    )


def breaker_failure(db: sqlite3.Connection, endpoint: str, threshold: int, cooldown: float, now: float) -> str:
    row = db.execute("SELECT * FROM breaker WHERE endpoint=?", (endpoint,)).fetchone()
    failures = (row["failures"] if row else 0) + 1
    state = "open" if failures >= threshold else "closed"
    open_until = now + cooldown if state == "open" else 0
    db.execute(
        "INSERT INTO breaker VALUES(?,?,?,?) ON CONFLICT(endpoint) DO UPDATE SET state=excluded.state, failures=excluded.failures, open_until=excluded.open_until",
        (endpoint, state, failures, open_until),
    )
    return state


def finish_run(db: sqlite3.Connection, key: str, status: str, result: dict[str, Any], now: float) -> None:
    db.execute(
        "UPDATE runs SET status=?, result_json=?, updated_at=? WHERE idempotency_key=?",
        (status, json.dumps(result, ensure_ascii=False, sort_keys=True), now, key),
    )


def parse_sequence(value: str) -> list[int]:
    values = [int(item.strip()) for item in value.split(",") if item.strip()]
    if not values:
        raise ValueError("sequence cannot be empty")
    return values


def run(args: argparse.Namespace) -> dict[str, Any]:
    db = connect(Path(args.db))
    audit = Path(args.audit)
    payload = json.loads(args.payload)
    payload_hash = canonical_hash(payload)
    owner = args.owner or uuid.uuid4().hex
    now = time.time()
    action, saved = claim_run(db, args.key, payload_hash, owner, now)
    if action == "conflict":
        result = {"status": "conflict", "idempotency_key": args.key, "attempts": 0}
        append_audit(audit, "idempotency_conflict", result)
        return result
    if action == "replay":
        result = {**saved, "status": "replayed", "attempts": 0}
        append_audit(audit, "idempotency_replayed", {"idempotency_key": args.key})
        return result
    if action == "in_progress":
        return {"status": "in_progress", "idempotency_key": args.key, "attempts": 0}

    fence = acquire_lock(db, args.resource, owner, args.lease, now)
    if fence is None:
        result = {"status": "resource_busy", "idempotency_key": args.key, "attempts": 0}
        finish_run(db, args.key, "failed", result, time.time())
        append_audit(audit, "resource_busy", {"resource": args.resource})
        return result

    append_audit(audit, "run_started", {"idempotency_key": args.key, "resource": args.resource, "fence": fence})
    try:
        allowed, breaker_state = breaker_before(db, args.endpoint, time.time())
        if not allowed:
            result = {"status": "circuit_open", "idempotency_key": args.key, "attempts": 0, "fence": fence}
            finish_run(db, args.key, "failed", result, time.time())
            append_audit(audit, "circuit_open", {"endpoint": args.endpoint})
            return result

        sequence = parse_sequence(args.sequence)
        delays: list[float] = []
        attempts = 0
        for index, status_code in enumerate(sequence[: args.attempts]):
            attempts += 1
            append_audit(audit, "attempt", {"number": attempts, "http_status": status_code, "fence": fence})
            if 200 <= status_code < 300:
                breaker_success(db, args.endpoint)
                cursor = db.execute(
                    "INSERT OR IGNORE INTO effects(idempotency_key,resource,payload_hash,fence,created_at) VALUES(?,?,?,?,?)",
                    (args.key, args.resource, payload_hash, fence, time.time()),
                )
                effect = db.execute("SELECT * FROM effects WHERE idempotency_key=?", (args.key,)).fetchone()
                verified = effect is not None and effect["payload_hash"] == payload_hash and effect["fence"] == fence
                result = {
                    "status": "completed",
                    "idempotency_key": args.key,
                    "attempts": attempts,
                    "delays": delays,
                    "fence": fence,
                    "effect_id": effect["effect_id"],
                    "effect_created": cursor.rowcount == 1,
                    "verified": verified,
                    "breaker_before": breaker_state,
                }
                finish_run(db, args.key, "completed", result, time.time())
                append_audit(audit, "result_verified", {"effect_id": effect["effect_id"], "verified": verified})
                return result
            if status_code not in RETRYABLE:
                result = {"status": "permanent_failure", "http_status": status_code, "attempts": attempts, "fence": fence}
                finish_run(db, args.key, "failed", result, time.time())
                append_audit(audit, "permanent_failure", result)
                return result
            state = breaker_failure(db, args.endpoint, args.breaker_threshold, args.cooldown, time.time())
            if state == "open":
                result = {"status": "breaker_opened", "http_status": status_code, "attempts": attempts, "fence": fence}
                finish_run(db, args.key, "failed", result, time.time())
                append_audit(audit, "breaker_opened", {"endpoint": args.endpoint, "attempts": attempts})
                return result
            if index + 1 < min(len(sequence), args.attempts):
                delay = round(min(args.max_delay, args.base_delay * (2**index)), 3)
                delays.append(delay)
                if args.sleep:
                    time.sleep(delay)

        result = {"status": "retry_exhausted", "attempts": attempts, "delays": delays, "fence": fence}
        finish_run(db, args.key, "failed", result, time.time())
        append_audit(audit, "retry_exhausted", result)
        return result
    finally:
        released = release_lock(db, args.resource, owner)
        append_audit(audit, "lock_released", {"resource": args.resource, "owner_matched": released})
        db.close()


def inspect(args: argparse.Namespace) -> dict[str, Any]:
    db = connect(Path(args.db))
    result = {
        "runs": [dict(row) for row in db.execute("SELECT idempotency_key,payload_hash,status,owner_token,updated_at FROM runs ORDER BY idempotency_key")],
        "locks": [dict(row) for row in db.execute("SELECT * FROM resource_locks ORDER BY resource")],
        "breaker": [dict(row) for row in db.execute("SELECT * FROM breaker ORDER BY endpoint")],
        "effects": [dict(row) for row in db.execute("SELECT * FROM effects ORDER BY effect_id")],
    }
    db.close()
    return result


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(description=__doc__)
    sub = root.add_subparsers(dest="command", required=True)
    execute = sub.add_parser("run")
    execute.add_argument("--db", default="demo/state.sqlite3")
    execute.add_argument("--audit", default="demo/audit.jsonl")
    execute.add_argument("--key", required=True)
    execute.add_argument("--resource", required=True)
    execute.add_argument("--payload", required=True)
    execute.add_argument("--endpoint", default="publisher")
    execute.add_argument("--sequence", default="200")
    execute.add_argument("--attempts", type=int, default=4)
    execute.add_argument("--base-delay", type=float, default=0.1)
    execute.add_argument("--max-delay", type=float, default=1.0)
    execute.add_argument("--breaker-threshold", type=int, default=5)
    execute.add_argument("--cooldown", type=float, default=30.0)
    execute.add_argument("--lease", type=float, default=30.0)
    execute.add_argument("--owner")
    execute.add_argument("--sleep", action="store_true")
    execute.set_defaults(handler=run)
    show = sub.add_parser("inspect")
    show.add_argument("--db", default="demo/state.sqlite3")
    show.set_defaults(handler=inspect)
    return root


def main() -> None:
    args = parser().parse_args()
    print(json.dumps(args.handler(args), ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
