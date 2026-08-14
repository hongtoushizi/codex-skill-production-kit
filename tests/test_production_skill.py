from __future__ import annotations

import argparse
import importlib.util
import json
import tempfile
import time
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[1] / "production-skill/scripts/production_skill.py"
SPEC = importlib.util.spec_from_file_location("production_skill", SCRIPT)
MODULE = importlib.util.module_from_spec(SPEC)
assert SPEC.loader
SPEC.loader.exec_module(MODULE)


class ProductionSkillTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)

    def tearDown(self) -> None:
        self.temp.cleanup()

    def args(self, **changes):
        values = dict(
            db=str(self.root / "state.sqlite3"),
            audit=str(self.root / "audit.jsonl"),
            key="job-1",
            resource="draft:1",
            payload=json.dumps({"title": "demo"}),
            endpoint="publisher",
            sequence="200",
            attempts=4,
            base_delay=0.01,
            max_delay=0.1,
            breaker_threshold=5,
            cooldown=30.0,
            lease=30.0,
            owner=None,
            sleep=False,
        )
        values.update(changes)
        return argparse.Namespace(**values)

    def test_retry_then_success_is_verified(self) -> None:
        result = MODULE.run(self.args(sequence="503,503,200"))
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["attempts"], 3)
        self.assertTrue(result["verified"])

    def test_same_key_same_payload_replays_without_effect(self) -> None:
        first = MODULE.run(self.args())
        second = MODULE.run(self.args())
        self.assertEqual(first["effect_id"], second["effect_id"])
        self.assertEqual(second["status"], "replayed")
        self.assertEqual(second["attempts"], 0)
        db = MODULE.connect(self.root / "state.sqlite3")
        self.assertEqual(db.execute("SELECT COUNT(*) FROM effects").fetchone()[0], 1)

    def test_same_key_different_payload_conflicts(self) -> None:
        MODULE.run(self.args())
        result = MODULE.run(self.args(payload=json.dumps({"title": "changed"})))
        self.assertEqual(result["status"], "conflict")

    def test_active_resource_lock_returns_busy(self) -> None:
        db = MODULE.connect(self.root / "state.sqlite3")
        fence = MODULE.acquire_lock(db, "draft:1", "owner-a", 30, time.time())
        self.assertEqual(fence, 1)
        db.close()
        result = MODULE.run(self.args(owner="owner-b"))
        self.assertEqual(result["status"], "resource_busy")

    def test_expired_lock_is_taken_over_with_new_fence(self) -> None:
        db = MODULE.connect(self.root / "state.sqlite3")
        first = MODULE.acquire_lock(db, "draft:1", "owner-a", 1, 10)
        second = MODULE.acquire_lock(db, "draft:1", "owner-b", 1, 12)
        self.assertEqual((first, second), (1, 2))

    def test_permanent_error_is_not_retried(self) -> None:
        result = MODULE.run(self.args(sequence="400,200"))
        self.assertEqual(result["status"], "permanent_failure")
        self.assertEqual(result["attempts"], 1)

    def test_breaker_opens_and_next_run_makes_zero_attempts(self) -> None:
        first = MODULE.run(self.args(sequence="503,503,200", breaker_threshold=2))
        self.assertEqual(first["status"], "breaker_opened")
        second = MODULE.run(self.args(key="job-2", resource="draft:2", sequence="200"))
        self.assertEqual(second["status"], "circuit_open")
        self.assertEqual(second["attempts"], 0)

    def test_audit_hash_chain_is_continuous(self) -> None:
        MODULE.run(self.args(sequence="503,200"))
        lines = [json.loads(line) for line in (self.root / "audit.jsonl").read_text(encoding="utf-8").splitlines()]
        self.assertGreaterEqual(len(lines), 5)
        self.assertEqual(lines[0]["previous_hash"], "0" * 64)
        for previous, current in zip(lines, lines[1:]):
            self.assertEqual(current["previous_hash"], previous["hash"])


if __name__ == "__main__":
    unittest.main()
