---
name: production-skill-demo
description: Demonstrate a local production-grade automation flow that combines idempotency, resource leases, bounded retries, circuit breaking, result verification, and tamper-evident audit records.
---

# Production Skill Demo

Use this Skill only for the bundled local demonstration. It does not call a real publisher or external account.

## Run

```bash
python3 scripts/production_skill.py run \
  --key job-1001 \
  --resource draft:42 \
  --payload '{"title":"demo"}' \
  --sequence 503,503,200
```

## Required behavior

1. Bind a stable idempotency key to the canonical payload hash.
2. Acquire a lease with an owner token and fencing number before changing a resource.
3. Check the circuit breaker before attempting the simulated external call.
4. Retry only retryable status codes, with bounded exponential delays.
5. Persist one effect, verify its payload hash and fence, then mark the run completed.
6. Append hash-linked audit events for every important decision.

Never treat a timeout, a local write, or an audit message as proof that a real external action succeeded. A production adapter must query and verify the remote result.
