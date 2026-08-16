# Day 1: Rate Limiter (Token Bucket)

## Goal

Per-client request throttling: allow at most **N** requests per **W** seconds, with bursts up to **C**, using a token bucket.

## API / Interface

```python
rl = RateLimiter(capacity=10, refill_rate=1.0)   # 10 burst, +1 token / sec
rl.allow("client-id") -> bool                     # True = consume 1, False = throttled
```

- `capacity` — max tokens per bucket (burst size). Must be > 0.
- `refill_rate` — tokens added per second. Must be > 0.
- `clock` — injectable for tests (default: `time.monotonic`).

## Approach

**Token bucket per client** — see `docs/problems/rate_limiter.md` for why.

State per client: `(tokens: float, last_refill_ts: float)`. On `allow`:
1. Lock.
2. Compute `tokens = min(capacity, tokens + (now - last) * refill_rate)`.
3. If `tokens >= 1`, decrement and return `True`. Else return `False`.
4. Always update `(tokens, last)` so callers don't "lose" accrued tokens while throttled.

## Complexity

- Time per call: **O(1)** (one hashmap lookup, one lock acquisition).
- Space: **O(K)** where K = number of distinct client IDs seen.

## Trade-offs

- **Token bucket over sliding window log:** cheaper memory, allows bursts (good for legitimate spiky traffic like a mobile app loading 30 images on open).
- **In-memory over Redis:** simpler, no extra service. For a multi-instance deployment, swap the dict for Redis `INCR` + `EXPIRE` (or a Lua script for atomicity).
- **Per-process lock, not GIL-only:** GIL protects single ops but not read-modify-write across them; explicit `Lock` is required for correctness under thread fan-out.

## Edge cases covered

- Burst of `capacity` allowed, `(capacity+1)`th rejected.
- After `1 / refill_rate` seconds, exactly one new token available.
- Distinct clients have independent buckets.
- Idle time longer than `capacity / refill_rate` does **not** over-fill.
- Invalid constructor args raise `ValueError`.
- Thread-safe (smoke test with 10 threads × 20 attempts, total grants = capacity).

## Test plan

- `test_burst_then_throttle` — exact `capacity` then reject.
- `test_refill_over_time` — controlled clock advance yields new tokens.
- `test_clients_are_independent` — buckets isolated by client_id.
- `test_capacity_is_capped_after_long_idle` — never over `capacity`.
- `test_invalid_construction` — guard rails.
- `test_thread_safety_smoke` — exact grant count under 10×20 attempts.

## Running

```bash
cd backend-systemdesign-playground
python -m pytest tests/test_day_01_rate_limiter.py -v
```
