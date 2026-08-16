# Rate Limiter

> Throttle requests per client so one bad actor (or one runaway script) can't take the system down.

## Goal

Given a stream of `(client_id, timestamp)` requests, allow at most **N** requests per **W** seconds per client. Block (or queue) the rest.

## Two common algorithms

### Token Bucket
- Each client has a bucket of capacity `C`, refilled at rate `R` tokens/sec.
- Each request takes 1 token. If empty → reject.
- Allows bursts up to `C`, smooths long-term.
- **Used by:** AWS API Gateway, Stripe, GitHub.

### Sliding Window Log
- Keep a deque of timestamps for each client. On request, drop timestamps older than `W`, then check `len(deque) < N`.
- Exact, but uses memory proportional to `N` per client.

### Sliding Window Counter (hybrid)
- Two fixed windows (current + previous). Effective count = `prev * (1 - elapsed/W) + curr`.
- Cheap, ~1% error. **Used by:** Cloudflare.

## When to use what

| Need | Pick |
|---|---|
| Allow occasional bursts | Token bucket |
| Strictly enforce "N per W" | Sliding window log |
| Memory-bounded, many clients | Sliding window counter |
| Distributed (multi-node) | Token bucket backed by Redis (`INCR` + `EXPIRE`) |

## API surface (what the implementation will expose)

```python
limiter = RateLimiter(capacity=10, refill_rate=1.0)   # 10 burst, +1/sec
ok = limiter.allow("client-123")                       # True / False
```

## Edge cases to cover in tests

- Burst of `C` allowed, `(C+1)`th rejected.
- After waiting `1/R` seconds, one more allowed (token refilled).
- Different clients don't share buckets.
- Concurrent threads safe (Lock around state).
- Clock can be injected for testability (no real `time.sleep` in tests).
