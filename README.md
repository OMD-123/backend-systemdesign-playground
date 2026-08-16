# Backend System Design Playground

One classic backend / system design problem per day. Each day ships:
1. A **system design document** under `docs/daily/day_NN_<name>.md` (Goal, API, data flow, complexity, trade-offs)
2. A **working implementation** under `src/day_NN_<name>/` (clean Python, no heavy deps)
3. A **test** under `tests/test_day_NN_<name>.py` (pytest, no network, fast)

## Layout

```
backend-systemdesign-playground/
├── README.md
├── CONTRIBUTING.md
├── docs/
│   ├── problems/          # one design-doc per problem (the "what")
│   │   └── rate_limiter.md
│   └── daily/             # one log per day of work (the "how it went")
│       └── day_01_rate_limiter.md
├── src/
│   ├── __init__.py
│   └── day_NN_<name>/     # one package per day
└── tests/
    └── test_day_NN_<name>.py
```

## Daily Workflow

1. Pick a problem (from `docs/problems/` or suggest a new one).
2. `bash scripts/new_day.sh <NN> <problem_name>` scaffolds folders.
3. Write `docs/daily/day_NN_<name>.md` first (design doc).
4. Implement in `src/day_NN_<name>/`.
5. Write the test, run it, commit, push.
6. (Optional) Add the problem to `docs/problems/` if it's a new classic.

## Conventions

- Python 3.11, no Flask/Django — keep it stdlib + a couple of small libs only when the problem demands it (e.g. `redis` for distributed problems).
- Each implementation is **single-file, no surprises**. You should be able to read one file top-to-bottom and understand it.
- Tests must run in <2s and use no network.
- One commit per day. Message format: `Day NN: <short description>`.

## Problem Backlog (suggested order)

- [x] **Day 1: Rate Limiter** — token bucket + sliding window
- [ ] Day 2: URL Shortener — base62 + hash collision handling
- [ ] Day 3: LRU Cache — O(1) get/put
- [ ] Day 4: Consistent Hashing — virtual nodes, rebalancing
- [ ] Day 5: Pub/Sub (in-memory) — fan-out, slow consumers
- [ ] Day 6: Distributed Lock — lease + fencing token
- [ ] Day 7: Idempotency Keys — dedupe retried requests
- [ ] Day 8: Circuit Breaker — open/half-open/closed
- [ ] Day 9: Bloom Filter — probabilistic set membership
- [ ] Day 10: TinyURL-style TinyURL counter — snowflake IDs

Swap, add, or skip as you like. Pick what teaches you the most.
