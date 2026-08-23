# Day 09: distributed_lock

## Goal
Implement a Redis-backed distributed mutual exclusion lock with atomic acquire/release, TTL-based auto-expiry, optional automatic renewal, and context manager support.

## API / Interface

### `LockConfig`
Configuration dataclass:
- `ttl_ms: int = 10_000` — Lock TTL in milliseconds
- `retry_interval_ms: int = 100` — Time between acquire attempts
- `max_retries: int = 50` — Max acquire attempts (None = infinite)
- `auto_renew: bool = False` — Start background renewal thread
- `renew_margin_ms: int = 2_000` — Renew before TTL expires by this margin

### `DistributedLock(client, resource, config=None)`
Main lock class.

**Methods:**
- `acquire(blocking=True, timeout=None) -> str` — Acquire lock, return token
- `release(token=None) -> bool` — Release lock, return True if released
- `extend(token=None, ttl_ms=None) -> bool` — Extend lock TTL
- `is_acquired() -> bool` — Check if this instance holds the lock
- `acquire_context(blocking=True, timeout=None)` — Context manager
- `__enter__()` / `__exit__()` — Context manager protocol

### `run(client, resource, critical_section, config=None, blocking=True, timeout=None) -> Any`
Convenience function: acquire lock, run critical section, release lock.

### Exceptions
- `LockAcquisitionError` — Could not acquire lock within budget
- `LockNotOwnedError` — Release/extend called without owning lock

## Approach
- **Atomic operations via Lua scripts** — All Redis operations (acquire, release, extend) execute atomically on the server using `EVALSHA`. This prevents race conditions between check-and-set.
- **Unique token per lock instance** — Each lock gets a UUID. Release/extend only succeed if the token matches, preventing accidental release of another holder's lock.
- **TTL-based auto-expiry** — Locks automatically expire if holder crashes (using Redis `PX` milliseconds TTL).
- **Optional watchdog renewal** — Background thread extends TTL before expiry (configurable margin).
- **Blocking with retry budget** — Configurable retry interval, max retries, and overall timeout.

### Lua Scripts
1. **Acquire**: `SET key token NX PX ttl` — Only sets if not exists, with TTL
2. **Release**: `GET key == token ? DEL key : 0` — Only deletes if we own it
3. **Extend**: `GET key == token ? PEXPIRE key ttl : 0` — Only extends if we own it

## Complexity
- **Acquire**: O(1) Redis round-trip per attempt
- **Release**: O(1) Redis round-trip
- **Extend**: O(1) Redis round-trip
- **Space**: O(1) per lock (single Redis key)

## Trade-offs
| Aspect | Choice | Rationale |
|--------|--------|-----------|
| **Consistency** | Strong (atomic Lua) | Prevents split-brain; no stale reads |
| **Availability** | CP (Redis is single-leader) | If Redis down, no locks work |
| **Fairness** | None (random retry) | Simple; add queue for FIFO if needed |
| **Reentrancy** | Not supported | Simpler; add owner+count in value if needed |
| **Clock sync** | TTL in ms on server | No client clock dependency |

## Edge cases
- **Redis connection failure during acquire** — Propagates exception; caller retries
- **Lock expires during critical section** — Another process can acquire; use longer TTL or auto-renew
- **Network partition** — Lock auto-expires on Redis side; no split-brain
- **Double acquire on same instance** — Raises `RuntimeError`
- **Release with wrong token** — Raises `LockNotOwnedError`
- **Context manager with exception** — Lock still released in `__exit__`
- **Renewal thread crash** — Lock expires naturally; no deadlock

## Test plan
- Unit tests mock Redis client (17 tests covering all paths)
- Key scenarios:
  - Acquire success/failure (blocking/non-blocking)
  - Release success/wrong token/not owned
  - Extend success/failure
  - Context managers (normal, exception, acquire_context)
  - Double acquire prevention
  - Convenience `run()` function
  - Config defaults and customization