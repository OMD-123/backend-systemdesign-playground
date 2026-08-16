"""Day 1: Rate Limiter.

Implements a per-client token bucket. Thread-safe. Clock is injectable so
tests don't have to sleep.

Design doc: docs/daily/day_01_rate_limiter.md
Problem background: docs/problems/rate_limiter.md
"""
from __future__ import annotations

from threading import Lock
from time import monotonic
from typing import Callable


class TokenBucket:
    """One bucket per client.

    `capacity` is the max tokens (burst size).
    `refill_rate` is tokens added per second.
    """

    def __init__(
        self,
        capacity: int,
        refill_rate: float,
        *,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be > 0")
        if refill_rate < 0:
            raise ValueError("refill_rate must be >= 0")
        # refill_rate == 0 is allowed: it means a fixed burst quota, no
        # replenishment (useful for one-shot rate limiters like "5 invites
        # per user, ever").
        self.capacity = capacity
        self.refill_rate = refill_rate
        self._clock = clock
        # Lazy-init buckets on first request per client_id.
        self._buckets: dict[str, tuple[float, float]] = {}
        self._lock = Lock()

    def _refill(self, client_id: str, now: float) -> float:
        tokens, last = self._buckets.get(client_id, (float(self.capacity), now))
        # Add tokens for the elapsed time, capped at capacity.
        elapsed = max(0.0, now - last)
        tokens = min(float(self.capacity), tokens + elapsed * self.refill_rate)
        return tokens

    def allow(self, client_id: str) -> bool:
        """Try to consume 1 token. Returns True if allowed."""
        now = self._clock()
        with self._lock:
            tokens = self._refill(client_id, now)
            if tokens >= 1.0:
                self._buckets[client_id] = (tokens - 1.0, now)
                return True
            # No token: store the (unchanged-but-refreshed) state so the
            # caller doesn't "lose" accrued tokens while throttled.
            self._buckets[client_id] = (tokens, now)
            return False


# Friendly alias used in the test and any future FastAPI integration.
RateLimiter = TokenBucket
