"""Tests for Day 1: Token-bucket rate limiter.

We use an injected fake clock so tests are deterministic and fast — no
real sleeping.
"""
from __future__ import annotations

import pytest

from src.day_01_rate_limiter import RateLimiter


class FakeClock:
    def __init__(self, t0: float = 1000.0) -> None:
        self.now = t0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def test_burst_then_throttle() -> None:
    """Burst of `capacity` allowed; the next one is rejected."""
    clk = FakeClock()
    rl = RateLimiter(capacity=5, refill_rate=0.0, clock=clk)  # refill_rate=0 for the burst-only test
    for _ in range(5):
        assert rl.allow("alice") is True
    assert rl.allow("alice") is False


def test_refill_over_time() -> None:
    """After waiting, one new token is available."""
    clk = FakeClock()
    rl = RateLimiter(capacity=2, refill_rate=1.0, clock=clk)  # 1 token / sec
    assert rl.allow("bob") is True
    assert rl.allow("bob") is True
    assert rl.allow("bob") is False
    clk.advance(1.0)
    assert rl.allow("bob") is True
    assert rl.allow("bob") is False


def test_clients_are_independent() -> None:
    clk = FakeClock()
    rl = RateLimiter(capacity=1, refill_rate=0.0, clock=clk)
    assert rl.allow("alice") is True
    assert rl.allow("alice") is False
    # Bob still has his own bucket.
    assert rl.allow("bob") is True
    assert rl.allow("bob") is False


def test_capacity_is_capped_after_long_idle() -> None:
    """Tokens never exceed capacity, even after a long idle period."""
    clk = FakeClock()
    rl = RateLimiter(capacity=3, refill_rate=10.0, clock=clk)  # very fast refill
    assert rl.allow("c1") is True
    assert rl.allow("c1") is True
    assert rl.allow("c1") is True
    assert rl.allow("c1") is False
    # Long idle (1 hour of refill-time) should still cap at 3.
    clk.advance(3600.0)
    assert rl.allow("c1") is True
    assert rl.allow("c1") is True
    assert rl.allow("c1") is True
    assert rl.allow("c1") is False


def test_invalid_construction() -> None:
    with pytest.raises(ValueError):
        RateLimiter(capacity=0, refill_rate=1.0)
    # refill_rate == 0 is a valid "burst-only" mode; only negative is rejected.
    RateLimiter(capacity=1, refill_rate=0.0)  # noqa: should not raise
    with pytest.raises(ValueError):
        RateLimiter(capacity=1, refill_rate=-1.0)


def test_thread_safety_smoke() -> None:
    """Hammer the limiter from many threads; total grants == capacity + refills."""
    import threading

    clk = FakeClock()
    capacity = 100
    refill_rate = 0.0
    rl = RateLimiter(capacity=capacity, refill_rate=refill_rate, clock=clk)

    allowed = []
    lock = threading.Lock()

    def worker() -> None:
        for _ in range(20):
            if rl.allow("t1"):
                with lock:
                    allowed.append(1)

    threads = [threading.Thread(target=worker) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    # 200 attempts, capacity 100, no refill => exactly 100 allowed.
    assert len(allowed) == capacity
