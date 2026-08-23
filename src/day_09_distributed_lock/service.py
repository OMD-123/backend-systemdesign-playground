"""Core logic for day 09: distributed_lock.

Redis-backed distributed lock with:
- Atomic acquire/release via Lua scripts
- TTL-based auto-expiry
- Optional lock renewal (watchdog)
- Context manager support
"""

from __future__ import annotations

import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Optional

import redis


# Lua script for atomic lock acquisition
# Returns 1 if acquired, 0 if not
ACQUIRE_SCRIPT = """
if redis.call('set', KEYS[1], ARGV[1], 'nx', 'px', ARGV[2]) then
    return 1
else
    return 0
end
"""

# Lua script for atomic lock release (only if we own it)
# Returns 1 if released, 0 if not owned
RELEASE_SCRIPT = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
else
    return 0
end
"""

# Lua script for atomic lock extension (only if we own it)
# Returns 1 if extended, 0 if not owned
EXTEND_SCRIPT = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('pexpire', KEYS[1], ARGV[2])
else
    return 0
end
"""


@dataclass
class LockConfig:
    """Configuration for distributed lock behavior."""
    ttl_ms: int = 10_000          # Lock TTL in milliseconds
    retry_interval_ms: int = 100  # Time between acquire attempts
    max_retries: int = 50         # Max acquire attempts (None = infinite)
    auto_renew: bool = False      # Start background renewal thread
    renew_margin_ms: int = 2_000  # Renew before TTL expires by this margin


class LockAcquisitionError(Exception):
    """Raised when lock cannot be acquired within retry budget."""
    pass


class LockNotOwnedError(Exception):
    """Raised when trying to release/extend a lock we don't own."""
    pass


class DistributedLock:
    """
    Redis-backed distributed mutual exclusion lock.
    
    Usage:
        lock = DistributedLock(redis_client, "my-resource")
        with lock.acquire():
            # critical section
            do_work()
    
    Or manually:
        token = lock.acquire(blocking=True)
        try:
            do_work()
        finally:
            lock.release(token)
    """
    
    def __init__(
        self,
        client: redis.Redis,
        resource: str,
        config: Optional[LockConfig] = None,
    ) -> None:
        self._client = client
        self._resource = f"lock:{resource}"
        self._config = config or LockConfig()
        self._token = str(uuid.uuid4())
        self._acquired = False
        self._renewal_thread: Optional[threading.Thread] = None
        self._stop_renewal_event = threading.Event()
        
        # Register Lua scripts
        self._acquire_sha = client.script_load(ACQUIRE_SCRIPT)
        self._release_sha = client.script_load(RELEASE_SCRIPT)
        self._extend_sha = client.script_load(EXTEND_SCRIPT)
    
    def acquire(self, blocking: bool = True, timeout: Optional[float] = None) -> str:
        """
        Acquire the lock.
        
        Args:
            blocking: If True, retry until acquired or timeout. If False, single attempt.
            timeout: Max seconds to wait (None = use max_retries * retry_interval).
        
        Returns:
            Lock token (opaque string) that must be passed to release().
        
        Raises:
            LockAcquisitionError: If lock couldn't be acquired.
        """
        if self._acquired:
            raise RuntimeError("Lock already acquired by this instance")
        
        deadline = time.time() + timeout if timeout else None
        retries = 0
        
        while True:
            # Try to acquire
            result = self._client.evalsha(
                self._acquire_sha,
                1,  # number of keys
                self._resource,
                self._token,
                self._config.ttl_ms,
            )
            
            if result == 1:
                self._acquired = True
                if self._config.auto_renew:
                    self._start_renewal()
                return self._token
            
            if not blocking:
                raise LockAcquisitionError("Lock not available (non-blocking)")
            
            # Check timeout / retry budget
            if deadline and time.time() >= deadline:
                raise LockAcquisitionError(f"Lock acquisition timed out after {timeout}s")
            
            retries += 1
            if self._config.max_retries and retries >= self._config.max_retries:
                raise LockAcquisitionError(f"Lock acquisition failed after {retries} retries")
            
            time.sleep(self._config.retry_interval_ms / 1000.0)
    
    def release(self, token: Optional[str] = None) -> bool:
        """
        Release the lock.
        
        Args:
            token: Lock token from acquire(). Defaults to this instance's token.
        
        Returns:
            True if lock was released, False if we didn't own it.
        
        Raises:
            LockNotOwnedError: If token doesn't match our acquired lock.
        """
        if not self._acquired:
            raise LockNotOwnedError("Lock not acquired by this instance")
        
        token = token or self._token
        if token != self._token:
            raise LockNotOwnedError("Token mismatch")
        
        self._stop_renewal()
        
        result = self._client.evalsha(
            self._release_sha,
            1,
            self._resource,
            token,
        )
        
        self._acquired = False
        return result == 1
    
    def extend(self, token: Optional[str] = None, ttl_ms: Optional[int] = None) -> bool:
        """
        Extend lock TTL (only if we own it).
        
        Args:
            token: Lock token from acquire(). Defaults to this instance's token.
            ttl_ms: New TTL in ms. Defaults to config.ttl_ms.
        
        Returns:
            True if extended, False if we didn't own it.
        """
        if not self._acquired:
            raise LockNotOwnedError("Lock not acquired by this instance")
        
        token = token or self._token
        if token != self._token:
            raise LockNotOwnedError("Token mismatch")
        
        ttl_ms = ttl_ms or self._config.ttl_ms
        
        result = self._client.evalsha(
            self._extend_sha,
            1,
            self._resource,
            token,
            ttl_ms,
        )
        return result == 1
    
    def is_acquired(self) -> bool:
        """Check if this instance currently holds the lock."""
        return self._acquired
    
    def _start_renewal(self) -> None:
        """Start background thread to renew lock before expiry."""
        self._stop_renewal.clear()
        self._renewal_thread = threading.Thread(target=self._renewal_loop, daemon=True)
        self._renewal_thread.start()
    
    def _stop_renewal(self) -> None:
        """Stop background renewal thread."""
        self._stop_renewal_event.set()
        if self._renewal_thread and self._renewal_thread.is_alive():
            self._renewal_thread.join(timeout=1.0)
    
    def _renewal_loop(self) -> None:
        """Background loop to extend lock TTL."""
        interval = (self._config.ttl_ms - self._config.renew_margin_ms) / 1000.0
        if interval <= 0:
            interval = 1.0
        
        while not self._stop_renewal_event.wait(interval):
            try:
                self.extend()
            except Exception:
                # Log in production; here we just stop
                break
    
    @contextmanager
    def acquire_context(self, blocking: bool = True, timeout: Optional[float] = None):
        """Context manager for lock acquisition."""
        token = self.acquire(blocking=blocking, timeout=timeout)
        try:
            yield token
        finally:
            self.release(token)
    
    def __enter__(self) -> "DistributedLock":
        self.acquire()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.release()


import threading  # placed after class to avoid forward reference issues


def run(
    client: redis.Redis,
    resource: str,
    critical_section: callable,
    config: Optional[LockConfig] = None,
    blocking: bool = True,
    timeout: Optional[float] = None,
) -> any:
    """
    Convenience function: acquire lock, run critical section, release lock.
    
    Args:
        client: Redis client
        resource: Resource name to lock
        critical_section: Callable that receives the lock token
        config: Optional LockConfig
        blocking: Whether to block on acquire
        timeout: Acquire timeout in seconds
    
    Returns:
        Whatever critical_section returns
    
    Raises:
        LockAcquisitionError: If lock couldn't be acquired
    """
    lock = DistributedLock(client, resource, config)
    token = lock.acquire(blocking=blocking, timeout=timeout)
    try:
        return critical_section(token)
    finally:
        lock.release(token)