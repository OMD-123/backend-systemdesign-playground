"""Tests for day 09: distributed_lock."""

from __future__ import annotations

import time
from unittest.mock import MagicMock, patch

import pytest

from src.day_09_distributed_lock.service import (
    DistributedLock,
    LockAcquisitionError,
    LockConfig,
    LockNotOwnedError,
    run,
)


class TestDistributedLock:
    """Test DistributedLock class."""

    def setup_method(self):
        """Create a mock Redis client for each test."""
        self.mock_redis = MagicMock()
        self.resource = "test-resource"
        self.config = LockConfig(
            ttl_ms=5000,
            retry_interval_ms=50,
            max_retries=3,
            auto_renew=False,
        )

    def test_acquire_success_first_try(self):
        """Lock acquired on first attempt."""
        self.mock_redis.evalsha.return_value = 1
        self.mock_redis.script_load.return_value = "sha123"

        lock = DistributedLock(self.mock_redis, self.resource, self.config)
        token = lock.acquire(blocking=False)

        assert token == lock._token
        assert lock.is_acquired() is True
        assert self.mock_redis.evalsha.call_count == 1

    def test_acquire_fails_non_blocking(self):
        """Non-blocking acquire raises when lock unavailable."""
        self.mock_redis.evalsha.return_value = 0
        self.mock_redis.script_load.return_value = "sha123"

        lock = DistributedLock(self.mock_redis, self.resource, self.config)

        with pytest.raises(LockAcquisitionError):
            lock.acquire(blocking=False)

        assert lock.is_acquired() is False

    def test_acquire_blocks_then_succeeds(self):
        """Blocking acquire retries and eventually succeeds."""
        self.mock_redis.evalsha.side_effect = [0, 0, 1]
        self.mock_redis.script_load.return_value = "sha123"

        lock = DistributedLock(self.mock_redis, self.resource, self.config)
        token = lock.acquire(blocking=True, timeout=2.0)

        assert token == lock._token
        assert lock.is_acquired() is True
        assert self.mock_redis.evalsha.call_count == 3

    def test_acquire_blocks_then_times_out(self):
        """Blocking acquire times out after max retries."""
        self.mock_redis.evalsha.return_value = 0
        self.mock_redis.script_load.return_value = "sha123"

        lock = DistributedLock(self.mock_redis, self.resource, self.config)

        with pytest.raises(LockAcquisitionError):
            lock.acquire(blocking=True, timeout=0.1)

        assert lock.is_acquired() is False

    def test_release_success(self):
        """Release succeeds when we own the lock."""
        self.mock_redis.evalsha.side_effect = [1, 1]  # acquire, release
        self.mock_redis.script_load.return_value = "sha123"

        lock = DistributedLock(self.mock_redis, self.resource, self.config)
        token = lock.acquire(blocking=False)
        result = lock.release(token)

        assert result is True
        assert lock.is_acquired() is False

    def test_release_fails_wrong_token(self):
        """Release fails with wrong token."""
        self.mock_redis.evalsha.side_effect = [1, 0]  # acquire, release fails
        self.mock_redis.script_load.return_value = "sha123"

        lock = DistributedLock(self.mock_redis, self.resource, self.config)
        token = lock.acquire(blocking=False)

        with pytest.raises(LockNotOwnedError):
            lock.release("wrong-token")

        assert lock.is_acquired() is True  # still held

    def test_release_fails_not_acquired(self):
        """Release fails when lock not acquired."""
        self.mock_redis.script_load.return_value = "sha123"

        lock = DistributedLock(self.mock_redis, self.resource, self.config)

        with pytest.raises(LockNotOwnedError):
            lock.release()

    def test_extend_success(self):
        """Extend succeeds when we own the lock."""
        self.mock_redis.evalsha.side_effect = [1, 1]  # acquire, extend
        self.mock_redis.script_load.return_value = "sha123"

        lock = DistributedLock(self.mock_redis, self.resource, self.config)
        token = lock.acquire(blocking=False)
        result = lock.extend(token, ttl_ms=10000)

        assert result is True

    def test_extend_fails_not_owned(self):
        """Extend fails when we don't own the lock."""
        self.mock_redis.evalsha.side_effect = [1, 0]
        self.mock_redis.script_load.return_value = "sha123"

        lock = DistributedLock(self.mock_redis, self.resource, self.config)
        token = lock.acquire(blocking=False)

        with pytest.raises(LockNotOwnedError):
            lock.extend("wrong-token")

    def test_context_manager(self):
        """Context manager acquires and releases automatically."""
        self.mock_redis.evalsha.side_effect = [1, 1]
        self.mock_redis.script_load.return_value = "sha123"

        lock = DistributedLock(self.mock_redis, self.resource, self.config)

        with lock:
            assert lock.is_acquired() is True

        assert lock.is_acquired() is False
        assert self.mock_redis.evalsha.call_count == 2

    def test_context_manager_with_exception(self):
        """Context manager releases even when exception raised."""
        self.mock_redis.evalsha.side_effect = [1, 1]
        self.mock_redis.script_load.return_value = "sha123"

        lock = DistributedLock(self.mock_redis, self.resource, self.config)

        with pytest.raises(ValueError):
            with lock:
                raise ValueError("test error")

        assert lock.is_acquired() is False

    def test_acquire_context_manager(self):
        """acquire_context() context manager works."""
        self.mock_redis.evalsha.side_effect = [1, 1]
        self.mock_redis.script_load.return_value = "sha123"

        lock = DistributedLock(self.mock_redis, self.resource, self.config)

        with lock.acquire_context(blocking=False) as token:
            assert token == lock._token
            assert lock.is_acquired() is True

        assert lock.is_acquired() is False

    def test_double_acquire_raises(self):
        """Acquiring twice on same instance raises."""
        self.mock_redis.evalsha.return_value = 1
        self.mock_redis.script_load.return_value = "sha123"

        lock = DistributedLock(self.mock_redis, self.resource, self.config)
        lock.acquire(blocking=False)

        with pytest.raises(RuntimeError):
            lock.acquire(blocking=False)


class TestRunFunction:
    """Test the convenience run() function."""

    def test_run_success(self):
        """run() executes critical section and releases lock."""
        mock_redis = MagicMock()
        mock_redis.evalsha.side_effect = [1, 1]  # acquire, release
        mock_redis.script_load.return_value = "sha123"

        def critical_section(token):
            return f"done-{token}"

        result = run(mock_redis, "resource", critical_section, blocking=False)

        assert result.startswith("done-")

    def test_run_propagates_exception(self):
        """run() releases lock even when critical section raises."""
        mock_redis = MagicMock()
        mock_redis.evalsha.side_effect = [1, 1]
        mock_redis.script_load.return_value = "sha123"

        def critical_section(token):
            raise ValueError("critical error")

        with pytest.raises(ValueError, match="critical error"):
            run(mock_redis, "resource", critical_section, blocking=False)

        # Lock should still be released (2 evalsha calls: acquire + release)
        assert mock_redis.evalsha.call_count == 2


class TestLockConfig:
    """Test LockConfig defaults and customization."""

    def test_default_config(self):
        """Default config has sensible values."""
        config = LockConfig()
        assert config.ttl_ms == 10_000
        assert config.retry_interval_ms == 100
        assert config.max_retries == 50
        assert config.auto_renew is False
        assert config.renew_margin_ms == 2_000

    def test_custom_config(self):
        """Custom config values are respected."""
        config = LockConfig(
            ttl_ms=5000,
            retry_interval_ms=200,
            max_retries=10,
            auto_renew=True,
            renew_margin_ms=1000,
        )
        assert config.ttl_ms == 5000
        assert config.retry_interval_ms == 200
        assert config.max_retries == 10
        assert config.auto_renew is True
        assert config.renew_margin_ms == 1000


if __name__ == "__main__":
    pytest.main([__file__, "-v"])