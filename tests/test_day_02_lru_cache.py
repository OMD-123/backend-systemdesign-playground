"""Tests for Day 2: LRU Cache."""
from __future__ import annotations

import pytest

from src.day_02_lru_cache import LRUCache


class TestBasic:
    def test_missing_key_returns_none(self) -> None:
        c: LRUCache[str, int] = LRUCache(2)
        assert c.get("x") is None

    def test_put_then_get(self) -> None:
        c: LRUCache[str, int] = LRUCache(2)
        c.put("a", 1)
        assert c.get("a") == 1

    def test_overwrite_updates_value(self) -> None:
        c: LRUCache[str, int] = LRUCache(2)
        c.put("a", 1)
        c.put("a", 2)
        assert c.get("a") == 2
        assert len(c) == 1

    def test_contains(self) -> None:
        c: LRUCache[str, int] = LRUCache(2)
        c.put("a", 1)
        assert "a" in c
        assert "b" not in c


class TestEviction:
    def test_evicts_lru_on_overflow(self) -> None:
        c: LRUCache[str, int] = LRUCache(2)
        c.put("a", 1)
        c.put("b", 2)
        c.put("c", 3)  # should evict "a"
        assert c.get("a") is None
        assert c.get("b") == 2
        assert c.get("c") == 3
        assert len(c) == 2

    def test_get_marks_as_mru(self) -> None:
        c: LRUCache[str, int] = LRUCache(2)
        c.put("a", 1)
        c.put("b", 2)
        # Touch "a" so "b" becomes the LRU.
        assert c.get("a") == 1
        c.put("c", 3)  # should evict "b"
        assert c.get("b") is None
        assert c.get("a") == 1
        assert c.get("c") == 3

    def test_put_existing_key_does_not_evict(self) -> None:
        c: LRUCache[str, int] = LRUCache(2)
        c.put("a", 1)
        c.put("b", 2)
        c.put("a", 10)  # update, not insert
        assert len(c) == 2
        c.put("c", 3)  # should evict "b"
        assert c.get("b") is None
        assert c.get("a") == 10
        assert c.get("c") == 3


class TestEdgeCases:
    def test_capacity_one(self) -> None:
        c: LRUCache[str, int] = LRUCache(1)
        c.put("a", 1)
        c.put("b", 2)  # evicts "a"
        assert c.get("a") is None
        assert c.get("b") == 2

    def test_repeated_gets_do_not_evict(self) -> None:
        c: LRUCache[str, int] = LRUCache(2)
        c.put("a", 1)
        c.put("b", 2)
        for _ in range(10):
            assert c.get("a") == 1
        # "a" is still MRU, "b" is LRU -> next insert evicts "b"
        c.put("c", 3)
        assert c.get("b") is None
        assert c.get("a") == 1

    def test_invalid_capacity(self) -> None:
        with pytest.raises(ValueError):
            LRUCache(0)
        with pytest.raises(ValueError):
            LRUCache(-3)


class TestThreadSafety:
    def test_concurrent_puts_dont_exceed_capacity(self) -> None:
        import threading

        cap = 100
        c: LRUCache[int, int] = LRUCache(cap)
        errors: list[BaseException] = []

        def worker(start: int) -> None:
            try:
                for i in range(start, start + 500):
                    c.put(i, i)
            except BaseException as e:  # pragma: no cover
                errors.append(e)

        threads = [threading.Thread(target=worker, args=(t * 1000,)) for t in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors
        assert len(c) <= cap