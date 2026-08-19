"""Day 2: LRU Cache.

Classic Least Recently Used cache with O(1) get and put.

- `capacity` is the max number of items.
- `get(key)` returns the value and marks the entry as most-recently used.
- `put(key, value)` inserts/updates and evicts the LRU entry when full.

Data structure: hashmap (key -> node) + doubly-linked list (MRU <-> LRU).
The head holds the most-recently used item; the tail holds the LRU.

Thread-safe via a single `threading.Lock`. The lock is held across the
list mutations and dict ops so a concurrent get/put never observes a half-
moved node.

Design doc: docs/daily/day_02_lru_cache.md
"""
from __future__ import annotations

from threading import Lock
from typing import Generic, TypeVar

K = TypeVar("K")
V = TypeVar("V")


class _Node(Generic[K, V]):
    __slots__ = ("key", "value", "prev", "next")

    def __init__(self, key: K, value: V) -> None:
        self.key = key
        self.value = value
        self.prev: _Node[K, V] | None = None
        self.next: _Node[K, V] | None = None


class LRUCache(Generic[K, V]):
    """LRU cache with O(1) get/put."""

    def __init__(self, capacity: int) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be > 0")
        self._capacity = capacity
        self._map: dict[K, _Node[K, V]] = {}
        self._lock = Lock()
        # Sentinel head/tail. head.next is MRU, tail.prev is LRU.
        self._head: _Node[K, V] = _Node(None, None)  # type: ignore[arg-type]
        self._tail: _Node[K, V] = _Node(None, None)  # type: ignore[arg-type]
        self._head.next = self._tail
        self._tail.prev = self._head

    # ---- internal helpers (assume lock is held) -----------------------

    def _remove(self, node: _Node[K, V]) -> None:
        prev = node.prev
        nxt = node.next
        assert prev is not None and nxt is not None
        prev.next = nxt
        nxt.prev = prev
        node.prev = None
        node.next = None

    def _add_to_front(self, node: _Node[K, V]) -> None:
        # Insert right after head (the MRU position).
        node.prev = self._head
        node.next = self._head.next
        assert self._head.next is not None
        self._head.next.prev = node
        self._head.next = node

    def _move_to_front(self, node: _Node[K, V]) -> None:
        self._remove(node)
        self._add_to_front(node)

    def _pop_lru(self) -> _Node[K, V] | None:
        lru = self._tail.prev
        if lru is None or lru is self._head:
            return None  # empty
        self._remove(lru)
        return lru

    # ---- public API ---------------------------------------------------

    def get(self, key: K) -> V | None:
        """Return value for `key` (marks as MRU). None if missing."""
        with self._lock:
            node = self._map.get(key)
            if node is None:
                return None
            self._move_to_front(node)
            return node.value

    def put(self, key: K, value: V) -> None:
        """Insert or update `key`. Evicts LRU if over capacity."""
        with self._lock:
            node = self._map.get(key)
            if node is not None:
                node.value = value
                self._move_to_front(node)
                return
            if len(self._map) >= self._capacity:
                evicted = self._pop_lru()
                if evicted is not None:
                    del self._map[evicted.key]
            new_node = _Node(key, value)
            self._add_to_front(new_node)
            self._map[key] = new_node

    def __len__(self) -> int:
        with self._lock:
            return len(self._map)

    def __contains__(self, key: K) -> bool:
        with self._lock:
            return key in self._map


# Alias keeps the public API consistent with day 1 style.
Cache = LRUCache