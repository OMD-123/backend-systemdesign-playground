"""Consistent hashing implementation for distributed systems.

Provides:
- Consistent hashing ring with virtual nodes
- Minimal reshuffling when nodes join/leave
- Support for weighted nodes
- Thread-safe operations
"""

from __future__ import annotations

import bisect
import hashlib
import threading
from dataclasses import dataclass
from typing import Callable, Generic, Iterator, List, Optional, Tuple, TypeVar

T = TypeVar("T")


@dataclass
class VirtualNode:
    """Represents a virtual node on the hash ring."""
    hash_value: int
    node_id: str
    weight: int = 1


class ConsistentHashing(Generic[T]):
    """
    Consistent hashing ring implementation.
    
    Features:
    - Virtual nodes for better distribution
    - Weighted node support
    - Minimal reshuffling on node changes
    - Thread-safe with read-write lock pattern
    
    Example:
        >>> ring = ConsistentHashing(replicas=150)
        >>> ring.add_node("server1", weight=2)
        >>> ring.add_node("server2", weight=1)
        >>> node = ring.get_node("user123")
    """
    
    def __init__(
        self,
        replicas: int = 100,
        hash_function: Optional[Callable[[str], int]] = None,
    ) -> None:
        """
        Initialize consistent hashing ring.
        
        Args:
            replicas: Number of virtual nodes per physical node
            hash_function: Custom hash function (default: MD5-based)
        """
        self._replicas = replicas
        self._hash_function = hash_function or self._default_hash
        self._ring: List[Tuple[int, str]] = []  # (hash_value, node_id)
        self._nodes: dict[str, dict] = {}  # node_id -> {weight, virtual_nodes}
        self._lock = threading.RLock()
        
    def _default_hash(self, key: str) -> int:
        """Default hash function using MD5."""
        return int(hashlib.md5(key.encode()).hexdigest(), 16)
    
    def _generate_virtual_nodes(
        self, 
        node_id: str, 
        weight: int
    ) -> List[VirtualNode]:
        """Generate virtual nodes for a physical node."""
        virtual_nodes = []
        for i in range(self._replicas * weight):
            # Use node_id + index to distribute virtual nodes
            virtual_key = f"{node_id}::{i}"
            hash_value = self._hash_function(virtual_key)
            virtual_nodes.append(VirtualNode(hash_value, node_id, weight))
        return virtual_nodes
    
    def add_node(self, node_id: str, weight: int = 1) -> None:
        """
        Add a node to the ring.
        
        Args:
            node_id: Unique identifier for the node
            weight: Relative weight (more virtual nodes = higher weight)
        """
        with self._lock:
            if node_id in self._nodes:
                raise ValueError(f"Node {node_id} already exists")
            
            self._nodes[node_id] = {"weight": weight}
            virtual_nodes = self._generate_virtual_nodes(node_id, weight)
            
            # Add to ring and keep sorted
            for vn in virtual_nodes:
                self._ring.append((vn.hash_value, vn.node_id))
            self._ring.sort(key=lambda x: x[0])
    
    def remove_node(self, node_id: str) -> None:
        """
        Remove a node from the ring.
        
        Args:
            node_id: Node to remove
        """
        with self._lock:
            if node_id not in self._nodes:
                raise ValueError(f"Node {node_id} not found")
            
            del self._nodes[node_id]
            # Remove all virtual nodes for this node
            self._ring = [(h, n) for h, n in self._ring if n != node_id]
    
    def get_node(self, key: str) -> Optional[str]:
        """
        Get the node responsible for a key.
        
        Args:
            key: Key to lookup
            
        Returns:
            Node ID responsible for the key, or None if ring is empty
        """
        with self._lock:
            if not self._ring:
                return None
            
            hash_value = self._hash_function(key)
            # Find first node with hash >= key hash
            idx = bisect.bisect_left(self._ring, (hash_value, ""))
            
            # If we've gone past the end, wrap around to first node
            if idx == len(self._ring):
                idx = 0
            
            return self._ring[idx][1]
    
    def get_nodes(self, key: str, count: int = 1) -> List[str]:
        """
        Get multiple distinct nodes for a key (for replication).
        
        Args:
            key: Key to lookup
            count: Number of distinct nodes to return
            
        Returns:
            List of node IDs (may be less than count if ring is small)
        """
        with self._lock:
            if not self._ring or count <= 0:
                return []
            
            if len(self._nodes) == 1:
                # Only one node, return it count times
                node_id = next(iter(self._nodes))
                return [node_id] * min(count, len(self._nodes))
            
            hash_value = self._hash_function(key)
            idx = bisect.bisect_left(self._ring, (hash_value, ""))
            
            results: List[str] = []
            seen: set[str] = set()
            checks = 0
            max_checks = len(self._ring) * 2  # Prevent infinite loop
            
            while len(results) < count and checks < max_checks:
                if idx >= len(self._ring):
                    idx = 0  # Wrap around
                
                node_id = self._ring[idx][1]
                if node_id not in seen:
                    seen.add(node_id)
                    results.append(node_id)
                
                idx += 1
                checks += 1
            
            return results
    
    def get_nodes_with_range(
        self, 
        key: str, 
        count: int = 1
    ) -> List[Tuple[str, Tuple[int, int]]]:
        """
        Get nodes with their hash ranges (useful for debugging).
        
        Returns:
            List of (node_id, (start_hash, end_hash)) tuples
        """
        with self._lock:
            if not self._ring:
                return []
            
            hash_value = self._hash_function(key)
            idx = bisect.bisect_left(self._ring, (hash_value, ""))
            
            results: List[Tuple[str, Tuple[int, int]]] = []
            seen: set[str] = set()
            checks = 0
            max_checks = len(self._ring) * 2
            
            while len(results) < count and checks < max_checks:
                if idx >= len(self._ring):
                    idx = 0
                
                node_id = self._ring[idx][1]
                if node_id not in seen:
                    seen.add(node_id)
                    # Calculate this node's range on the ring
                    start_idx = idx
                    end_idx = (idx + 1) % len(self._ring)
                    start_hash = self._ring[start_idx][0]
                    end_hash = self._ring[end_idx][0]
                    results.append((node_id, (start_hash, end_hash)))
                
                idx += 1
                checks += 1
            
            return results
    
    def node_count(self) -> int:
        """Get number of physical nodes in the ring."""
        with self._lock:
            return len(self._nodes)
    
    def virtual_node_count(self) -> int:
        """Get number of virtual nodes in the ring."""
        with self._lock:
            return len(self._ring)
    
    def get_node_weights(self) -> dict[str, int]:
        """Get current weights for all nodes."""
        with self._lock:
            return {node_id: info["weight"] for node_id, info in self._nodes.items()}
    
    def rebalance_nodes(self, node_weights: dict[str, int]) -> None:
        """
        Rebalance the ring with new node weights.
        
        Args:
            node_weights: Mapping of node_id to new weight
        """
        with self._lock:
            # Remove nodes not in new weights
            current_nodes = set(self._nodes.keys())
            new_nodes = set(node_weights.keys())
            for node_id in current_nodes - new_nodes:
                self.remove_node(node_id)
            
            # Add/update nodes
            for node_id, weight in node_weights.items():
                if node_id in self._nodes:
                    # Update weight if changed
                    if self._nodes[node_id]["weight"] != weight:
                        self.remove_node(node_id)
                        self.add_node(node_id, weight)
                else:
                    # New node
                    self.add_node(node_id, weight)
    
    def __iter__(self) -> Iterator[Tuple[int, str]]:
        """Iterate over virtual nodes in hash order."""
        with self._lock:
            return iter(self._ring.copy())
    
    def __len__(self) -> int:
        """Get number of virtual nodes."""
        with self._lock:
            return len(self._ring)
    
    def __contains__(self, node_id: str) -> bool:
        """Check if node exists in ring."""
        with self._lock:
            return node_id in self._nodes
    
    def debug_ring(self) -> List[Tuple[int, str, int]]:
        """
        Debug view of the ring showing virtual nodes.
        
        Returns:
            List of (hash_value, node_id, virtual_index) tuples
        """
        with self._lock:
            # Count occurrences of each node to get virtual index
            node_counts: dict[str, int] = {}
            result: List[Tuple[int, str, int]] = []
            
            for hash_value, node_id in self._ring:
                count = node_counts.get(node_id, 0)
                result.append((hash_value, node_id, count))
                node_counts[node_id] = count + 1
            
            return result


def run_consistent_hashing_demo() -> None:
    """Demonstrate consistent hashing with node changes."""
    print("=== Consistent Hashing Demo ===")
    
    # Create ring with 100 virtual nodes per physical node
    ring = ConsistentHashing(replicas=100)
    
    # Add initial servers
    print("\nAdding initial servers:")
    ring.add_node("server-A", weight=3)
    ring.add_node("server-B", weight=2)
    ring.add_node("server-C", weight=1)
    
    print(f"Node weights: {ring.get_node_weights()}")
    print(f"Total virtual nodes: {ring.virtual_node_count()}")
    
    # Test key distribution
    test_keys = [
        "user:1001", "user:1002", "user:1003", "user:1004",
        "product:2001", "product:2002", "product:2003",
        "order:3001", "order:3002", "session:4001"
    ]
    
    print("\nKey distribution before changes:")
    distribution: dict[str, int] = {}
    for key in test_keys:
        node = ring.get_node(key)
        distribution[node] = distribution.get(node, 0) + 1
    
    for node, count in sorted(distribution.items()):
        print(f"  {node}: {count} keys")
    
    # Simulate adding a new server
    print("\n--- Adding server-D ---")
    ring.add_node("server-D", weight=2)
    
    print(f"Node weights: {ring.get_node_weights()}")
    print(f"Total virtual nodes: {ring.virtual_node_count()}")
    
    print("\nKey distribution after adding server-D:")
    distribution_after: dict[str, int] = {}
    for key in test_keys:
        node = ring.get_node(key)
        distribution_after[node] = distribution_after.get(node, 0) + 1
    
    for node in sorted(set(distribution.keys()) | set(distribution_after.keys())):
        before = distribution.get(node, 0)
        after = distribution_after.get(node, 0)
        change = after - before
        print(f"  {node}: {before} → {after} ({change:+d})")
    
    # Simulate removing a server
    print("\n--- Removing server-B ---")
    ring.remove_node("server-B")
    
    print(f"Node weights: {ring.get_node_weights()}")
    print(f"Total virtual nodes: {ring.virtual_node_count()}")
    
    print("\nKey distribution after removing server-B:")
    distribution_after2: dict[str, int] = {}
    for key in test_keys:
        node = ring.get_node(key)
        distribution_after2[node] = distribution_after2.get(node, 0) + 1
    
    for node in sorted(set(distribution_after.keys()) | set(distribution_after2.keys())):
        before = distribution_after.get(node, 0)
        after = distribution_after2.get(node, 0)
        change = after - before
        print(f"  {node}: {before} → {after} ({change:+d})")
    
    # Show replication example
    print("\n=== Replication Example ===")
    key = "user:12345"
    primary = ring.get_node(key)
    replicas = ring.get_nodes(key, count=3)
    
    print(f"Key: {key}")
    print(f"Primary node: {primary}")
    print(f"Replica nodes: {replicas}")
    
    # Show hash ranges
    print("\n=== Hash Ranges (Debug) ===")
    ranges = ring.get_nodes_with_range(key, count=3)
    for node_id, (start, end) in ranges:
        print(f"Node {node_id}: hash range [{start}, {end})")


if __name__ == "__main__":
    run_consistent_hashing_demo()