"""Tests for day 10: consistent_hashing."""

from __future__ import annotations

import pytest

from src.day_10_consistent_hashing.service import ConsistentHashing


class TestConsistentHashing:
    """Test ConsistentHashing class."""

    def test_init_default(self):
        """Test default initialization."""
        ch = ConsistentHashing()
        assert ch._replicas == 100
        assert ch.node_count() == 0
        assert ch.virtual_node_count() == 0

    def test_init_custom_replicas(self):
        """Test initialization with custom replicas."""
        ch = ConsistentHashing(replicas=50)
        assert ch._replicas == 50

    def test_add_node(self):
        """Test adding a node."""
        ch = ConsistentHashing(replicas=10)
        ch.add_node("node1", weight=2)
        
        assert ch.node_count() == 1
        assert ch.virtual_node_count() == 20  # 10 replicas * weight 2
        assert "node1" in ch

    def test_add_node_duplicate_raises(self):
        """Test adding duplicate node raises ValueError."""
        ch = ConsistentHashing()
        ch.add_node("node1")
        with pytest.raises(ValueError, match="already exists"):
            ch.add_node("node1")

    def test_remove_node(self):
        """Test removing a node."""
        ch = ConsistentHashing(replicas=10)
        ch.add_node("node1", weight=2)
        ch.add_node("node2", weight=1)
        
        assert ch.node_count() == 2
        ch.remove_node("node1")
        assert ch.node_count() == 1
        assert "node1" not in ch
        assert ch.virtual_node_count() == 10  # only node2 remains

    def test_remove_node_missing_raises(self):
        """Test removing missing node raises ValueError."""
        ch = ConsistentHashing()
        with pytest.raises(ValueError, match="not found"):
            ch.remove_node("node1")

    def test_get_node_empty_ring(self):
        """Test get_node on empty ring returns None."""
        ch = ConsistentHashing()
        assert ch.get_node("key") is None

    def test_get_node_single_node(self):
        """Test get_node with single node."""
        ch = ConsistentHashing(replicas=10)
        ch.add_node("node1")
        assert ch.get_node("any-key") == "node1"

    def test_get_node_distribution(self):
        """Test that keys are distributed among nodes."""
        ch = ConsistentHashing(replicas=100)
        ch.add_node("node-A", weight=3)
        ch.add_node("node-B", weight=2)
        ch.add_node("node-C", weight=1)
        
        # Distribute many keys
        keys = [f"key-{i}" for i in range(1000)]
        counts = {"node-A": 0, "node-B": 0, "node-C": 0}
        
        for key in keys:
            node = ch.get_node(key)
            counts[node] += 1
        
        # With weights 3:2:1, expect roughly 50%:33%:17%
        total = sum(counts.values())
        assert counts["node-A"] > total * 0.45  # Allow some variance
        assert counts["node-B"] > total * 0.25
        assert counts["node-C"] > total * 0.10

    def test_get_node_consistency(self):
        """Test that same key always returns same node."""
        ch = ConsistentHashing(replicas=100)
        ch.add_node("node1")
        ch.add_node("node2")
        ch.add_node("node3")
        
        key = "consistent-key"
        node1 = ch.get_node(key)
        node2 = ch.get_node(key)
        node3 = ch.get_node(key)
        
        assert node1 == node2 == node3

    def test_get_nodes_replication(self):
        """Test getting multiple distinct nodes for replication."""
        ch = ConsistentHashing(replicas=100)
        ch.add_node("A", weight=1)
        ch.add_node("B", weight=1)
        ch.add_node("C", weight=1)
        ch.add_node("D", weight=1)
        
        key = "replication-key"
        nodes = ch.get_nodes(key, count=3)
        
        assert len(nodes) == 3
        assert len(set(nodes)) == 3  # All distinct
        assert all(node in ["A", "B", "C", "D"] for node in nodes)

    def test_get_nodes_fewer_than_available(self):
        """Test getting nodes when requesting more than available."""
        ch = ConsistentHashing(replicas=50)
        ch.add_node("node1")
        ch.add_node("node2")
        
        # Request 5 nodes but only 2 exist
        nodes = ch.get_nodes("key", count=5)
        assert len(nodes) == 2
        assert set(nodes) == {"node1", "node2"}

    def test_get_nodes_single_node_ring(self):
        """Test get_nodes with single node ring."""
        ch = ConsistentHashing(replicas=50)
        ch.add_node("only-node")
        
        nodes = ch.get_nodes("key", count=3)
        # With single node ring, we only get 1 distinct node (it's the only one)
        assert len(nodes) == 1
        assert nodes == ["only-node"]

    def test_get_nodes_empty_ring(self):
        """Test get_nodes on empty ring."""
        ch = ConsistentHashing()
        nodes = ch.get_nodes("key", count=3)
        assert nodes == []

    def test_add_node_weighted(self):
        """Test that weighted nodes get more virtual nodes."""
        ch = ConsistentHashing(replicas=10)
        ch.add_node("light", weight=1)
        ch.add_node("heavy", weight=3)
        
        # heavy should have 3x the virtual nodes of light
        # We can't directly access virtual nodes, but we can check distribution
        keys = [f"key-{i}" for i in range(1000)]
        light_count = sum(1 for k in keys if ch.get_node(k) == "light")
        heavy_count = sum(1 for k in keys if ch.get_node(k) == "heavy")
        
        # heavy should get roughly 3x more keys
        assert heavy_count > light_count * 2.5  # Allow variance

    def test_remove_all_nodes(self):
        """Test removing all nodes."""
        ch = ConsistentHashing(replicas=10)
        ch.add_node("A")
        ch.add_node("B")
        ch.add_node("C")
        
        assert ch.node_count() == 3
        
        ch.remove_node("A")
        ch.remove_node("B")
        ch.remove_node("C")
        
        assert ch.node_count() == 0
        assert ch.virtual_node_count() == 0
        assert ch.get_node("any-key") is None

    def test_rebalance_nodes(self):
        """Test rebalancing node weights."""
        ch = ConsistentHashing(replicas=50)
        ch.add_node("A", weight=1)
        ch.add_node("B", weight=1)
        ch.add_node("C", weight=1)
        
        # Initial distribution should be roughly equal
        keys = [f"key-{i}" for i in range(300)]
        before = {"A": 0, "B": 0, "C": 0}
        for k in keys:
            before[ch.get_node(k)] += 1
        
        # Rebalance: A gets weight 3, B weight 1, C weight 1
        ch.rebalance_nodes({"A": 3, "B": 1, "C": 1})
        
        # After rebalance, A should get about 60% of keys
        after = {"A": 0, "B": 0, "C": 0}
        for k in keys:
            after[ch.get_node(k)] += 1
        
        total = sum(after.values())
        assert after["A"] > total * 0.5  # A should have majority
        assert after["B"] < total * 0.3
        assert after["C"] < total * 0.3

    def test_get_node_weights(self):
        """Test getting node weights."""
        ch = ConsistentHashing()
        ch.add_node("node1", weight=5)
        ch.add_node("node2", weight=3)
        
        weights = ch.get_node_weights()
        assert weights == {"node1": 5, "node2": 3}

    def test_len_and_iter(self):
        """Test __len__ and __iter__."""
        ch = ConsistentHashing(replicas=10)
        ch.add_node("A", weight=2)  # 20 virtual nodes
        ch.add_node("B", weight=1)  # 10 virtual nodes
        
        assert len(ch) == 30
        
        # Iterate should give (hash, node_id) tuples
        items = list(ch)
        assert len(items) == 30
        assert all(isinstance(item, tuple) and len(item) == 2 for item in items)
        assert all(isinstance(item[0], int) and isinstance(item[1], str) for item in items)
        
        # Check ordering by hash
        hashes = [item[0] for item in items]
        assert hashes == sorted(hashes)

    def test_contains(self):
        """Test __contains__."""
        ch = ConsistentHashing()
        assert "node1" not in ch
        ch.add_node("node1")
        assert "node1" in ch
        ch.remove_node("node1")
        assert "node1" not in ch

    def test_debug_ring(self):
        """Test debug_ring method."""
        ch = ConsistentHashing(replicas=2)  # Small replicas for predictable output
        ch.add_node("X", weight=1)
        ch.add_node("Y", weight=2)  # Should have 4 virtual nodes
        
        debug = ch.debug_ring()
        # X has 1 replica * weight 1 = 2 virtual nodes
        # Y has 2 replicas * weight 2 = 4 virtual nodes
        assert len(debug) == 6  # 2 + 4 virtual nodes
        
        # Check that X appears twice, Y appears four times
        x_count = sum(1 for _, node_id, _ in debug if node_id == "X")
        y_count = sum(1 for _, node_id, _ in debug if node_id == "Y")
        assert x_count == 2
        assert y_count == 4
        
        # Check that virtual indices are sequential per node
        x_indices = [idx for _, node_id, idx in debug if node_id == "X"]
        y_indices = [idx for _, node_id, idx in debug if node_id == "Y"]
        assert x_indices == [0, 1]
        assert y_indices == [0, 1, 2, 3]


if __name__ == "__main__":
    pytest.main([__file__, "-v"])