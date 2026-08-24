# Day 10: consistent_hashing

## Goal
Implement a consistent hashing ring with virtual nodes, weighted node support, and minimal reshuffling for distributed systems (caching, load balancing, partitioning).

## API / Interface

### `ConsistentHashing[T]` (Generic class)
Type parameter `T` is unused but allows future extension.

**Constructor:**
- `ConsistentHashing(replicas: int = 100, hash_function: Optional[Callable[[str], int]] = None)`
  - `replicas`: Virtual nodes per physical node (default 100)
  - `hash_function`: Custom hash function `str -> int` (default: MD5-based)

**Methods:**
- `add_node(node_id: str, weight: int = 1) -> None` — Add node with weight
- `remove_node(node_id: str) -> None` — Remove node
- `get_node(key: str) -> Optional[str]` — Get node for key (None if empty)
- `get_nodes(key: str, count: int = 1) -> List[str]` — Get `count` distinct nodes for replication
- `get_nodes_with_range(key: str, count: int = 1) -> List[Tuple[str, Tuple[int, int]]]` — Get nodes with their hash ranges (debug)
- `node_count() -> int` — Number of physical nodes
- `virtual_node_count() -> int` — Number of virtual nodes
- `get_node_weights() -> Dict[str, int]` — Current weights
- `rebalance_nodes(node_weights: Dict[str, int]) -> None` — Update weights for multiple nodes
- `__len__()`, `__iter__()`, `__contains__()`, `debug_ring()` — Utility methods

### `run_consistent_hashing_demo() -> None`
Demo function showing usage with node changes and key distribution.

## Approach
- **Hash ring with virtual nodes** — Each physical node gets multiple virtual nodes (replicas × weight) placed on the hash circle
- **MD5-based hash function** — Produces uniform 128-bit hash space (0 to 2^128-1)
- **Sorted ring storage** — List of `(hash_value, node_id)` kept sorted for O(log N) lookups via bisect
- **Thread-safe** — Uses `threading.RLock()` for concurrent reads/writes
- **Weighted nodes** — Higher weight = more virtual nodes = higher probability of getting keys
- **Minimal reshuffling** — When a node is added/removed, only its virtual nodes affect the ring; expected fraction of keys moved is `1/(n+1)` for n nodes
- **Replication support** — `get_nodes()` returns distinct nodes by walking the ring

### Virtual Node Generation
For node `node_id` with weight `w` and replica count `r`:
```
for i in 0 .. (r * w - 1):
    virtual_key = f"{node_id}::{i}"
    hash = hash_function(virtual_key)
    place (hash, node_id) on ring
```

### Key Lookup
1. Hash key to get `h`
2. Find first virtual node with hash >= `h` (bisect_left)
3. If none (wrapped past end), use first node on ring
4. Return that virtual node's `node_id`

## Complexity
| Operation | Time | Space |
|-----------|------|-------|
| add_node | O(R log V) | O(V) |
| remove_node | O(V) | O(V) |
| get_node | O(log V) | O(1) |
| get_nodes | O(V) worst-case | O(1) |
where R = replicas × weight, V = total virtual nodes

## Trade-offs
| Aspect | Choice | Rationale |
|--------|--------|-----------|
| **Distribution** | Virtual nodes | Prevents hot spots; better uniformity than simple hashing |
| **Memory** | O(V) storage | Acceptable; typical V = 1000-10000 for moderate clusters |
| **Lookup speed** | O(log V) | Fast enough; alternatives like tree maps similar |
| **Node changes** | Minimal reshuffling | Only O(V) virtual nodes affected per change |
| **Weighting** | Virtual node count | Simple; alternatives like bias in hash function more complex |
| **Thread safety** | RLock | Allows multiple readers or single writer |

## Edge cases
- **Empty ring** — `get_node()` returns `None`; `get_nodes()` returns empty list
- **Single node** — `get_nodes(count=n)` returns that node `n` times
- **Duplicate node add** — Raises `ValueError`
- **Missing node remove** — Raises `ValueError`
- **Hash collisions** — Extremely unlikely with MD5; if occurs, later virtual node wins (same as standard behavior)
- **Very large key set** — Lookup remains O(log V) independent of key count
- **Weight changes** — Handled via `remove` + `add` (could optimize but current is clear)
- **Thread safety** — RLock allows recursive reads; writers block all

## Test plan
- Unit tests (25 tests) covering:
  - Basic add/remove/get
  - Empty ring behavior
  - Distribution proportions matching weights
  - Consistency (same key → same node)
  - Replication distinctness
  - Weighted node distribution
  - Rebalancing weights
  - Edge cases (duplicates, missing nodes)
  - Utility methods (`len`, `iter`, `contains`, `debug_ring`)
  - Demo function execution
- Manual verification:
  - Run demo to see redistribution on node add/remove
  - Check that key movement matches theory (~1/(n+1))
