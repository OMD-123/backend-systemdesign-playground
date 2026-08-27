"""Leader Election implementation for distributed systems."""

import time
import threading
import uuid
from enum import Enum
from typing import Dict, List, Optional, Callable
from dataclasses import dataclass, field
class NodeState(Enum):
    """Possible states of a node in the election process."""
    FOLLOWER = "follower"  # Normal state, follows the leader
    CANDIDATE = "candidate Has started an election
    LEADER = "leader Elected leader
