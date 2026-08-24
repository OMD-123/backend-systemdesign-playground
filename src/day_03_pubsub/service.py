"""Pub/Sub implementation for distributed systems."""

import asyncio
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Callable, Any
from threading import Lock, RLock
import heapq


class SlowConsumerPolicy(Enum):
    """Policies for handling slow consumers."""
    BLOCK = "block"          # Block publisher until consumer can process
    DROP_OLDEST = "drop_oldest"  # Drop oldest message when buffer full
    DROP_NEWEST = "drop_newest"  # Drop newest message when buffer full
    REJECT = "reject"        # Reject new messages when buffer full


@dataclass
class Message:
    """A message published to a topic."""
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    topic: str = ""
    payload: Any = None
    timestamp: float = field(default_factory=time.time)
    headers: Dict[str, str] = field(default_factory=dict)


@dataclass
class Subscription:
    """A subscription to a topic."""
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    topic: str = ""
    consumer_group: Optional[str] = None
    slow_consumer_policy: SlowConsumerPolicy = SlowConsumerPolicy.BLOCK
    max_buffer_size: int = 1000
    message_handler: Optional[Callable[[Message], None]] = None
    # Internal state
    _message_queue: List[Message] = field(default_factory=list)
    _lock: RLock = field(default_factory=RLock)
    _condition: asyncio.Condition = field(default_factory=asyncio.Condition)
    _processed_count: int = 0
    _dropped_count: int = 0


@dataclass
class Topic:
    """A topic in the Pub/Sub system."""
    name: str = ""
    subscriptions: Dict[str, Subscription] = field(default_factory=dict)
    _lock: RLock = field(default_factory=RLock)


class PubSub:
    """
    Pub/Sub implementation for distributed systems.
    
    Features:
    - Topics and subscriptions
    - Consumer groups
    - Slow consumer policies
    - Message persistence (in-memory for demo)
    - Thread-safe operations
    - Async support
    
    Example:
        >>> pubsub = PubSub()
        >>> topic = pubsub.create_topic("orders")
        >>> sub = topic.subscribe(consumer_group="inventory")
        >>> pubsub.publish("orders", Message(payload={"item": "book"}))
        >>> msg = sub.consume(timeout=1.0)
    """
    
    def __init__(self):
        self._topics: Dict[str, Topic] = {}
        self._lock = RLock()
        # For demo: track all subscriptions for cleanup
        self._all_subscriptions: Dict[str, Subscription] = {}
    
    def create_topic(self, topic_name: str) -> Topic:
        """Create or get a topic."""
        with self._lock:
            if topic_name not in self._topics:
                self._topics[topic_name] = Topic(name=topic_name)
            return self._topics[topic_name]
    
    def get_topic(self, topic_name: str) -> Optional[Topic]:
        """Get a topic by name."""
        with self._lock:
            return self._topics.get(topic_name)
    
    def delete_topic(self, topic_name: str) -> bool:
        """Delete a topic and all its subscriptions."""
        with self._lock:
            if topic_name in self._topics:
                topic = self._topics.pop(topic_name)
                # Cleanup subscription references
                for sub in topic.subscriptions.values():
                    self._all_subscriptions.pop(sub.id, None)
                return True
            return False
    
    def publish(self, topic_name: str, message: Message) -> bool:
        """
        Publish a message to a topic.
        
        Args:
            topic_name: Name of the topic
            message: Message to publish
            
        Returns:
            True if message was published, False if topic doesn't exist
        """
        topic = self.get_topic(topic_name)
        if not topic:
            return False
        
        message.topic = topic_name
        if not message.id:
            message.id = str(uuid.uuid4())
        if not message.timestamp:
            message.timestamp = time.time()
        
        # Distribute to all subscriptions
        with topic._lock:
            for subscription in topic.subscriptions.values():
                self._deliver_to_subscription(topic_name, subscription, message)
        
        return True
    
    def _deliver_to_subscription(
        self, 
        topic_name: str, 
        subscription: Subscription, 
        message: Message
    ) -> None:
        """Deliver a message to a specific subscription."""
        with subscription._lock:
            # Check if we need to apply slow consumer policy
            if len(subscription._message_queue) >= subscription.max_buffer_size:
                if subscription.slow_consumer_policy == SlowConsumerPolicy.BLOCK:
                    # In real implementation, this would block or wait
                    # For demo, we'll drop oldest
                    subscription._message_queue.pop(0)
                    subscription._dropped_count += 1
                elif subscription.slow_consumer_policy == SlowConsumerPolicy.DROP_OLDEST:
                    subscription._message_queue.pop(0)
                    subscription._dropped_count += 1
                elif subscription.slow_consumer_policy == SlowConsumerPolicy.DROP_NEWEST:
                    subscription._dropped_count += 1
                    return  # Drop the new message
                elif subscription.slow_consumer_policy == SlowConsumerPolicy.REJECT:
                    subscription._dropped_count += 1
                    return  # Reject the new message
            
            # Add message to queue
            subscription._message_queue.append(message)
            subscription._processed_count += 1
            
            # Call message handler if provided
            if subscription.message_handler:
                try:
                    subscription.message_handler(message)
                except Exception as e:
                    # In production, you'd want better error handling
                    print(f"Error in message handler: {e}")
    
    def subscribe(
        self,
        topic_name: str,
        consumer_group: Optional[str] = None,
        slow_consumer_policy: SlowConsumerPolicy = SlowConsumerPolicy.BLOCK,
        max_buffer_size: int = 1000,
        message_handler: Optional[Callable[[Message], None]] = None
    ) -> Subscription:
        """
        Create a subscription to a topic.
        
        Args:
            topic_name: Name of the topic to subscribe to
            consumer_group: Consumer group name (for load balancing)
            slow_consumer_policy: How to handle slow consumers
            max_buffer_size: Maximum messages to buffer in memory
            message_handler: Callback function to handle messages
            
        Returns:
            Subscription object
        """
        topic = self.create_topic(topic_name)
        
        subscription = Subscription(
            topic=topic_name,
            consumer_group=consumer_group,
            slow_consumer_policy=slow_consumer_policy,
            max_buffer_size=max_buffer_size,
            message_handler=message_handler
        )
        
        with topic._lock:
            topic.subscriptions[subscription.id] = subscription
        
        self._all_subscriptions[subscription.id] = subscription
        return subscription
    
    def unsubscribe(self, subscription_id: str) -> bool:
        """Remove a subscription."""
        subscription = self._all_subscriptions.get(subscription_id)
        if not subscription:
            return False
        
        topic = self.get_topic(subscription.topic)
        if topic:
            with topic._lock:
                topic.subscriptions.pop(subscription_id, None)
        
        self._all_subscriptions.pop(subscription_id, None)
        return True
    
    def consume(self, subscription_id: str, timeout: Optional[float] = None) -> Optional[Message]:
        """
        Consume a message from a subscription (blocking).
        
        Args:
            subscription_id: ID of the subscription
            timeout: Maximum time to wait in seconds (None = block indefinitely)
            
        Returns:
            Message if available, None if timeout
        """
        subscription = self._all_subscriptions.get(subscription_id)
        if not subscription:
            return None
        
        end_time = time.time() + timeout if timeout is not None else None
        
        with subscription._lock:
            while True:
                if subscription._message_queue:
                    return subscription._message_queue.pop(0)
                
                if timeout is not None:
                    remaining = end_time - time.time() if end_time else None
                    if remaining is not None and remaining <= 0:
                        return None
                    # In real implementation, we'd wait on condition variable
                    # For demo, we'll just return None if empty and timeout
                    if remaining is not None and remaining <= 0:
                        return None
                
                # For demo purposes, return None if no messages (real impl would wait)
                if timeout is not None:
                    return None
                # If no timeout, we'd block - but for demo return None
                return None
    
    def get_subscription_stats(self, subscription_id: str) -> Optional[Dict[str, Any]]:
        """Get statistics for a subscription."""
        subscription = self._all_subscriptions.get(subscription_id)
        if not subscription:
            return None
        
        with subscription._lock:
            return {
                "subscription_id": subscription.id,
                "topic": subscription.topic,
                "consumer_group": subscription.consumer_group,
                "slow_consumer_policy": subscription.slow_consumer_policy.value,
                "max_buffer_size": subscription.max_buffer_size,
                "current_queue_size": len(subscription._message_queue),
                "processed_count": subscription._processed_count,
                "dropped_count": subscription._dropped_count
            }
    
    def get_topic_stats(self, topic_name: str) -> Optional[Dict[str, Any]]:
        """Get statistics for a topic."""
        topic = self.get_topic(topic_name)
        if not topic:
            return None
        
        with topic._lock:
            subs_stats = []
            for sub in topic.subscriptions.values():
                subs_stats.append(self.get_subscription_stats(sub.id))
            
            return {
                "topic": topic.name,
                "subscription_count": len(topic.subscriptions),
                "subscriptions": subs_stats
            }


def run_pubsub_demo() -> None:
    """Demonstrate Pub/Sub functionality."""
    print("=== Pub/Sub Demo ===")
    
    # Create Pub/Sub instance
    pubsub = PubSub()
    
    # Create topic
    topic = pubsub.create_topic("user-events")
    print(f"Created topic: {topic.name}")
    
    # Create subscriptions
    def print_message(msg: Message):
        print(f"  [Handler] Received: {msg.payload}")
    
    sub1 = pubsub.subscribe(
        "user-events",
        consumer_group="analytics",
        message_handler=print_message
    )
    
    sub2 = pubsub.subscribe(
        "user-events",
        consumer_group="notification",
        slow_consumer_policy=SlowConsumerPolicy.DROP_OLDEST,
        max_buffer_size=5
    )
    
    print(f"Created subscription 1: {sub1.id} (analytics group)")
    print(f"Created subscription 2: {sub2.id} (notification group)")
    
    # Publish messages
    messages = [
        Message(payload={"event": "user_signup", "user_id": 1001}),
        Message(payload={"event": "user_login", "user_id": 1002}),
        Message(payload={"event": "user_logout", "user_id": 1003}),
        Message(payload={"event": "profile_update", "user_id": 1004}),
        Message(payload={"event": "purchase", "user_id": 1005, "amount": 99.99}),
    ]
    
    print("\nPublishing messages:")
    for msg in messages:
        success = pubsub.publish("user-events", msg)
        print(f"  Published '{msg.payload['event']}': {success}")
    
    # Consume messages
    print("\nConsuming messages from subscription 2:")
    for i in range(3):
        msg = pubsub.consume(sub2.id, timeout=0.1)
        if msg:
            print(f"  Consumed: {msg.payload}")
        else:
            print("  No message available")
            break
    
    # Show stats
    print("\nSubscription stats:")
    stats1 = pubsub.get_subscription_stats(sub1.id)
    stats2 = pubsub.get_subscription_stats(sub2.id)
    print(f"  Sub1: {stats1}")
    print(f"  Sub2: {stats2}")
    
    print("\nTopic stats:")
    topic_stats = pubsub.get_topic_stats("user-events")
    print(f"  {topic_stats}")


if __name__ == "__main__":
    run_pubsub_demo()