"""Tests for Pub/Sub implementation."""

import time
from src.day_03_pubsub.service import PubSub, Message, SlowConsumerPolicy


def test_pubsub_basic():
    """Test basic publish and consume."""
    pubsub = PubSub()
    topic = pubsub.create_topic("test-topic")
    sub = pubsub.subscribe("test-topic")

    msg = Message(payload={"test": "data"})
    assert pubsub.publish("test-topic", msg) is True

    consumed = pubsub.consume(sub.id, timeout=1.0)
    assert consumed is not None
    assert consumed.payload == {"test": "data"}
    assert consumed.id == msg.id


def test_pubsub_multiple_subscribers():
    """Test that multiple subscribers get the same message."""
    pubsub = PubSub()
    topic = pubsub.create_topic("test-topic")
    sub1 = pubsub.subscribe("test-topic")
    sub2 = pubsub.subscribe("test-topic")

    msg = Message(payload={"test": "data"})
    pubsub.publish("test-topic", msg)

    consumed1 = pubsub.consume(sub1.id, timeout=1.0)
    consumed2 = pubsub.consume(sub2.id, timeout=1.0)

    assert consumed1 is not None
    assert consumed2 is not None
    assert consumed1.payload == {"test": "data"}
    assert consumed2.payload == {"test": "data"}


def test_pubsub_consumer_groups():
    """Test consumer groups (simplified - in this implementation, groups don't affect delivery)."""
    pubsub = PubSub()
    topic = pubsub.create_topic("test-topic")
    sub1 = pubsub.subscribe("test-topic", consumer_group="group1")
    sub2 = pubsub.subscribe("test-topic", consumer_group="group2")

    msg = Message(payload={"test": "data"})
    pubsub.publish("test-topic", msg)

    # Both subscriptions should get the message (in this simple implementation)
    consumed1 = pubsub.consume(sub1.id, timeout=1.0)
    consumed2 = pubsub.consume(sub2.id, timeout=1.0)

    assert consumed1 is not None
    assert consumed2 is not None


def test_pubsub_slow_consumer_drop_oldest():
    """Test slow consumer policy that drops oldest messages."""
    pubsub = PubSub()
    topic = pubsub.create_topic("test-topic")
    sub = pubsub.subscribe(
        "test-topic",
        slow_consumer_policy=SlowConsumerPolicy.DROP_OLDEST,
        max_buffer_size=2
    )

    # Send 3 messages, buffer size is 2 -> oldest should be dropped
    msg1 = Message(payload={"seq": 1})
    msg2 = Message(payload={"seq": 2})
    msg3 = Message(payload={"seq": 3})

    pubsub.publish("test-topic", msg1)
    pubsub.publish("test-topic", msg2)
    pubsub.publish("test-topic", msg3)

    # Consume two messages (should be seq 2 and seq 3)
    consumed1 = pubsub.consume(sub.id, timeout=1.0)
    consumed2 = pubsub.consume(sub.id, timeout=1.0)

    assert consumed1 is not None
    assert consumed2 is not None
    # The oldest (seq 1) should have been dropped
    assert {consumed1.payload["seq"], consumed2.payload["seq"]} == {2, 3}


def test_pubsub_slow_consumer_drop_newest():
    """Test slow consumer policy that drops newest messages."""
    pubsub = PubSub()
    topic = pubsub.create_topic("test-topic")
    sub = pubsub.subscribe(
        "test-topic",
        slow_consumer_policy=SlowConsumerPolicy.DROP_NEWEST,
        max_buffer_size=2
    )

    msg1 = Message(payload={"seq": 1})
    msg2 = Message(payload={"seq": 2})
    msg3 = Message(payload={"seq": 3})

    pubsub.publish("test-topic", msg1)
    pubsub.publish("test-topic", msg2)
    pubsub.publish("test-topic", msg3)

    # Consume two messages (should be seq 1 and seq 2)
    consumed1 = pubsub.consume(sub.id, timeout=1.0)
    consumed2 = pubsub.consume(sub.id, timeout=1.0)

    assert consumed1 is not None
    assert consumed2 is not None
    # The newest (seq 3) should have been dropped
    assert {consumed1.payload["seq"], consumed2.payload["seq"]} == {1, 2}


def test_pubsub_slow_consumer_reject():
    """Test slow consumer policy that rejects new messages when buffer full."""
    pubsub = PubSub()
    topic = pubsub.create_topic("test-topic")
    sub = pubsub.subscribe(
        "test-topic",
        slow_consumer_policy=SlowConsumerPolicy.REJECT,
        max_buffer_size=2
    )

    msg1 = Message(payload={"seq": 1})
    msg2 = Message(payload={"seq": 2})
    msg3 = Message(payload={"seq": 3})  # This should be rejected

    pubsub.publish("test-topic", msg1)
    pubsub.publish("test-topic", msg2)
    pubsub.publish("test-topic", msg3)

    # Consume two messages (should be seq 1 and seq 2)
    consumed1 = pubsub.consume(sub.id, timeout=1.0)
    consumed2 = pubsub.consume(sub.id, timeout=1.0)

    assert consumed1 is not None
    assert consumed2 is not None
    # The third message should have been rejected, so we only get two
    assert {consumed1.payload["seq"], consumed2.payload["seq"]} == {1, 2}


def test_pubsub_message_handler():
    """Test that message handlers are called."""
    pubsub = PubSub()
    topic = pubsub.create_topic("test-topic")
    handled_messages = []

    def handler(msg):
        handled_messages.append(msg.payload)

    sub = pubsub.subscribe("test-topic", message_handler=handler)

    msg = Message(payload={"test": "handler"})
    pubsub.publish("test-topic", msg)

    # Give a moment for handler to be called (in this sync implementation, it's immediate)
    time.sleep(0.01)

    assert len(handled_messages) == 1
    assert handled_messages[0] == {"test": "handler"}


def test_pubsub_unsubscribe():
    """Test unsubscribing from a topic."""
    pubsub = PubSub()
    topic = pubsub.create_topic("test-topic")
    sub = pubsub.subscribe("test-topic")

    msg = Message(payload={"test": "data"})
    pubsub.publish("test-topic", msg)

    # Consume the message
    consumed = pubsub.consume(sub.id, timeout=1.0)
    assert consumed is not None

    # Unsubscribe
    assert pubsub.unsubscribe(sub.id) is True

    # Publish another message - should not be delivered to unsubscribed sub
    msg2 = Message(payload={"test": "data2"})
    pubsub.publish("test-topic", msg2)

    # Should not consume anything (or timeout quickly)
    consumed2 = pubsub.consume(sub.id, timeout=0.1)
    assert consumed2 is None


def test_pubsub_delete_topic():
    """Test deleting a topic."""
    pubsub = PubSub()
    topic = pubsub.create_topic("test-topic")
    sub = pubsub.subscribe("test-topic")

    msg = Message(payload={"test": "data"})
    pubsub.publish("test-topic", msg)

    # Consume the message
    consumed = pubsub.consume(sub.id, timeout=1.0)
    assert consumed is not None

    # Delete topic
    assert pubsub.delete_topic("test-topic") is True

    # Publishing to deleted topic should fail
    msg2 = Message(payload={"test": "data2"})
    assert pubsub.publish("test-topic", msg2) is False

    # Getting the topic should return None
    assert pubsub.get_topic("test-topic") is None


if __name__ == "__main__":
    # Run tests manually if needed
    test_pubsub_basic()
    print("✓ test_pubsub_basic passed")
    test_pubsub_multiple_subscribers()
    print("✓ test_pubsub_multiple_subscribers passed")
    test_pubsub_consumer_groups()
    print("✓ test_pubsub_consumer_groups passed")
    test_pubsub_slow_consumer_drop_oldest()
    print("✓ test_pubsub_slow_consumer_drop_oldest passed")
    test_pubsub_slow_consumer_drop_newest()
    print("✓ test_pubsub_slow_consumer_drop_newest passed")
    test_pubsub_slow_consumer_reject()
    print("✓ test_pubsub_slow_consumer_reject passed")
    test_pubsub_message_handler()
    print("✓ test_pubsub_message_handler passed")
    test_pubsub_unsubscribe()
    print("✓ test_pubsub_unsubscribe passed")
    test_pubsub_delete_topic()
    print("✓ test_pubsub_delete_topic passed")
    print("\nAll tests passed!")