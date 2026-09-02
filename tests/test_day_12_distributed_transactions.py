"""Test for Day 12: Distributed Transactions (Saga Pattern)."""
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))

from src.day_12_distributed_transactions import SagaOrchestrator


def test_saga_success():
    """Test that a saga completes successfully when all steps succeed."""
    executed = []
    compensated = []

    def action1():
        executed.append("step1")

    def compensation1():
        compensated.append("step1")

    def action2():
        executed.append("step2")

    def compensation2():
        compensated.append("step2")

    saga = SagaOrchestrator()
    saga.add_step("step1", action1, compensation1)
    saga.add_step("step2", action2, compensation2)

    result = saga.execute()

    assert result is True
    assert executed == ["step1", "step2"]
    assert compensated == []  # No compensations should have run


def test_saga_failure():
    """Test that a saga runs compensations when a step fails."""
    executed = []
    compensated = []

    def action1():
        executed.append("step1")

    def compensation1():
        compensated.append("step1")

    def action2():
        executed.append("step2")
        raise Exception("Something went wrong")

    def compensation2():
        compensated.append("step2")

    saga = SagaOrchestrator()
    saga.add_step("step1", action1, compensation1)
    saga.add_step("step2", action2, compensation2)

    result = saga.execute()

    assert result is False
    assert executed == ["step1", "step2"]
    assert compensated == ["step2", "step1"]  # Reverse order


if __name__ == "__main__":
    test_saga_success()
    test_saga_failure()
    print("All tests passed!")