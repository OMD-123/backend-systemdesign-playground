"""Day 12: Distributed Transactions (Saga Pattern).

Implements a simple Saga orchestrator for managing distributed transactions.
Each step in the saga has a corresponding compensating transaction for rollback.

Design doc: docs/daily/day_12_distributed_transactions.md
Problem background: docs/problems/distributed_transactions.md
"""
from __future__ import annotations

from typing import Callable, List, Tuple
import uuid


class SagaStep:
    """Represents a single step in the saga with its compensation."""

    def __init__(
        self,
        name: str,
        action: Callable[[], None],
        compensation: Callable[[], None],
    ) -> None:
        self.name = name
        self.action = action
        self.compensation = compensation


class SagaOrchestrator:
    """Orchestrates a series of steps, executing compensations on failure."""

    def __init__(self) -> None:
        self.steps: List[SagaStep] = []
        self.executed_steps: List[SagaStep] = []
        self.saga_id = str(uuid.uuid4())

    def add_step(self, name: str, action: Callable[[], None], compensation: Callable[[], None]) -> None:
        """Add a step to the saga."""
        step = SagaStep(name, action, compensation)
        self.steps.append(step)

    def execute(self) -> bool:
        """Execute all steps. If any step fails, run compensations for all previous steps."""
        self.executed_steps = []
        try:
            for step in self.steps:
                print(f"Executing step: {step.name}")
                step.action()
                self.executed_steps.append(step)
            print(f"Saga {self.saga_id} completed successfully.")
            return True
        except Exception as e:
            print(f"Saga {self.saga_id} failed at step: {getattr(step, 'name', 'unknown')}. Error: {e}")
            self._run_compensations()
            return False

    def _run_compensations(self) -> None:
        """Run compensations for all executed steps in reverse order."""
        print(f"Running compensations for saga {self.saga_id}...")
        for step in reversed(self.executed_steps):
            try:
                print(f"Compensating step: {step.name}")
                step.compensation()
            except Exception as e:
                print(f"Error during compensation for step {step.name}: {e}")


# Example usage:
if __name__ == "__main__":
    # Example services (simulated)
    class OrderService:
        @staticmethod
        def create_order() -> None:
            print("Order service: Creating order...")
            # Simulate success
            pass

        @staticmethod
        def cancel_order() -> None:
            print("Order service: Cancelling order...")
            pass

    class PaymentService:
        @staticmethod
        def process_payment() -> None:
            print("Payment service: Processing payment...")
            # Simulate success
            pass

        @staticmethod
        def refund_payment() -> None:
            print("Payment service: Refunding payment...")
            pass

    class InventoryService:
        @staticmethod
        def reserve_items() -> None:
            print("Inventory service: Reserving items...")
            # Simulate success
            pass

        @staticmethod
        def release_items() -> None:
            print("Inventory service: Releasing items...")
            pass

    # Create saga
    saga = SagaOrchestrator()

    # Add steps
    saga.add_step(
        "CreateOrder",
        OrderService.create_order,
        OrderService.cancel_order,
    )
    saga.add_step(
        "ProcessPayment",
        PaymentService.process_payment,
        PaymentService.refund_payment,
    )
    saga.add_step(
        "ReserveInventory",
        InventoryService.reserve_items,
        InventoryService.release_items,
    )

    # Execute saga
    success = saga.execute()
    if success:
        print("Transaction completed.")
    else:
        print("Transaction rolled back.")