"""
Complete Demo for Testing Distributed Runtime Dashboard

This demo demonstrates:
1. Host with dashboard enabled
2. Multiple worker agents with different types
3. Message passing between agents
4. Stress testing with concurrent messages

Usage:
    # Terminal 1: Run this demo
    python demo_dashboard.py

    # Open browser: http://127.0.0.1:8080
"""

import asyncio
import random
import uuid
from dataclasses import dataclass

from autogen_core import (
    AgentId,
    MessageContext,
    RoutedAgent,
    default_subscription,
    message_handler,
    type_subscription,
)
from autogen_ext.runtimes.grpc import GrpcWorkerAgentRuntime, GrpcWorkerAgentRuntimeHost


# ============ Message Types (dataclasses for auto-serialization) ============
@dataclass
class PingMessage:
    """Ping message for testing."""

    count: int
    sender: str


@dataclass
class PongMessage:
    """Pong response message."""

    count: int
    responder: str


@dataclass
class TaskMessage:
    """Task message for processing."""

    task_id: str
    data: str
    priority: int = 1


@dataclass
class ResultMessage:
    """Result message after task completion."""

    task_id: str
    result: str


@dataclass
class EchoMessage:
    """Simple echo message."""

    content: str
    msg_id: int = 0


@dataclass
class EchoResponse:
    """Echo response."""

    content: str
    original_id: int


# ============ Agent Types ============
@default_subscription
class PongAgent(RoutedAgent):
    """Agent that responds to ping with pong."""

    def __init__(self, name: str = "PongAgent") -> None:
        super().__init__(f"Pong agent: {name}")
        self.name = name
        self.ping_received = 0

    @message_handler
    async def handle_ping(self, message: PingMessage, ctx: MessageContext) -> PongMessage:
        """Handle ping and return pong."""
        self.ping_received += 1
        print(f"[{self.name}] Received ping #{message.count} from {message.sender}")
        return PongMessage(count=message.count, responder=self.name)


@default_subscription
class WorkerAgent(RoutedAgent):
    """Worker agent that processes tasks."""

    def __init__(self, name: str = "WorkerAgent") -> None:
        super().__init__(f"Worker agent: {name}")
        self.name = name
        self.tasks_completed = 0
        self.processing_delay = random.uniform(0.1, 0.5)

    @message_handler
    async def handle_task(self, message: TaskMessage, ctx: MessageContext) -> ResultMessage:
        """Process a task and return result."""
        print(f"[{self.name}] Processing task {message.task_id} (priority: {message.priority})")
        await asyncio.sleep(self.processing_delay)
        self.tasks_completed += 1
        result = f"Processed: {message.data.upper()}"
        print(f"[{self.name}] Completed task {message.task_id}")
        return ResultMessage(task_id=message.task_id, result=result)


@default_subscription
class EchoAgent(RoutedAgent):
    """Simple echo agent for stress testing."""

    def __init__(self, name: str = "EchoAgent") -> None:
        super().__init__(f"Echo agent: {name}")
        self.name = name
        self.count = 0

    @message_handler
    async def on_message(self, message: EchoMessage, ctx: MessageContext) -> EchoResponse:
        self.count += 1
        await asyncio.sleep(random.uniform(0.01, 0.05))
        return EchoResponse(content=f"Echo: {message.content}", original_id=message.msg_id)


# ============ Demo Functions ============
def run_host() -> GrpcWorkerAgentRuntimeHost:
    """Start the host with dashboard."""
    host = GrpcWorkerAgentRuntimeHost(
        address="localhost:50051",
        enable_dashboard=True,
        dashboard_address="127.0.0.1:8080",
    )
    host.start()
    print("=" * 60)
    print("gRPC Host started at localhost:50051")
    print("Dashboard available at http://127.0.0.1:8080")
    print("=" * 60)
    return host


async def create_worker() -> GrpcWorkerAgentRuntime:
    """Create a worker runtime."""
    runtime = GrpcWorkerAgentRuntime(host_address="localhost:50051")
    await runtime.start()
    print("[Worker] Connected to host")
    return runtime


async def demo_ping_pong(runtime: GrpcWorkerAgentRuntime) -> None:
    """Demo ping-pong message exchange."""
    print("\n--- Ping-Pong Demo ---")

    pong_agent_type = f"pong_agent_{uuid.uuid4().hex[:6]}"
    await PongAgent.register(runtime, pong_agent_type, lambda: PongAgent("PongDemo"))

    pong_agent_id = await runtime.get(pong_agent_type, key="default")

    for i in range(5):
        result = await runtime.send_message(
            PingMessage(count=i + 1, sender="Demo"),
            pong_agent_id,
        )
        print(f"[Demo] Ping #{i + 1} -> {result}")
        await asyncio.sleep(0.3)

    print("Ping-pong demo completed.")


async def demo_task_processing(runtime: GrpcWorkerAgentRuntime) -> None:
    """Demo task distribution and processing."""
    print("\n--- Task Processing Demo ---")

    worker_type = f"worker_{uuid.uuid4().hex[:6]}"
    await WorkerAgent.register(runtime, worker_type, lambda: WorkerAgent("WorkerDemo"))

    worker_agent_id = await runtime.get(worker_type, key="default")

    for i in range(5):
        task = TaskMessage(
            task_id=f"task-{i}",
            data=f"sample-data-{i}",
            priority=random.randint(1, 3),
        )
        result = await runtime.send_message(task, worker_agent_id)
        print(f"[Demo] Task {i} -> {result}")
        await asyncio.sleep(0.2)

    print("Task processing demo completed.")


async def stress_test(runtime: GrpcWorkerAgentRuntime, duration: float = 10.0) -> None:
    """Stress test with concurrent messages."""
    print(f"\n--- Stress Test ({duration}s) ---")

    agent_type = f"stress_agent_{uuid.uuid4().hex[:6]}"
    await EchoAgent.register(runtime, agent_type, lambda: EchoAgent("StressTest"))

    agent_id = await runtime.get(agent_type, key="default")

    start_time = asyncio.get_event_loop().time()
    message_count = 0

    async def send_messages():
        nonlocal message_count
        while asyncio.get_event_loop().time() - start_time < duration:
            try:
                msg = EchoMessage(content=f"msg-{message_count}", msg_id=message_count)
                await runtime.send_message(msg, agent_id)
                message_count += 1
                await asyncio.sleep(random.uniform(0.01, 0.05))
            except Exception as e:
                print(f"Error: {e}")

    # Run multiple concurrent senders
    await asyncio.gather(*[send_messages() for _ in range(3)])

    print(f"Stress test completed. Total messages sent: {message_count}")


async def main() -> None:
    """Main demo function."""
    print("\n" + "=" * 60)
    print("  AutoGen Distributed Runtime Dashboard Demo")
    print("=" * 60)

    # Start host with dashboard
    host = run_host()
    await asyncio.sleep(1)

    # Create worker
    worker = await create_worker()
    await asyncio.sleep(0.5)

    try:
        # Run demos
        await demo_ping_pong(worker)
        await asyncio.sleep(1)

        await demo_task_processing(worker)
        await asyncio.sleep(1)

        await stress_test(worker, duration=5.0)

        print("\n" + "=" * 60)
        print("All demos completed!")
        print("Dashboard: http://127.0.0.1:8080")
        print("Press Ctrl+C to stop...")
        print("=" * 60)

        # Keep running to allow dashboard inspection
        await host.stop_when_signal()

    finally:
        await worker.stop()
        host.stop()


if __name__ == "__main__":
    import logging

    logging.basicConfig(level=logging.WARNING)
    asyncio.run(main())