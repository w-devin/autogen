"""
Example: Worker Agent for Dashboard Demo

This example demonstrates a worker agent connecting to a host with dashboard enabled.
Run this after starting the host with dashboard (run_host_with_dashboard.py).
"""

import asyncio
import uuid

from autogen_core import DefaultTopicId, MessageContext, RoutedAgent, default_subscription, message_handler
from autogen_ext.runtimes.grpc import GrpcWorkerAgentRuntime


@default_subscription
class EchoAgent(RoutedAgent):
    """A simple echo agent that responds to messages."""

    def __init__(self) -> None:
        super().__init__("An echo agent.")

    @message_handler
    async def on_message(self, message: str, ctx: MessageContext) -> str:
        print(f"Received: {message}")
        return f"Echo: {message}"


async def main() -> None:
    # Connect to the host
    runtime = GrpcWorkerAgentRuntime(host_address="localhost:50051")
    await runtime.start()

    # Register the agent with a unique type
    agent_type = f"echo_agent_{uuid.uuid4().hex[:8]}"
    await EchoAgent.register(runtime, agent_type, lambda: EchoAgent())

    print(f"Worker started with agent type: {agent_type}")
    print("Dashboard should now show this agent as registered.")
    print("Press Ctrl+C to stop...")

    # Keep running until signal
    await runtime.stop_when_signal()


if __name__ == "__main__":
    import logging

    logging.basicConfig(level=logging.WARNING)
    asyncio.run(main())