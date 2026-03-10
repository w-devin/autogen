"""
Example: Using Dashboard with GrpcWorkerAgentRuntimeHost

This example demonstrates how to enable the dashboard for monitoring
distributed agent runtime.
"""

import asyncio
import signal

from autogen_ext.runtimes.grpc import GrpcWorkerAgentRuntimeHost


async def main() -> None:
    # Create host with dashboard enabled
    # The gRPC server will listen on port 50051
    # The dashboard will be available at http://127.0.0.1:8080
    host = GrpcWorkerAgentRuntimeHost(
        address="localhost:50051",
        enable_dashboard=True,
        dashboard_address="127.0.0.1:8080",
    )

    # Start the host
    host.start()
    print("gRPC Host started at localhost:50051")
    print("Dashboard available at http://127.0.0.1:8080")

    # Wait for shutdown signal
    await host.stop_when_signal()


if __name__ == "__main__":
    asyncio.run(main())