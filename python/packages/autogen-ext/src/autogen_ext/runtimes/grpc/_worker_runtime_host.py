import asyncio
import logging
import signal
from typing import Optional, Sequence

from ._constants import GRPC_IMPORT_ERROR_STR
from ._type_helpers import ChannelArgumentType
from ._worker_runtime_host_servicer import GrpcWorkerAgentRuntimeHostServicer

try:
    import grpc
except ImportError as e:
    raise ImportError(GRPC_IMPORT_ERROR_STR) from e
from .protos import agent_worker_pb2_grpc

logger = logging.getLogger("autogen_core")


class GrpcWorkerAgentRuntimeHost:
    def __init__(
        self,
        address: str,
        extra_grpc_config: Optional[ChannelArgumentType] = None,
        dashboard_address: Optional[str] = None,
        enable_dashboard: bool = False,
    ) -> None:
        self._server = grpc.aio.server(options=extra_grpc_config)
        self._servicer = GrpcWorkerAgentRuntimeHostServicer(enable_dashboard=enable_dashboard)
        agent_worker_pb2_grpc.add_AgentRpcServicer_to_server(self._servicer, self._server)
        self._server.add_insecure_port(address)
        self._address = address
        self._serve_task: asyncio.Task[None] | None = None

        # Dashboard configuration
        self._enable_dashboard = enable_dashboard
        self._dashboard_address = dashboard_address
        self._dashboard_server = None
        self._dashboard_task: asyncio.Task[None] | None = None

    async def _serve(self) -> None:
        await self._server.start()
        logger.info(f"Server started at {self._address}.")
        await self._server.wait_for_termination()

    def start(self) -> None:
        """Start the server in a background task."""
        if self._serve_task is not None:
            raise RuntimeError("Host runtime is already started.")
        self._serve_task = asyncio.create_task(self._serve())

        # Start dashboard if enabled
        if self._enable_dashboard:
            asyncio.create_task(self._start_dashboard())

    async def _start_dashboard(self) -> None:
        """Start the dashboard server."""
        try:
            from .dashboard import DashboardServer

            host, port = "127.0.0.1", 8080
            if self._dashboard_address:
                parts = self._dashboard_address.split(":")
                if len(parts) == 2:
                    host, port = parts[0], int(parts[1])

            self._dashboard_server = DashboardServer(
                servicer=self._servicer,
                host=host,
                port=port,
            )
            # Set the state tracker on the servicer
            self._servicer.set_dashboard_tracker(self._dashboard_server.state_tracker)
            await self._dashboard_server.start()
        except ImportError as e:
            logger.warning(f"Dashboard dependencies not installed, skipping dashboard: {e}")
        except Exception as e:
            logger.error(f"Failed to start dashboard: {e}")

    async def stop(self, grace: int = 5) -> None:
        """Stop the server."""
        if self._serve_task is None:
            raise RuntimeError("Host runtime is not started.")

        # Stop dashboard first
        if self._dashboard_server:
            await self._dashboard_server.stop()

        await self._server.stop(grace=grace)
        self._serve_task.cancel()
        try:
            await self._serve_task
        except asyncio.CancelledError:
            pass
        logger.info("Server stopped.")
        self._serve_task = None

    async def stop_when_signal(
        self, grace: int = 5, signals: Sequence[signal.Signals] = (signal.SIGTERM, signal.SIGINT)
    ) -> None:
        """Stop the server when a signal is received."""
        if self._serve_task is None:
            raise RuntimeError("Host runtime is not started.")
        # Set up signal handling for graceful shutdown.
        loop = asyncio.get_running_loop()
        shutdown_event = asyncio.Event()

        def signal_handler() -> None:
            logger.info("Received exit signal, shutting down gracefully...")
            shutdown_event.set()

        for sig in signals:
            loop.add_signal_handler(sig, signal_handler)

        # Wait for the signal to trigger the shutdown event.
        await shutdown_event.wait()

        # Shutdown the server.
        await self.stop(grace=grace)
