from ._worker_runtime import GrpcWorkerAgentRuntime
from ._worker_runtime_host import GrpcWorkerAgentRuntimeHost
from ._worker_runtime_host_servicer import GrpcWorkerAgentRuntimeHostServicer

try:
    import grpc  # type: ignore
except ImportError as e:
    raise ImportError(
        "To use the GRPC runtime the grpc extra must be installed. Run `pip install autogen-ext[grpc]`"
    ) from e

# Dashboard support (optional)
try:
    from .dashboard import DashboardServer, DashboardState, AgentStatus, ClientInfo, MessageStats

    __all__ = [
        "GrpcWorkerAgentRuntime",
        "GrpcWorkerAgentRuntimeHost",
        "GrpcWorkerAgentRuntimeHostServicer",
        "DashboardServer",
        "DashboardState",
        "AgentStatus",
        "ClientInfo",
        "MessageStats",
    ]
except ImportError:
    # Dashboard dependencies not installed
    __all__ = [
        "GrpcWorkerAgentRuntime",
        "GrpcWorkerAgentRuntimeHost",
        "GrpcWorkerAgentRuntimeHostServicer",
    ]
