# AutoGen Runtime Dashboard

A web-based dashboard for monitoring and controlling the GrpcWorkerAgentRuntimeHost.

## Features

- **Agent Monitoring**: View all registered agents, their status (idle/busy/error), and message statistics
- **Client Monitoring**: See connected worker clients and their details
- **Message Statistics**: Track request/response rates, pending requests, and average response times
- **Subscription Management**: View all topic subscriptions
- **Real-time Updates**: WebSocket-based real-time state updates
- **Control Panel**: Send test messages and control agents (coming soon)

## Installation

Install with dashboard dependencies:

```bash
pip install "autogen-ext[grpc,dashboard]"
```

Or install manually:

```bash
pip install autogen-ext[grpc] fastapi uvicorn websockets
```

## Usage

### Basic Usage

```python
from autogen_ext.runtimes.grpc import GrpcWorkerAgentRuntimeHost

# Create host with dashboard enabled
host = GrpcWorkerAgentRuntimeHost(
    address="localhost:50051",
    enable_dashboard=True,
    dashboard_address="127.0.0.1:8080",
)

# Start the host
host.start()

# Dashboard will be available at http://127.0.0.1:8080
```

### Full Example

See `run_host_with_dashboard.py` for a complete example.

### Running the Example

```bash
# Terminal 1: Start the host with dashboard
python run_host_with_dashboard.py

# Terminal 2: Start a worker agent
python run_worker.py

# Open browser: http://127.0.0.1:8080
```

## Dashboard UI

The dashboard provides:

1. **Stats Overview**
   - Number of registered agents
   - Number of connected clients
   - Total requests
   - Pending requests
   - Request rate (per minute)
   - Average response time

2. **Agents Panel**
   - Agent type and client ID
   - Current state (idle/busy/error)
   - Messages sent/received count
   - Instance count

3. **Clients Panel**
   - Client ID and connection time
   - Associated agent types
   - Subscription count
   - Active status

4. **Subscriptions Table**
   - Subscription ID
   - Topic type
   - Agent type
   - Client ID

## API Endpoints

| Endpoint | Description |
|----------|-------------|
| `GET /` | Dashboard UI (HTML) |
| `GET /api/state` | Complete state snapshot |
| `GET /api/agents` | List of registered agents |
| `GET /api/agents/{type}` | Specific agent details |
| `GET /api/clients` | List of connected clients |
| `GET /api/stats` | Message statistics |
| `GET /api/subscriptions` | List of subscriptions |
| `WS /ws` | WebSocket for real-time updates |

## WebSocket Protocol

### Message Types

- `state_update`: Full state update (sent every second)
- `ping`/`pong`: Connection keepalive
- `get_state`: Request current state
- `control`: Send control commands

### Example WebSocket Messages

```json
// Request state
{"type": "get_state"}

// Receive state update
{
  "type": "state_update",
  "data": {
    "agents": {...},
    "clients": {...},
    "message_stats": {...}
  }
}
```

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│              GrpcWorkerAgentRuntimeHost                 │
│  ┌─────────────────┐  ┌─────────────────────────────┐  │
│  │ gRPC Server     │  │ Dashboard Server (FastAPI)  │  │
│  │ (port 50051)    │  │ (port 8080)                 │  │
│  │                 │  │  - REST API                 │  │
│  │  - AgentRpc     │  │  - WebSocket                │  │
│  │  - Message      │  │  - Static UI                │  │
│  │    Routing      │  │                             │  │
│  └────────┬────────┘  └──────────────┬──────────────┘  │
│           │                          │                  │
│           └──────────┬───────────────┘                  │
│                      │                                  │
│           ┌──────────▼───────────┐                     │
│           │ StateTracker         │                     │
│           │ (metrics collection) │                     │
│           └──────────────────────┘                     │
└─────────────────────────────────────────────────────────┘
```

## Customization

### Custom Dashboard Server

You can create a custom dashboard server:

```python
from autogen_ext.runtimes.grpc.dashboard import DashboardServer

# Create custom dashboard
dashboard = DashboardServer(
    servicer=my_servicer,
    host="0.0.0.0",
    port=8080,
)

await dashboard.start()
```

### Accessing State Programmatically

```python
# Get current state
state = dashboard.state_tracker.get_state()

print(f"Agents: {list(state.agents.keys())}")
print(f"Clients: {list(state.clients.keys())}")
print(f"Total requests: {state.message_stats.total_requests}")
```

## Troubleshooting

### Dashboard not accessible

1. Ensure `enable_dashboard=True` is set
2. Check if the dashboard port is not in use
3. Verify dashboard dependencies are installed

### No data showing

1. Ensure worker agents are connected to the host
2. Check agent registration is successful
3. Verify WebSocket connection in browser console

## Dependencies

- `fastapi`: Web framework
- `uvicorn`: ASGI server
- `websockets`: WebSocket support
- `vue@3`: Frontend framework (via CDN)
- `antd@4`: UI components (via CDN)
- `chart.js`: Charts (via CDN)