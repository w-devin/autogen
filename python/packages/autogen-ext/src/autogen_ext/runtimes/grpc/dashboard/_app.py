"""Dashboard FastAPI application with WebSocket support."""

import asyncio
import json
import logging
import time
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, FileResponse
from fastapi.staticfiles import StaticFiles

from ._models import AgentState, AgentStatus, ClientInfo, DashboardState, MessageStats, SubscriptionInfo

if TYPE_CHECKING:
    from .._worker_runtime_host_servicer import GrpcWorkerAgentRuntimeHostServicer

logger = logging.getLogger("autogen_core.dashboard")

# WebSocket message types
MSG_STATE_UPDATE = "state_update"
MSG_AGENT_REGISTERED = "agent_registered"
MSG_AGENT_UNREGISTERED = "agent_unregistered"
MSG_CLIENT_CONNECTED = "client_connected"
MSG_CLIENT_DISCONNECTED = "client_disconnected"
MSG_MESSAGE_SENT = "message_sent"
MSG_MESSAGE_RECEIVED = "message_received"
MSG_EVENT_PUBLISHED = "event_published"
MSG_CONTROL = "control"


class DashboardStateTracker:
    """Tracks and manages dashboard state."""

    def __init__(self, servicer: "GrpcWorkerAgentRuntimeHostServicer") -> None:
        self._servicer = servicer
        self._state = DashboardState(started_at=datetime.now())
        self._start_time = time.time()

        # Message tracking for metrics
        self._request_times: Dict[str, float] = {}
        self._response_times: List[float] = []
        self._messages_last_minute: List[float] = []
        self._events_last_minute: List[float] = []

        # Client connection tracking
        self._client_connect_times: Dict[str, datetime] = {}

    def get_state(self) -> DashboardState:
        """Get current dashboard state."""
        self._update_state()
        return self._state

    def _update_state(self) -> None:
        """Update state from servicer internals."""
        # Update clients
        current_client_ids = set(self._servicer._data_connections.keys())

        # Remove disconnected clients
        for client_id in list(self._state.clients.keys()):
            if client_id not in current_client_ids and client_id not in self._servicer._control_connections:
                del self._state.clients[client_id]

        # Add new clients
        for client_id in current_client_ids:
            if client_id not in self._state.clients:
                self._state.clients[client_id] = ClientInfo(
                    client_id=client_id,
                    connected_at=self._client_connect_times.get(client_id, datetime.now()),
                )

        # Update agents from servicer
        for agent_type, client_id in self._servicer._agent_type_to_client_id.items():
            if agent_type not in self._state.agents:
                self._state.agents[agent_type] = AgentStatus(
                    agent_type=agent_type,
                    client_id=client_id,
                    state=AgentState.IDLE,
                )
            else:
                self._state.agents[agent_type].client_id = client_id

        # Remove unregistered agents
        for agent_type in list(self._state.agents.keys()):
            if agent_type not in self._servicer._agent_type_to_client_id:
                del self._state.agents[agent_type]

        # Update subscriptions
        self._update_subscriptions()

        # Update message stats
        self._update_message_stats()

        # Update uptime
        self._state.uptime_seconds = time.time() - self._start_time

    def _update_subscriptions(self) -> None:
        """Update subscription information."""
        subscriptions = self._servicer._subscription_manager._subscriptions
        client_sub_mapping = self._servicer._client_id_to_subscription_id_mapping

        # Build subscription info
        new_subs: Dict[str, SubscriptionInfo] = {}
        for sub in subscriptions:
            # Find which client owns this subscription
            owner_client = None
            for client_id, sub_ids in client_sub_mapping.items():
                if sub.id in sub_ids:
                    owner_client = client_id
                    break

            if owner_client:
                new_subs[sub.id] = SubscriptionInfo(
                    subscription_id=sub.id,
                    topic_type=getattr(sub, "topic_type", "unknown"),
                    agent_type=getattr(sub, "agent_type", "unknown"),
                    client_id=owner_client,
                )

        self._state.subscriptions = new_subs

        # Update client subscription lists
        for client_id, client_info in self._state.clients.items():
            client_info.subscriptions = [
                sub_id for sub_id in client_sub_mapping.get(client_id, set())
            ]

    def _update_message_stats(self) -> None:
        """Update message statistics."""
        now = time.time()

        # Calculate rates (messages per minute)
        one_minute_ago = now - 60
        self._messages_last_minute = [t for t in self._messages_last_minute if t > one_minute_ago]
        self._events_last_minute = [t for t in self._events_last_minute if t > one_minute_ago]

        self._state.message_stats.requests_per_minute = len(self._messages_last_minute)
        self._state.message_stats.events_per_minute = len(self._events_last_minute)

        # Calculate average response time
        if self._response_times:
            self._state.message_stats.avg_response_time_ms = (
                sum(self._response_times[-100:]) / len(self._response_times[-100:]) * 1000
            )

        # Count pending requests
        total_pending = sum(len(pending) for pending in self._servicer._pending_responses.values())
        self._state.message_stats.pending_requests = total_pending

    def record_client_connected(self, client_id: str) -> None:
        """Record a client connection."""
        self._client_connect_times[client_id] = datetime.now()
        self._state.clients[client_id] = ClientInfo(
            client_id=client_id,
            connected_at=datetime.now(),
        )

    def record_client_disconnected(self, client_id: str) -> None:
        """Record a client disconnection."""
        if client_id in self._state.clients:
            self._state.clients[client_id].is_active = False

    def record_agent_registered(self, agent_type: str, client_id: str) -> None:
        """Record an agent registration."""
        self._state.agents[agent_type] = AgentStatus(
            agent_type=agent_type,
            client_id=client_id,
            state=AgentState.IDLE,
        )
        if client_id in self._state.clients:
            self._state.clients[client_id].agent_types.append(agent_type)

    def record_agent_unregistered(self, agent_type: str) -> None:
        """Record an agent unregistration."""
        if agent_type in self._state.agents:
            del self._state.agents[agent_type]

    def record_request(self, request_id: str, agent_type: str) -> None:
        """Record an RPC request."""
        self._request_times[request_id] = time.time()
        self._messages_last_minute.append(time.time())
        self._state.message_stats.total_requests += 1

        if agent_type in self._state.agents:
            self._state.agents[agent_type].state = AgentState.BUSY
            self._state.agents[agent_type].messages_received += 1
            self._state.agents[agent_type].last_activity = datetime.now()

    def record_response(self, request_id: str, agent_type: str) -> None:
        """Record an RPC response."""
        now = time.time()
        if request_id in self._request_times:
            response_time = now - self._request_times.pop(request_id)
            self._response_times.append(response_time)

        self._state.message_stats.total_responses += 1

        if agent_type in self._state.agents:
            self._state.agents[agent_type].state = AgentState.IDLE
            self._state.agents[agent_type].messages_sent += 1
            self._state.agents[agent_type].last_activity = datetime.now()

    def record_event(self, topic_type: str) -> None:
        """Record an event publication."""
        self._events_last_minute.append(time.time())
        self._state.message_stats.total_events += 1

    def record_error(self, agent_type: str, error: str) -> None:
        """Record an error for an agent."""
        if agent_type in self._state.agents:
            self._state.agents[agent_type].state = AgentState.ERROR
            self._state.agents[agent_type].errors.append(error)


class ConnectionManager:
    """Manages WebSocket connections for the dashboard."""

    def __init__(self) -> None:
        self._active_connections: Set[WebSocket] = set()

    async def connect(self, websocket: WebSocket) -> None:
        """Accept a new WebSocket connection."""
        await websocket.accept()
        self._active_connections.add(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        """Remove a WebSocket connection."""
        self._active_connections.discard(websocket)

    async def broadcast(self, message: Dict[str, Any]) -> None:
        """Broadcast a message to all connected clients."""
        message_json = json.dumps(message)
        dead_connections = set()

        for connection in self._active_connections:
            try:
                await connection.send_text(message_json)
            except Exception:
                dead_connections.add(connection)

        # Clean up dead connections
        self._active_connections -= dead_connections


class DashboardServer:
    """Dashboard server with FastAPI and WebSocket support."""

    def __init__(
        self,
        servicer: "GrpcWorkerAgentRuntimeHostServicer",
        host: str = "127.0.0.1",
        port: int = 8080,
    ) -> None:
        self._servicer = servicer
        self._host = host
        self._port = port
        self._state_tracker = DashboardStateTracker(servicer)
        self._connection_manager = ConnectionManager()
        self._app: Optional[FastAPI] = None
        self._server_task: Optional[asyncio.Task[None]] = None

    def _create_app(self) -> FastAPI:
        """Create the FastAPI application."""

        @asynccontextmanager
        async def lifespan(app: FastAPI):
            # Startup: start state broadcast task
            broadcast_task = asyncio.create_task(self._broadcast_state_loop())
            yield
            # Shutdown: cancel broadcast task
            broadcast_task.cancel()
            try:
                await broadcast_task
            except asyncio.CancelledError:
                pass

        app = FastAPI(
            title="AutoGen Runtime Dashboard",
            description="Dashboard for monitoring and controlling distributed agent runtime",
            version="0.1.0",
            lifespan=lifespan,
        )

        # Add CORS middleware
        app.add_middleware(
            CORSMiddleware,
            allow_origins=["*"],
            allow_credentials=True,
            allow_methods=["*"],
            allow_headers=["*"],
        )

        # Register routes
        self._register_routes(app)

        return app

    def _register_routes(self, app: FastAPI) -> None:
        """Register API routes."""

        @app.get("/", response_class=HTMLResponse)
        async def root():
            """Serve the dashboard UI."""
            return self._get_html_ui()

        @app.get("/api/state")
        async def get_state():
            """Get current dashboard state."""
            return self._state_tracker.get_state().to_dict()

        @app.get("/api/agents")
        async def get_agents():
            """Get list of registered agents."""
            state = self._state_tracker.get_state()
            return {"agents": [agent.to_dict() for agent in state.agents.values()]}

        @app.get("/api/agents/{agent_type}")
        async def get_agent(agent_type: str):
            """Get details of a specific agent."""
            state = self._state_tracker.get_state()
            if agent_type in state.agents:
                return state.agents[agent_type].to_dict()
            return {"error": f"Agent {agent_type} not found"}, 404

        @app.get("/api/clients")
        async def get_clients():
            """Get list of connected clients."""
            state = self._state_tracker.get_state()
            return {"clients": [client.to_dict() for client in state.clients.values()]}

        @app.get("/api/stats")
        async def get_stats():
            """Get message statistics."""
            state = self._state_tracker.get_state()
            return state.message_stats.to_dict()

        @app.get("/api/subscriptions")
        async def get_subscriptions():
            """Get list of subscriptions."""
            state = self._state_tracker.get_state()
            return {"subscriptions": [sub.to_dict() for sub in state.subscriptions.values()]}

        @app.websocket("/ws")
        async def websocket_endpoint(websocket: WebSocket):
            """WebSocket endpoint for real-time updates."""
            await self._connection_manager.connect(websocket)
            try:
                # Send initial state
                await websocket.send_text(
                    json.dumps({
                        "type": MSG_STATE_UPDATE,
                        "data": self._state_tracker.get_state().to_dict(),
                    })
                )

                # Keep connection alive and handle incoming messages
                while True:
                    data = await websocket.receive_text()
                    try:
                        message = json.loads(data)
                        await self._handle_websocket_message(websocket, message)
                    except json.JSONDecodeError:
                        await websocket.send_text(
                            json.dumps({"type": "error", "message": "Invalid JSON"})
                        )
            except WebSocketDisconnect:
                self._connection_manager.disconnect(websocket)
            except Exception as e:
                logger.error(f"WebSocket error: {e}")
                self._connection_manager.disconnect(websocket)

    async def _handle_websocket_message(self, websocket: WebSocket, message: Dict[str, Any]) -> None:
        """Handle incoming WebSocket messages."""
        msg_type = message.get("type")

        if msg_type == "ping":
            await websocket.send_text(json.dumps({"type": "pong"}))

        elif msg_type == "get_state":
            await websocket.send_text(
                json.dumps({
                    "type": MSG_STATE_UPDATE,
                    "data": self._state_tracker.get_state().to_dict(),
                })
            )

        elif msg_type == "control":
            # Handle control commands
            await self._handle_control_command(websocket, message.get("command", {}))

        else:
            await websocket.send_text(
                json.dumps({"type": "error", "message": f"Unknown message type: {msg_type}"})
            )

    async def _handle_control_command(self, websocket: WebSocket, command: Dict[str, Any]) -> None:
        """Handle control commands from dashboard."""
        action = command.get("action")

        if action == "send_message":
            # Send a test message to an agent
            target = command.get("target")
            message_content = command.get("message")
            # This would need to be implemented based on the servicer capabilities
            await websocket.send_text(
                json.dumps({
                    "type": "control_response",
                    "success": False,
                    "message": "Send message not yet implemented",
                })
            )

        elif action == "get_logs":
            # Return recent logs
            await websocket.send_text(
                json.dumps({
                    "type": "control_response",
                    "success": True,
                    "logs": [],  # Would be populated from log buffer
                })
            )

        else:
            await websocket.send_text(
                json.dumps({
                    "type": "control_response",
                    "success": False,
                    "message": f"Unknown action: {action}",
                })
            )

    async def _broadcast_state_loop(self) -> None:
        """Periodically broadcast state updates to all connected clients."""
        while True:
            try:
                state = self._state_tracker.get_state()
                await self._connection_manager.broadcast({
                    "type": MSG_STATE_UPDATE,
                    "data": state.to_dict(),
                })
            except Exception as e:
                logger.error(f"Error broadcasting state: {e}")

            await asyncio.sleep(1)  # Update every second

    def _get_html_ui(self) -> str:
        """Get the HTML UI for the dashboard."""
        return """<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>AutoGen Runtime Dashboard</title>
    <script src="https://cdn.jsdelivr.net/npm/vue@3/dist/vue.global.prod.js"></script>
    <style>
        * { box-sizing: border-box; }
        body { margin: 0; padding: 0; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background: #f0f2f5; }
        #app { padding: 24px; min-height: 100vh; }
        .header { background: #001529; padding: 16px 24px; margin: -24px -24px 24px -24px; }
        .header h1 { color: white; margin: 0; font-size: 20px; }
        .stats-row { display: flex; gap: 16px; margin-bottom: 24px; flex-wrap: wrap; }
        .stat-card { background: white; border-radius: 8px; padding: 20px; text-align: center; flex: 1; min-width: 150px; }
        .stat-value { font-size: 32px; font-weight: bold; color: #1890ff; }
        .stat-label { color: #666; margin-top: 8px; }
        .section-title { font-size: 18px; font-weight: bold; margin-bottom: 16px; }
        .section-row { display: flex; gap: 24px; margin-bottom: 24px; flex-wrap: wrap; }
        .section-col { flex: 1; min-width: 300px; }
        .agent-card, .client-card { background: white; border-radius: 8px; padding: 16px; margin-bottom: 16px; }
        .agent-header, .client-header { display: flex; justify-content: space-between; align-items: flex-start; }
        .agent-title, .client-title { font-weight: bold; }
        .agent-meta, .client-meta { color: #666; font-size: 12px; margin-top: 4px; }
        .agent-stats { display: flex; gap: 16px; margin-top: 12px; font-size: 12px; color: #888; }
        .status-badge { display: inline-block; padding: 4px 12px; border-radius: 12px; font-size: 12px; }
        .status-idle { background: #e6f7ff; color: #1890ff; }
        .status-busy { background: #fff7e6; color: #fa8c16; }
        .status-error { background: #fff1f0; color: #f5222d; }
        .status-active { background: #f6ffed; color: #52c41a; }
        .subscription-table { width: 100%; border-collapse: collapse; background: white; border-radius: 8px; overflow: hidden; }
        .subscription-table th, .subscription-table td { padding: 12px; text-align: left; border-bottom: 1px solid #f0f0f0; }
        .subscription-table th { background: #fafafa; font-weight: 600; }
        .subscription-table tr:last-child td { border-bottom: none; }
        .empty-state { background: white; border-radius: 8px; padding: 24px; text-align: center; color: #999; }
        .footer { margin-top: 24px; color: #666; font-size: 12px; }
        .ws-status { font-weight: bold; }
    </style>
</head>
<body>
    <div id="app">
        <div class="header">
            <h1>🤖 AutoGen Runtime Dashboard</h1>
        </div>

        <div class="stats-row">
            <div class="stat-card">
                <div class="stat-value">{{ agentCount }}</div>
                <div class="stat-label">Registered Agents</div>
            </div>
            <div class="stat-card">
                <div class="stat-value">{{ clientCount }}</div>
                <div class="stat-label">Connected Clients</div>
            </div>
            <div class="stat-card">
                <div class="stat-value">{{ state.message_stats?.total_requests || 0 }}</div>
                <div class="stat-label">Total Requests</div>
            </div>
            <div class="stat-card">
                <div class="stat-value">{{ state.message_stats?.pending_requests || 0 }}</div>
                <div class="stat-label">Pending Requests</div>
            </div>
        </div>

        <div class="stats-row">
            <div class="stat-card">
                <div class="stat-value">{{ requestsPerMinute }}/min</div>
                <div class="stat-label">Requests Rate</div>
            </div>
            <div class="stat-card">
                <div class="stat-value">{{ avgResponseTime }}ms</div>
                <div class="stat-label">Avg Response Time</div>
            </div>
            <div class="stat-card">
                <div class="stat-value">{{ state.message_stats?.total_events || 0 }}</div>
                <div class="stat-label">Total Events</div>
            </div>
            <div class="stat-card">
                <div class="stat-value">{{ eventsPerMinute }}/min</div>
                <div class="stat-label">Events Rate</div>
            </div>
        </div>

        <div class="section-row">
            <div class="section-col">
                <div class="section-title">Registered Agents</div>
                <div v-for="(agent, type) in state.agents" :key="type" class="agent-card">
                    <div class="agent-header">
                        <div>
                            <div class="agent-title">{{ type }}</div>
                            <div class="agent-meta">Client: {{ agent.client_id }}</div>
                        </div>
                        <span :class="'status-badge status-' + agent.state">{{ agent.state }}</span>
                    </div>
                    <div class="agent-stats">
                        <span>Sent: {{ agent.messages_sent || 0 }}</span>
                        <span>Received: {{ agent.messages_received || 0 }}</span>
                        <span>Instances: {{ agent.instance_count || 1 }}</span>
                    </div>
                </div>
                <div v-if="agentCount === 0" class="empty-state">
                    No agents registered
                </div>
            </div>

            <div class="section-col">
                <div class="section-title">Connected Clients (Workers)</div>
                <div v-for="(client, id) in state.clients" :key="id" class="client-card">
                    <div class="client-header">
                        <div>
                            <div class="client-title">{{ client.client_id }}</div>
                            <div class="client-meta">Connected: {{ formatTime(client.connected_at) }}</div>
                        </div>
                        <span :class="client.is_active ? 'status-badge status-active' : 'status-badge status-error'">
                            {{ client.is_active ? 'Active' : 'Disconnected' }}
                        </span>
                    </div>
                    <div v-if="client.agent_types && client.agent_types.length > 0" style="margin-top: 8px; font-size: 12px;">
                        <strong>Agents:</strong> {{ client.agent_types.join(', ') }}
                    </div>
                    <div v-if="client.subscriptions && client.subscriptions.length > 0" style="margin-top: 4px; font-size: 12px; color: #666;">
                        <strong>Subscriptions:</strong> {{ client.subscriptions.length }}
                    </div>
                </div>
                <div v-if="clientCount === 0" class="empty-state">
                    No clients connected
                </div>
            </div>
        </div>

        <div class="section-title">Subscriptions</div>
        <table class="subscription-table">
            <thead>
                <tr>
                    <th>Subscription ID</th>
                    <th>Topic Type</th>
                    <th>Agent Type</th>
                    <th>Client ID</th>
                </tr>
            </thead>
            <tbody>
                <tr v-for="sub in subscriptionList" :key="sub.subscription_id">
                    <td style="max-width: 200px; overflow: hidden; text-overflow: ellipsis;">{{ sub.subscription_id }}</td>
                    <td>{{ sub.topic_type }}</td>
                    <td>{{ sub.agent_type }}</td>
                    <td style="max-width: 200px; overflow: hidden; text-overflow: ellipsis;">{{ sub.client_id }}</td>
                </tr>
                <tr v-if="subscriptionList.length === 0">
                    <td colspan="4" style="text-align: center; color: #999; padding: 24px;">No subscriptions</td>
                </tr>
            </tbody>
        </table>

        <div class="footer">
            Uptime: {{ formatUptime(state.uptime_seconds) }} |
            WebSocket: <span class="ws-status" :style="{ color: wsConnected ? '#52c41a' : '#f5222d' }">{{ wsConnected ? 'Connected' : 'Disconnected' }}</span>
        </div>
    </div>

    <script>
        const { createApp, ref, reactive, onMounted, computed } = Vue;

        createApp({
            setup() {
                const state = reactive({
                    agents: {},
                    clients: {},
                    subscriptions: {},
                    message_stats: {},
                    uptime_seconds: 0,
                });
                const wsConnected = ref(false);
                let ws = null;

                const agentCount = computed(() => Object.keys(state.agents || {}).length);
                const clientCount = computed(() => Object.keys(state.clients || {}).length);
                const subscriptionList = computed(() => Object.values(state.subscriptions || {}));
                const requestsPerMinute = computed(() => (state.message_stats?.requests_per_minute || 0).toFixed(1));
                const eventsPerMinute = computed(() => (state.message_stats?.events_per_minute || 0).toFixed(1));
                const avgResponseTime = computed(() => (state.message_stats?.avg_response_time_ms || 0).toFixed(2));

                function connectWebSocket() {
                    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
                    ws = new WebSocket(`${protocol}//${window.location.host}/ws`);

                    ws.onopen = () => {
                        wsConnected.value = true;
                        console.log('WebSocket connected');
                    };

                    ws.onmessage = (event) => {
                        const message = JSON.parse(event.data);
                        if (message.type === 'state_update') {
                            Object.assign(state, message.data);
                        }
                    };

                    ws.onclose = () => {
                        wsConnected.value = false;
                        console.log('WebSocket disconnected, reconnecting...');
                        setTimeout(connectWebSocket, 3000);
                    };

                    ws.onerror = (error) => {
                        console.error('WebSocket error:', error);
                    };
                }

                function formatTime(isoString) {
                    if (!isoString) return 'N/A';
                    const date = new Date(isoString);
                    return date.toLocaleTimeString();
                }

                function formatUptime(seconds) {
                    if (!seconds) return 'N/A';
                    const hours = Math.floor(seconds / 3600);
                    const minutes = Math.floor((seconds % 3600) / 60);
                    const secs = Math.floor(seconds % 60);
                    return `${hours}h ${minutes}m ${secs}s`;
                }

                onMounted(() => {
                    connectWebSocket();
                });

                return {
                    state,
                    wsConnected,
                    agentCount,
                    clientCount,
                    subscriptionList,
                    requestsPerMinute,
                    eventsPerMinute,
                    avgResponseTime,
                    formatTime,
                    formatUptime,
                };
            },
        }).mount('#app');
    </script>
</body>
</html>"""

    @property
    def app(self) -> FastAPI:
        """Get the FastAPI application."""
        if self._app is None:
            self._app = self._create_app()
        return self._app

    @property
    def state_tracker(self) -> DashboardStateTracker:
        """Get the state tracker for external updates."""
        return self._state_tracker

    async def start(self) -> None:
        """Start the dashboard server."""
        import uvicorn

        config = uvicorn.Config(
            self.app,
            host=self._host,
            port=self._port,
            log_level="warning",
        )
        server = uvicorn.Server(config)
        self._server_task = asyncio.create_task(server.serve())
        logger.info(f"Dashboard started at http://{self._host}:{self._port}")

    async def stop(self) -> None:
        """Stop the dashboard server."""
        if self._server_task:
            self._server_task.cancel()
            try:
                await self._server_task
            except asyncio.CancelledError:
                pass
        logger.info("Dashboard stopped")