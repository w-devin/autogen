"""Data models for Dashboard state and metrics."""

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional


class AgentState(Enum):
    """Agent working state."""

    IDLE = "idle"
    BUSY = "busy"
    ERROR = "error"
    UNKNOWN = "unknown"


@dataclass
class AgentStatus:
    """Status information for an agent type."""

    agent_type: str
    client_id: str
    state: AgentState = AgentState.UNKNOWN
    instance_count: int = 1
    messages_sent: int = 0
    messages_received: int = 0
    last_activity: Optional[datetime] = None
    errors: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "agent_type": self.agent_type,
            "client_id": self.client_id,
            "state": self.state.value,
            "instance_count": self.instance_count,
            "messages_sent": self.messages_sent,
            "messages_received": self.messages_received,
            "last_activity": self.last_activity.isoformat() if self.last_activity else None,
            "errors": self.errors,
        }


@dataclass
class ClientInfo:
    """Information about a connected client (worker)."""

    client_id: str
    connected_at: datetime
    agent_types: List[str] = field(default_factory=list)
    subscriptions: List[str] = field(default_factory=list)
    is_active: bool = True

    def to_dict(self) -> Dict[str, Any]:
        return {
            "client_id": self.client_id,
            "connected_at": self.connected_at.isoformat(),
            "agent_types": self.agent_types,
            "subscriptions": self.subscriptions,
            "is_active": self.is_active,
        }


@dataclass
class MessageStats:
    """Statistics for message flow."""

    total_requests: int = 0
    total_responses: int = 0
    total_events: int = 0
    pending_requests: int = 0
    requests_per_minute: float = 0.0
    events_per_minute: float = 0.0
    avg_response_time_ms: float = 0.0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "total_requests": self.total_requests,
            "total_responses": self.total_responses,
            "total_events": self.total_events,
            "pending_requests": self.pending_requests,
            "requests_per_minute": self.requests_per_minute,
            "events_per_minute": self.events_per_minute,
            "avg_response_time_ms": self.avg_response_time_ms,
        }


@dataclass
class SubscriptionInfo:
    """Information about a subscription."""

    subscription_id: str
    topic_type: str
    agent_type: str
    client_id: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "subscription_id": self.subscription_id,
            "topic_type": self.topic_type,
            "agent_type": self.agent_type,
            "client_id": self.client_id,
        }


@dataclass
class DashboardState:
    """Complete state of the dashboard."""

    agents: Dict[str, AgentStatus] = field(default_factory=dict)
    clients: Dict[str, ClientInfo] = field(default_factory=dict)
    subscriptions: Dict[str, SubscriptionInfo] = field(default_factory=dict)
    message_stats: MessageStats = field(default_factory=MessageStats)
    uptime_seconds: float = 0.0
    started_at: Optional[datetime] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "agents": {k: v.to_dict() for k, v in self.agents.items()},
            "clients": {k: v.to_dict() for k, v in self.clients.items()},
            "subscriptions": {k: v.to_dict() for k, v in self.subscriptions.items()},
            "message_stats": self.message_stats.to_dict(),
            "uptime_seconds": self.uptime_seconds,
            "started_at": self.started_at.isoformat() if self.started_at else None,
        }