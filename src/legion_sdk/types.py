"""Message types matching the Legion wire protocol v2.0.0."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class ConnectionConfig:
    """RabbitMQ connection parameters."""

    host: str = "127.0.0.1"
    port: int = 5672
    username: str = "guest"
    password: str = field(default="guest", repr=False)
    vhost: str = "/"


@dataclass
class TaskHeaders:
    """AMQP headers promoted from the message envelope (Section 4.2)."""

    task_id: int | None = None
    relationship_id: int | None = None
    trigger_namespace_id: int | None = None
    trigger_function_id: int | None = None
    parent_id: int | None = None
    master_id: int | None = None
    runner_namespace: str | None = None
    runner_class: str | None = None
    namespace_id: int | None = None
    function_id: int | None = None
    function: str | None = None
    chain_id: int | None = None
    debug: bool = False


@dataclass
class IncomingMessage:
    """A deserialized Legion message ready for function dispatch."""

    headers: TaskHeaders
    body: dict[str, Any]
    function: str
    delivery_tag: int = 0


VALID_STATUSES: frozenset[str] = frozenset({
    "task.scheduled",
    "task.delayed",
    "task.queued",
    "task.completed",
    "task.exception",
    "conditioner.queued",
    "conditioner.failed",
    "conditioner.exception",
    "transformer.queued",
    "transformer.succeeded",
    "transformer.exception",
})


@dataclass
class RunnerDefinition:
    """Defines a runner for topology creation and registration."""

    lex_name: str
    runner_name: str
    functions: dict[str, dict[str, Any]] = field(default_factory=dict)
