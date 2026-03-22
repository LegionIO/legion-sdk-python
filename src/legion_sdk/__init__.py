# src/legion_sdk/__init__.py
"""LegionIO Python SDK - polyglot agent runtime over AMQP 0.9.1."""

__version__ = "0.1.0"

from legion_sdk.connection import create_channel, create_connection
from legion_sdk.heartbeat import HeartbeatPublisher
from legion_sdk.publisher import Publisher
from legion_sdk.registration import publish_registration
from legion_sdk.types import ConnectionConfig, IncomingMessage, TaskHeaders
from legion_sdk.worker import Worker

__all__ = [
    "ConnectionConfig",
    "HeartbeatPublisher",
    "IncomingMessage",
    "Publisher",
    "TaskHeaders",
    "Worker",
    "create_channel",
    "create_connection",
    "publish_registration",
]
