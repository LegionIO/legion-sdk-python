"""Heartbeat publishing per wire protocol Section 9.

Publishes periodic heartbeats to the `node` exchange with routing key `status`.
Type: heartbeat, expiration: 5000ms (5-second TTL).

IMPORTANT: pika BlockingConnection is not thread-safe. The heartbeat publisher
creates its own dedicated connection so it can safely publish from a background
thread without interfering with the main consumer channel.
"""

from __future__ import annotations

import logging
import os
import threading
import time
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

import pika

if TYPE_CHECKING:
    from pika.adapters.blocking_connection import BlockingChannel, BlockingConnection

from legion_sdk.connection import create_connection
from legion_sdk.envelope import serialize_body
from legion_sdk.types import ConnectionConfig

logger = logging.getLogger("legion_sdk.heartbeat")


def build_heartbeat_body(name: str, status: str = "healthy", version: str | None = None) -> dict[str, Any]:
    """Build a heartbeat message body (Section 9.1)."""
    body: dict[str, Any] = {
        "name": name,
        "pid": os.getpid(),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "status": status,
    }
    if version is not None:
        body["version"] = version
    return body


class HeartbeatPublisher:
    """Publishes heartbeats on a background thread using a dedicated connection.

    Uses its own AMQP connection to avoid thread-safety issues with pika's
    BlockingConnection (which is not thread-safe).

    Args:
        config: RabbitMQ connection parameters (creates a dedicated connection).
        node_name: Node identifier.
        interval: Seconds between heartbeats (default: 30).
        version: Optional version string included in heartbeat.
    """

    def __init__(
        self,
        config: ConnectionConfig,
        node_name: str,
        interval: int = 30,
        version: str | None = None,
    ) -> None:
        self._config = config
        self._node_name = node_name
        self._interval = interval
        self._version = version
        self._stop_event = threading.Event()
        self._connection: BlockingConnection | None = None
        self._channel: BlockingChannel | None = None

    def _ensure_connection(self) -> None:
        """Create or reconnect the dedicated heartbeat connection."""
        if self._connection is None or not self._connection.is_open:
            self._connection = create_connection(self._config)
            self._channel = self._connection.channel()
            self._channel.exchange_declare(exchange="node", exchange_type="topic", durable=True, auto_delete=False)

    def _publish_once(self) -> None:
        self._ensure_connection()
        body = serialize_body(build_heartbeat_body(name=self._node_name, version=self._version))
        properties = pika.BasicProperties(
            content_type="application/json",
            content_encoding="identity",
            type="heartbeat",
            app_id="legion",
            expiration="5000",
            delivery_mode=1,
            timestamp=int(time.time()),
        )
        self._channel.basic_publish(exchange="node", routing_key="status", body=body, properties=properties)

    def start(self) -> threading.Thread:
        """Start the heartbeat background thread. Returns the thread."""
        self._stop_event.clear()
        thread = threading.Thread(target=self._run, daemon=True, name="legion-heartbeat")
        thread.start()
        return thread

    def stop(self) -> None:
        """Signal the heartbeat thread to stop and close its connection."""
        self._stop_event.set()
        if self._connection and self._connection.is_open:
            try:
                self._connection.close()
            except Exception:
                logger.debug("Error closing heartbeat connection", exc_info=True)

    def _run(self) -> None:
        while not self._stop_event.is_set():
            try:
                self._publish_once()
            except Exception:
                logger.warning("Heartbeat publish failed for node '%s'", self._node_name, exc_info=True)
            self._stop_event.wait(self._interval)
