# src/legion_sdk/worker.py
"""Worker: subscribe to queues, dispatch to handlers, ack/nack.

Implements wire protocol Section 13 (consumer processing) and Section 15 Steps 3-5.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pika.adapters.blocking_connection import BlockingChannel, BlockingConnection

from legion_sdk.connection import create_channel, create_connection
from legion_sdk.envelope import deserialize_message
from legion_sdk.publisher import Publisher
from legion_sdk.topology import declare_extension_topology
from legion_sdk.types import ConnectionConfig, IncomingMessage

logger = logging.getLogger("legion_sdk")

HandlerFunc = Callable[[IncomingMessage], dict[str, Any] | None]


class Worker:
    """A Legion worker that consumes AMQP messages and dispatches to handlers.

    Usage:
        worker = Worker(lex_name="weather", config=ConnectionConfig())
        worker.register("forecast", "get", my_get_handler)
        worker.register("forecast", "list", my_list_handler)
        worker.start()

    Args:
        lex_name: Extension name (becomes the AMQP exchange).
        config: RabbitMQ connection parameters.
        node_name: Node identifier for consumer tags and heartbeat.
        prefetch: Consumer prefetch count (default: 2).
    """

    def __init__(
        self,
        lex_name: str,
        config: ConnectionConfig | None = None,
        node_name: str = "python-worker",
        prefetch: int = 2,
    ) -> None:
        self._lex_name = lex_name
        self._config = config or ConnectionConfig()
        self._node_name = node_name
        self._prefetch = prefetch
        self._handlers: dict[str, HandlerFunc] = {}
        self._runners: list[str] = []
        self._connection: BlockingConnection | None = None
        self._channel: BlockingChannel | None = None
        self._publisher: Publisher | None = None

    def register(self, runner: str, function: str, handler: HandlerFunc) -> None:
        """Register a handler for a runner.function pair.

        Args:
            runner: Runner name (e.g., "forecast").
            function: Function name (e.g., "get").
            handler: Callable that receives an IncomingMessage and returns a result dict (or None).
        """
        key = f"{runner}.{function}"
        self._handlers[key] = handler
        if runner not in self._runners:
            self._runners.append(runner)

    def start(self) -> None:
        """Connect, declare topology, subscribe to queues, and start consuming.

        Blocks until interrupted (Ctrl+C) or the connection closes.

        Raises:
            RuntimeError: If start() has already been called on this worker.
        """
        if self._connection is not None:
            raise RuntimeError("Worker already started. Create a new Worker instance to restart.")
        self._connection = create_connection(self._config)
        self._channel = create_channel(self._connection, prefetch=self._prefetch)
        self._publisher = Publisher(self._channel)

        declare_extension_topology(self._channel, lex_name=self._lex_name, runners=self._runners)

        # Also declare the task exchange for status publishing
        self._channel.exchange_declare(exchange="task", exchange_type="topic", durable=True, auto_delete=False)

        for runner in self._runners:
            queue_name = f"{self._lex_name}.{runner}"
            consumer_tag = f"{self._node_name}_{self._lex_name}_{runner}_0"

            # Capture runner in closure
            def make_callback(r: str) -> Callable:
                def callback(ch: Any, method: Any, properties: Any, body: bytes) -> None:
                    msg = deserialize_message(body, properties, delivery_tag=method.delivery_tag)
                    self._dispatch(r, msg)
                return callback

            self._channel.basic_consume(
                queue=queue_name, on_message_callback=make_callback(runner), auto_ack=False, consumer_tag=consumer_tag
            )

        logger.info("Legion worker '%s' started (lex=%s, runners=%s)", self._node_name, self._lex_name, self._runners)

        try:
            self._channel.start_consuming()
        except KeyboardInterrupt:
            logger.info("Shutting down worker '%s'", self._node_name)
            self._channel.stop_consuming()
        finally:
            if self._connection and self._connection.is_open:
                self._connection.close()

    def _dispatch(self, runner: str, msg: IncomingMessage) -> None:
        """Dispatch a message to the registered handler, ack/nack based on result."""
        key = f"{runner}.{msg.function}"
        handler = self._handlers.get(key)

        if handler is None:
            logger.warning("No handler for %s (delivery_tag=%d)", key, msg.delivery_tag)
            self._channel.basic_nack(delivery_tag=msg.delivery_tag, requeue=False)
            return

        task_id = msg.headers.task_id
        try:
            handler(msg)
            self._channel.basic_ack(delivery_tag=msg.delivery_tag)
            if task_id is not None and self._publisher is not None:
                self._publisher.publish_status(task_id=task_id, status="task.completed")
            logger.debug("Completed %s (task_id=%s)", key, task_id)
        except Exception:
            logger.exception("Handler error for %s (task_id=%s)", key, task_id)
            self._channel.basic_nack(delivery_tag=msg.delivery_tag, requeue=False)
            if task_id is not None and self._publisher is not None:
                self._publisher.publish_status(task_id=task_id, status="task.exception")
