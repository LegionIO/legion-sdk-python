# src/legion_sdk/publisher.py
"""Message publishing for task status, subtask checks, and task dispatch.

Implements wire protocol Sections 8.1, 8.4, and 8.6.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pika.adapters.blocking_connection import BlockingChannel

from legion_sdk.envelope import build_properties, serialize_body
from legion_sdk.types import VALID_STATUSES


class Publisher:
    """Publishes Legion messages to AMQP exchanges.

    Args:
        channel: An open AMQP channel.
    """

    def __init__(self, channel: BlockingChannel) -> None:
        self._channel = channel

    def publish_status(self, task_id: int, status: str) -> None:
        """Publish a task status update (Section 8.4).

        Args:
            task_id: The task to update.
            status: One of the valid status codes from Section 12.1.

        Raises:
            ValueError: If status is not a valid status code.
        """
        if status not in VALID_STATUSES:
            raise ValueError(f"Invalid status: {status!r}. Must be one of {VALID_STATUSES}")

        body = serialize_body({"task_id": task_id, "status": status})
        properties = build_properties(routing_key="task.update", headers={"task_id": task_id})
        self._channel.basic_publish(exchange="task", routing_key="task.update", body=body, properties=properties)

    def publish_subtask_check(
        self,
        task_id: int,
        runner_class: str,
        function: str,
        result: dict[str, Any],
        parent_id: int | None = None,
        original_args: dict[str, Any] | None = None,
    ) -> None:
        """Publish a subtask check after task completion (Section 8.6).

        Args:
            task_id: Completed task ID.
            runner_class: Runner class path.
            function: Function name that completed.
            result: Result dict from the completed function.
            parent_id: Optional parent task ID.
            original_args: Optional original arguments from the completed task.
        """
        payload: dict[str, Any] = {
            "task_id": task_id,
            "runner_class": runner_class,
            "function": function,
            "result": result,
        }
        if parent_id is not None:
            payload["parent_id"] = parent_id
        if original_args is not None:
            payload["original_args"] = original_args

        body = serialize_body(payload)
        properties = build_properties(
            routing_key="task.subtask.check", headers={"task_id": task_id, "function": function}
        )
        self._channel.basic_publish(
            exchange="task", routing_key="task.subtask.check", body=body, properties=properties
        )

    def publish_task(
        self,
        exchange: str,
        routing_key: str,
        function: str,
        args: dict[str, Any] | None = None,
        headers: dict[str, Any] | None = None,
    ) -> None:
        """Publish a task message to a LEX exchange (Section 8.1).

        Args:
            exchange: Target exchange name.
            routing_key: Full routing key.
            function: Function to invoke on the target runner.
            args: Keyword arguments for the function. Merged into the body.
            headers: Optional AMQP headers.
        """
        payload: dict[str, Any] = {"function": function}
        if args:
            payload.update(args)

        body = serialize_body(payload)
        properties = build_properties(routing_key=routing_key, headers=headers or {"function": function})
        self._channel.basic_publish(exchange=exchange, routing_key=routing_key, body=body, properties=properties)
