# src/legion_sdk/envelope.py
"""Message envelope serialization and deserialization.

Implements wire protocol Section 4 (envelope) and Section 13 (consumer processing).
"""

from __future__ import annotations

import dataclasses
import json
import time
from typing import Any

import pika

from legion_sdk.types import IncomingMessage, TaskHeaders

# Keys that live in AMQP properties, not the body (Section 4.2 ENVELOPE_KEYS)
ENVELOPE_KEYS: set[str] = {
    "headers",
    "content_type",
    "content_encoding",
    "persistent",
    "expiration",
    "priority",
    "app_id",
    "user_id",
    "reply_to",
    "correlation_id",
    "message_id",
    "routing_key",
    "exchange",
    "type",
}

# Header keys that map to TaskHeaders fields
_HEADER_FIELDS: set[str] = {f.name for f in dataclasses.fields(TaskHeaders)}


def deserialize_message(
    body: bytes, properties: pika.BasicProperties, delivery_tag: int
) -> IncomingMessage:
    """Deserialize an AMQP message into an IncomingMessage.

    Follows wire protocol Section 13: decrypt -> deserialize -> header merge -> function resolution.

    Args:
        body: Raw message body bytes.
        properties: AMQP message properties.
        delivery_tag: Delivery tag for ack/nack.

    Raises:
        NotImplementedError: If content_encoding indicates encryption.
    """
    encoding = getattr(properties, "content_encoding", "identity") or "identity"
    if encoding.startswith("encrypted"):
        raise NotImplementedError(f"Decryption not supported for encoding: {encoding}")

    content_type = getattr(properties, "content_type", "application/json") or "application/json"
    if content_type == "application/json":
        parsed: dict[str, Any] = json.loads(body)
    else:
        parsed = {"value": body.decode("utf-8", errors="replace")}

    raw_headers: dict[str, Any] = properties.headers or {}

    header_kwargs: dict[str, Any] = {}
    for key, value in raw_headers.items():
        if key in _HEADER_FIELDS:
            header_kwargs[key] = value

    headers = TaskHeaders(**header_kwargs)

    function = raw_headers.get("function") or parsed.get("function", "")

    return IncomingMessage(headers=headers, body=parsed, function=function, delivery_tag=delivery_tag)


def serialize_body(data: dict[str, Any]) -> bytes:
    """Serialize a dict to JSON bytes for publishing."""
    return json.dumps(data, default=str).encode("utf-8")


def build_properties(
    routing_key: str,
    message_type: str = "task",
    headers: dict[str, Any] | None = None,
    persistent: bool = True,
    priority: int = 0,
    expiration: str | None = None,
    message_id: str | None = None,
    correlation_id: str | None = None,
) -> pika.BasicProperties:
    """Build AMQP properties matching wire protocol Section 4.1.

    Args:
        routing_key: Message routing key.
        message_type: AMQP type field (default: "task").
        headers: Optional AMQP headers dict.
        persistent: Whether the message survives broker restart.
        priority: Message priority (0-9).
        expiration: TTL in milliseconds as string.
        message_id: Unique message identifier.
        correlation_id: Correlation identifier for request/response.
    """
    return pika.BasicProperties(
        content_type="application/json",
        content_encoding="identity",
        type=message_type,
        app_id="legion",
        delivery_mode=2 if persistent else 1,
        priority=priority,
        expiration=expiration,
        headers=headers or {},
        message_id=message_id,
        correlation_id=correlation_id,
        timestamp=int(time.time()),
    )
