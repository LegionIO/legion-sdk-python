# src/legion_sdk/registration.py
"""Optional extension registration per wire protocol Section 8.7.

Publishes a LexRegister message so the Legion cluster knows about this worker's
available runners and functions.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pika.adapters.blocking_connection import BlockingChannel

from legion_sdk.envelope import build_properties, serialize_body


def publish_registration(
    channel: BlockingChannel,
    lex_name: str,
    runner_name: str,
    functions: dict[str, dict[str, Any]],
) -> None:
    """Publish an extension registration message (Section 8.7, Section 15 Step 6)."""
    payload: dict[str, Any] = {
        "function": "save",
        "runner_namespace": f"{lex_name}.{runner_name}",
        "extension_namespace": lex_name,
        "opts": {
            lex_name: {
                "extension": lex_name,
                "extension_name": lex_name,
                "runner_name": runner_name,
                "runner_class": f"{lex_name}.{runner_name}",
                "class_methods": functions,
            }
        },
    }

    body = serialize_body(payload)
    properties = build_properties(routing_key="extension_manager.register.save")

    channel.exchange_declare(exchange="extensions", exchange_type="topic", durable=True, auto_delete=False)

    channel.basic_publish(
        exchange="extensions",
        routing_key="extension_manager.register.save",
        body=body,
        properties=properties,
    )
