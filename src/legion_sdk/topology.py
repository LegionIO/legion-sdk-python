# src/legion_sdk/topology.py
"""AMQP topology declaration matching wire protocol Sections 5, 6, and 15.

Exchange defaults (Section 5.1): topic, durable, no auto-delete.
Queue defaults (Section 6.1): durable, manual_ack, quorum, DLX.
Binding pattern (Section 6.4): {runner} and {lex_name}.{runner}.#
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pika.adapters.blocking_connection import BlockingChannel


def declare_extension_topology(channel: BlockingChannel, lex_name: str, runners: list[str]) -> None:
    """Declare the full AMQP topology for a non-Ruby LEX.

    Args:
        channel: An open AMQP channel.
        lex_name: Extension name (e.g., "weather"). Becomes the exchange name.
        runners: List of runner names (e.g., ["forecast", "history"]).
    """
    # Main exchange (Section 5.1)
    channel.exchange_declare(exchange=lex_name, exchange_type="topic", durable=True, auto_delete=False)

    # Dead-letter exchange (Section 5.2)
    channel.exchange_declare(exchange=f"{lex_name}.dlx", exchange_type="fanout", durable=True, auto_delete=False)

    for runner in runners:
        queue_name = f"{lex_name}.{runner}"

        # Queue with quorum type and DLX (Section 6.1)
        channel.queue_declare(
            queue=queue_name,
            durable=True,
            exclusive=False,
            auto_delete=False,
            arguments={"x-queue-type": "quorum", "x-dead-letter-exchange": f"{lex_name}.dlx"},
        )

        # Two bindings per runner (Section 6.4)
        channel.queue_bind(queue=queue_name, exchange=lex_name, routing_key=runner)
        channel.queue_bind(queue=queue_name, exchange=lex_name, routing_key=f"{lex_name}.{runner}.#")
