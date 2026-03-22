# src/legion_sdk/connection.py
"""RabbitMQ connection management.

Wraps pika's BlockingConnection with Legion defaults from wire protocol Section 3.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pika

if TYPE_CHECKING:
    from pika.adapters.blocking_connection import BlockingChannel, BlockingConnection

from legion_sdk.types import ConnectionConfig


def create_connection(config: ConnectionConfig | None = None) -> BlockingConnection:
    """Create a blocking AMQP connection.

    Args:
        config: Connection parameters. Uses wire protocol defaults if None.
    """
    if config is None:
        config = ConnectionConfig()

    credentials = pika.PlainCredentials(config.username, config.password)
    parameters = pika.ConnectionParameters(
        host=config.host,
        port=config.port,
        virtual_host=config.vhost,
        credentials=credentials,
    )
    return pika.BlockingConnection(parameters)


def create_channel(connection: BlockingConnection, prefetch: int = 2) -> BlockingChannel:
    """Create a channel with prefetch (wire protocol default: 2).

    Args:
        connection: An open AMQP connection.
        prefetch: Consumer prefetch count.
    """
    channel = connection.channel()
    channel.basic_qos(prefetch_count=prefetch)
    return channel
