# tests/test_connection.py
"""Tests for RabbitMQ connection management."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

from legion_sdk.connection import create_channel, create_connection
from legion_sdk.types import ConnectionConfig


class TestCreateConnection:
    def test_creates_blocking_connection_with_config(self) -> None:
        config = ConnectionConfig(host="rabbit.local", port=5673, username="app", password="secret", vhost="/legion")
        with patch("legion_sdk.connection.pika.BlockingConnection") as mock_conn:
            mock_conn.return_value = MagicMock()
            conn = create_connection(config)
            call_args = mock_conn.call_args[0][0]
            assert call_args.host == "rabbit.local"
            assert call_args.port == 5673
            assert call_args.virtual_host == "/legion"
            assert conn is mock_conn.return_value

    def test_uses_defaults_from_default_config(self) -> None:
        config = ConnectionConfig()
        with patch("legion_sdk.connection.pika.BlockingConnection") as mock_conn:
            mock_conn.return_value = MagicMock()
            create_connection(config)
            call_args = mock_conn.call_args[0][0]
            assert call_args.host == "127.0.0.1"
            assert call_args.port == 5672

    def test_uses_defaults_when_config_is_none(self) -> None:
        with patch("legion_sdk.connection.pika.BlockingConnection") as mock_conn:
            mock_conn.return_value = MagicMock()
            create_connection(None)
            call_args = mock_conn.call_args[0][0]
            assert call_args.host == "127.0.0.1"
            assert call_args.port == 5672


class TestCreateChannel:
    def test_creates_channel_with_prefetch(self) -> None:
        mock_conn = MagicMock()
        mock_channel = MagicMock()
        mock_conn.channel.return_value = mock_channel
        channel = create_channel(mock_conn, prefetch=5)
        mock_channel.basic_qos.assert_called_once_with(prefetch_count=5)
        assert channel is mock_channel

    def test_default_prefetch_is_2(self) -> None:
        mock_conn = MagicMock()
        mock_channel = MagicMock()
        mock_conn.channel.return_value = mock_channel
        create_channel(mock_conn)
        mock_channel.basic_qos.assert_called_once_with(prefetch_count=2)
