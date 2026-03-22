# tests/test_heartbeat.py
"""Tests for heartbeat publishing."""

from __future__ import annotations

import os
from unittest.mock import MagicMock, patch

from legion_sdk.heartbeat import HeartbeatPublisher, build_heartbeat_body
from legion_sdk.types import ConnectionConfig


class TestBuildHeartbeatBody:
    def test_includes_name_and_pid(self) -> None:
        body = build_heartbeat_body(name="test-node")
        assert body["name"] == "test-node"
        assert body["pid"] == os.getpid()

    def test_includes_status_default_healthy(self) -> None:
        body = build_heartbeat_body(name="test-node")
        assert body["status"] == "healthy"

    def test_custom_status(self) -> None:
        body = build_heartbeat_body(name="test-node", status="degraded")
        assert body["status"] == "degraded"

    def test_includes_timestamp(self) -> None:
        body = build_heartbeat_body(name="test-node")
        assert "timestamp" in body

    def test_includes_version_when_provided(self) -> None:
        body = build_heartbeat_body(name="test-node", version="0.1.0")
        assert body["version"] == "0.1.0"


class TestHeartbeatPublisher:
    def _make_publisher(self) -> tuple[HeartbeatPublisher, MagicMock]:
        """Create a HeartbeatPublisher with mocked connection."""
        config = ConnectionConfig()
        hb = HeartbeatPublisher(config, node_name="py-worker-01", interval=30)
        mock_channel = MagicMock()
        mock_conn = MagicMock()
        mock_conn.is_open = True
        mock_conn.channel.return_value = mock_channel
        hb._connection = mock_conn
        hb._channel = mock_channel
        return hb, mock_channel

    def test_publishes_to_node_exchange_with_status_key(self) -> None:
        hb, channel = self._make_publisher()
        hb._publish_once()
        call_kwargs = channel.basic_publish.call_args.kwargs
        assert call_kwargs["exchange"] == "node"
        assert call_kwargs["routing_key"] == "status"

    def test_message_has_heartbeat_type(self) -> None:
        hb, channel = self._make_publisher()
        hb._publish_once()
        props = channel.basic_publish.call_args.kwargs["properties"]
        assert props.type == "heartbeat"

    def test_message_has_5s_expiration(self) -> None:
        hb, channel = self._make_publisher()
        hb._publish_once()
        props = channel.basic_publish.call_args.kwargs["properties"]
        assert props.expiration == "5000"

    def test_message_is_non_persistent(self) -> None:
        hb, channel = self._make_publisher()
        hb._publish_once()
        props = channel.basic_publish.call_args.kwargs["properties"]
        assert props.delivery_mode == 1

    def test_creates_connection_when_none_exists(self) -> None:
        config = ConnectionConfig()
        hb = HeartbeatPublisher(config, node_name="py-worker-01")
        with patch("legion_sdk.heartbeat.create_connection") as mock_create:
            mock_conn = MagicMock()
            mock_channel = MagicMock()
            mock_conn.is_open = True
            mock_conn.channel.return_value = mock_channel
            mock_create.return_value = mock_conn
            hb._publish_once()
            mock_create.assert_called_once_with(config)
            mock_channel.exchange_declare.assert_called_once()
