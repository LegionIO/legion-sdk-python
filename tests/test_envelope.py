# tests/test_envelope.py
"""Tests for message envelope serialization and deserialization."""

from __future__ import annotations

import json
from unittest.mock import MagicMock

import pytest

from legion_sdk.envelope import build_properties, deserialize_message, serialize_body


class TestDeserializeMessage:
    def test_parses_json_body(self) -> None:
        body = json.dumps({"function": "get", "url": "https://example.com"}).encode()
        properties = MagicMock()
        properties.content_type = "application/json"
        properties.content_encoding = "identity"
        properties.headers = {"task_id": 42, "function": "get"}

        msg = deserialize_message(body, properties, delivery_tag=1)
        assert msg.body["url"] == "https://example.com"
        assert msg.function == "get"
        assert msg.headers.task_id == 42
        assert msg.delivery_tag == 1

    def test_wraps_non_json_in_value_key(self) -> None:
        body = b"raw payload data"
        properties = MagicMock()
        properties.content_type = "text/plain"
        properties.content_encoding = "identity"
        properties.headers = {"function": "ingest"}

        msg = deserialize_message(body, properties, delivery_tag=2)
        assert msg.body == {"value": "raw payload data"}

    def test_merges_headers_into_body(self) -> None:
        body = json.dumps({"url": "https://example.com"}).encode()
        properties = MagicMock()
        properties.content_type = "application/json"
        properties.content_encoding = "identity"
        properties.headers = {"task_id": 100, "parent_id": 50, "function": "fetch", "debug": True}

        msg = deserialize_message(body, properties, delivery_tag=3)
        assert msg.headers.task_id == 100
        assert msg.headers.parent_id == 50
        assert msg.headers.debug is True

    def test_function_from_body_when_not_in_headers(self) -> None:
        body = json.dumps({"function": "process", "data": [1, 2, 3]}).encode()
        properties = MagicMock()
        properties.content_type = "application/json"
        properties.content_encoding = "identity"
        properties.headers = {"task_id": 10}

        msg = deserialize_message(body, properties, delivery_tag=4)
        assert msg.function == "process"

    def test_handles_none_headers(self) -> None:
        body = json.dumps({"function": "ping"}).encode()
        properties = MagicMock()
        properties.content_type = "application/json"
        properties.content_encoding = "identity"
        properties.headers = None

        msg = deserialize_message(body, properties, delivery_tag=5)
        assert msg.function == "ping"
        assert msg.headers.task_id is None

    def test_raises_on_encrypted_content(self) -> None:
        body = b"encrypted-stuff"
        properties = MagicMock()
        properties.content_type = "application/json"
        properties.content_encoding = "encrypted/cs"
        properties.headers = {}

        with pytest.raises(NotImplementedError, match="encrypted"):
            deserialize_message(body, properties, delivery_tag=6)


class TestSerializeBody:
    def test_serializes_dict_to_json_bytes(self) -> None:
        result = serialize_body({"status": "ok", "count": 42})
        parsed = json.loads(result)
        assert parsed["status"] == "ok"
        assert parsed["count"] == 42

    def test_returns_bytes(self) -> None:
        result = serialize_body({"key": "value"})
        assert isinstance(result, bytes)


class TestBuildProperties:
    def test_sets_content_type_and_app_id(self) -> None:
        props = build_properties(routing_key="weather.forecast.get")
        assert props.content_type == "application/json"
        assert props.app_id == "legion"

    def test_sets_task_type(self) -> None:
        props = build_properties(routing_key="test.route")
        assert props.type == "task"

    def test_sets_persistent_delivery(self) -> None:
        props = build_properties(routing_key="test.route")
        assert props.delivery_mode == 2  # persistent

    def test_includes_headers_when_provided(self) -> None:
        props = build_properties(
            routing_key="test.route", headers={"task_id": 99, "function": "check"}
        )
        assert props.headers["task_id"] == 99
        assert props.headers["function"] == "check"

    def test_sets_timestamp(self) -> None:
        props = build_properties(routing_key="test.route")
        assert props.timestamp is not None
        assert props.timestamp > 0
