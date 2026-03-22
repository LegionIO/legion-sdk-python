# tests/test_publisher.py
"""Tests for message publishing."""

from __future__ import annotations

import json
from unittest.mock import MagicMock

from legion_sdk.publisher import Publisher


class TestPublishStatusUpdate:
    def test_publishes_to_task_exchange(self) -> None:
        channel = MagicMock()
        pub = Publisher(channel)
        pub.publish_status(task_id=123, status="task.completed")
        channel.basic_publish.assert_called_once()
        call_kwargs = channel.basic_publish.call_args
        assert call_kwargs.kwargs["exchange"] == "task"
        assert call_kwargs.kwargs["routing_key"] == "task.update"

    def test_body_contains_task_id_and_status(self) -> None:
        channel = MagicMock()
        pub = Publisher(channel)
        pub.publish_status(task_id=456, status="task.exception")
        body_bytes = channel.basic_publish.call_args.kwargs["body"]
        body = json.loads(body_bytes)
        assert body["task_id"] == 456
        assert body["status"] == "task.exception"

    def test_rejects_invalid_status(self) -> None:
        channel = MagicMock()
        pub = Publisher(channel)
        import pytest

        with pytest.raises(ValueError, match="Invalid status"):
            pub.publish_status(task_id=1, status="bogus.status")


class TestPublishSubtaskCheck:
    def test_publishes_to_task_subtask_check(self) -> None:
        channel = MagicMock()
        pub = Publisher(channel)
        pub.publish_subtask_check(
            task_id=100, runner_class="Weather::Forecast", function="get", result={"temp": 72}
        )
        call_kwargs = channel.basic_publish.call_args.kwargs
        assert call_kwargs["exchange"] == "task"
        assert call_kwargs["routing_key"] == "task.subtask.check"

    def test_body_contains_result_and_metadata(self) -> None:
        channel = MagicMock()
        pub = Publisher(channel)
        pub.publish_subtask_check(
            task_id=200, runner_class="Weather::Forecast", function="get", result={"temp": 72}, parent_id=199
        )
        body = json.loads(channel.basic_publish.call_args.kwargs["body"])
        assert body["task_id"] == 200
        assert body["runner_class"] == "Weather::Forecast"
        assert body["function"] == "get"
        assert body["result"] == {"temp": 72}
        assert body["parent_id"] == 199


class TestPublishTask:
    def test_publishes_to_lex_exchange(self) -> None:
        channel = MagicMock()
        pub = Publisher(channel)
        pub.publish_task(exchange="http", routing_key="http.http.get", function="get", args={"url": "https://x.com"})
        call_kwargs = channel.basic_publish.call_args.kwargs
        assert call_kwargs["exchange"] == "http"
        assert call_kwargs["routing_key"] == "http.http.get"

    def test_body_contains_function_and_args(self) -> None:
        channel = MagicMock()
        pub = Publisher(channel)
        pub.publish_task(exchange="http", routing_key="http.http.get", function="get", args={"url": "https://x.com"})
        body = json.loads(channel.basic_publish.call_args.kwargs["body"])
        assert body["function"] == "get"
        assert body["url"] == "https://x.com"
