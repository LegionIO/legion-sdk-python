# tests/test_worker.py
"""Tests for the Worker class."""

from __future__ import annotations

from unittest.mock import MagicMock

from legion_sdk.types import IncomingMessage
from legion_sdk.worker import Worker


class TestWorkerRegistration:
    def test_register_function_stores_handler(self) -> None:
        worker = Worker.__new__(Worker)
        worker._handlers = {}
        worker._lex_name = "weather"
        worker._runners = []
        worker.register("forecast", "get", lambda msg: {"temp": 72})
        assert "forecast.get" in worker._handlers

    def test_register_adds_runner_to_list(self) -> None:
        worker = Worker.__new__(Worker)
        worker._handlers = {}
        worker._lex_name = "weather"
        worker._runners = []
        worker.register("forecast", "get", lambda msg: None)
        worker.register("forecast", "list", lambda msg: None)
        worker.register("history", "query", lambda msg: None)
        assert "forecast" in worker._runners
        assert "history" in worker._runners

    def test_register_does_not_duplicate_runners(self) -> None:
        worker = Worker.__new__(Worker)
        worker._handlers = {}
        worker._lex_name = "weather"
        worker._runners = []
        worker.register("forecast", "get", lambda msg: None)
        worker.register("forecast", "list", lambda msg: None)
        assert worker._runners.count("forecast") == 1


class TestWorkerDispatch:
    def test_dispatches_to_registered_handler(self) -> None:
        worker = Worker.__new__(Worker)
        worker._handlers = {}
        worker._lex_name = "weather"
        worker._runners = []
        worker._channel = MagicMock()
        worker._publisher = MagicMock()

        results = []
        worker.register("forecast", "get", lambda msg: results.append(msg.body) or {"temp": 72})

        msg = IncomingMessage(
            headers=MagicMock(task_id=1),
            body={"city": "Minneapolis"},
            function="get",
            delivery_tag=10,
        )
        worker._dispatch("forecast", msg)

        assert len(results) == 1
        assert results[0]["city"] == "Minneapolis"

    def test_acks_on_success(self) -> None:
        worker = Worker.__new__(Worker)
        worker._handlers = {"forecast.get": lambda msg: {"ok": True}}
        worker._lex_name = "weather"
        worker._runners = []
        worker._channel = MagicMock()
        worker._publisher = MagicMock()

        msg = IncomingMessage(headers=MagicMock(task_id=2), body={}, function="get", delivery_tag=20)
        worker._dispatch("forecast", msg)
        worker._channel.basic_ack.assert_called_once_with(delivery_tag=20)

    def test_nacks_on_exception(self) -> None:
        def bad_handler(msg: IncomingMessage) -> dict:
            raise RuntimeError("boom")

        worker = Worker.__new__(Worker)
        worker._handlers = {"forecast.get": bad_handler}
        worker._lex_name = "weather"
        worker._runners = []
        worker._channel = MagicMock()
        worker._publisher = MagicMock()

        msg = IncomingMessage(headers=MagicMock(task_id=3), body={}, function="get", delivery_tag=30)
        worker._dispatch("forecast", msg)
        worker._channel.basic_nack.assert_called_once_with(delivery_tag=30, requeue=False)

    def test_publishes_completed_status_on_success(self) -> None:
        worker = Worker.__new__(Worker)
        worker._handlers = {"forecast.get": lambda msg: {"ok": True}}
        worker._lex_name = "weather"
        worker._runners = []
        worker._channel = MagicMock()
        worker._publisher = MagicMock()

        msg = IncomingMessage(headers=MagicMock(task_id=99), body={}, function="get", delivery_tag=40)
        worker._dispatch("forecast", msg)
        worker._publisher.publish_status.assert_called_once_with(task_id=99, status="task.completed")

    def test_publishes_exception_status_on_failure(self) -> None:
        def exploding_handler(msg):
            raise ValueError("bad")

        worker = Worker.__new__(Worker)
        worker._handlers = {"forecast.get": exploding_handler}
        worker._lex_name = "weather"
        worker._runners = []
        worker._channel = MagicMock()
        worker._publisher = MagicMock()

        msg = IncomingMessage(headers=MagicMock(task_id=100), body={}, function="get", delivery_tag=50)
        worker._dispatch("forecast", msg)
        worker._publisher.publish_status.assert_called_once_with(task_id=100, status="task.exception")

    def test_unknown_function_nacks(self) -> None:
        worker = Worker.__new__(Worker)
        worker._handlers = {}
        worker._lex_name = "weather"
        worker._runners = []
        worker._channel = MagicMock()
        worker._publisher = MagicMock()

        msg = IncomingMessage(headers=MagicMock(task_id=4), body={}, function="unknown_fn", delivery_tag=60)
        worker._dispatch("forecast", msg)
        worker._channel.basic_nack.assert_called_once_with(delivery_tag=60, requeue=False)
