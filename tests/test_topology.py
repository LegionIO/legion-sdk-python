# tests/test_topology.py
"""Tests for AMQP topology declaration."""

from __future__ import annotations

from unittest.mock import MagicMock

from legion_sdk.topology import declare_extension_topology


class TestDeclareExtensionTopology:
    def test_declares_exchange(self) -> None:
        channel = MagicMock()
        declare_extension_topology(channel, lex_name="weather", runners=["forecast"])
        channel.exchange_declare.assert_any_call(
            exchange="weather", exchange_type="topic", durable=True, auto_delete=False
        )

    def test_declares_dlx_exchange(self) -> None:
        channel = MagicMock()
        declare_extension_topology(channel, lex_name="weather", runners=["forecast"])
        channel.exchange_declare.assert_any_call(
            exchange="weather.dlx", exchange_type="fanout", durable=True, auto_delete=False
        )

    def test_declares_queue_per_runner(self) -> None:
        channel = MagicMock()
        declare_extension_topology(channel, lex_name="weather", runners=["forecast", "history"])
        queue_calls = list(channel.queue_declare.call_args_list)
        queue_names = [c.kwargs.get("queue") or c[1].get("queue") for c in queue_calls]
        assert "weather.forecast" in queue_names
        assert "weather.history" in queue_names

    def test_queue_has_quorum_type_and_dlx(self) -> None:
        channel = MagicMock()
        declare_extension_topology(channel, lex_name="weather", runners=["forecast"])
        channel.queue_declare.assert_called_once_with(
            queue="weather.forecast",
            durable=True,
            exclusive=False,
            auto_delete=False,
            arguments={"x-queue-type": "quorum", "x-dead-letter-exchange": "weather.dlx"},
        )

    def test_binds_queue_with_two_routing_keys(self) -> None:
        channel = MagicMock()
        declare_extension_topology(channel, lex_name="weather", runners=["forecast"])
        channel.queue_bind.assert_any_call(queue="weather.forecast", exchange="weather", routing_key="forecast")
        channel.queue_bind.assert_any_call(
            queue="weather.forecast", exchange="weather", routing_key="weather.forecast.#"
        )

    def test_multiple_runners_get_separate_queues(self) -> None:
        channel = MagicMock()
        declare_extension_topology(channel, lex_name="weather", runners=["forecast", "history", "alerts"])
        assert channel.queue_declare.call_count == 3
        assert channel.queue_bind.call_count == 6  # 2 bindings per runner
