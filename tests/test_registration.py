# tests/test_registration.py
"""Tests for optional extension registration."""

from __future__ import annotations

import json
from unittest.mock import MagicMock

from legion_sdk.registration import publish_registration


class TestPublishRegistration:
    def test_publishes_to_extensions_exchange(self) -> None:
        channel = MagicMock()
        publish_registration(
            channel,
            lex_name="weather",
            runner_name="forecast",
            functions={"get": {"args": [["keyreq", "city"]]}},
        )
        call_kwargs = channel.basic_publish.call_args.kwargs
        assert call_kwargs["exchange"] == "extensions"
        assert call_kwargs["routing_key"] == "extension_manager.register.save"

    def test_body_matches_wire_protocol_format(self) -> None:
        channel = MagicMock()
        publish_registration(
            channel,
            lex_name="weather",
            runner_name="forecast",
            functions={"get": {"args": [["keyreq", "city"], ["key", "units"]]}},
        )
        body = json.loads(channel.basic_publish.call_args.kwargs["body"])
        assert body["function"] == "save"
        assert body["extension_namespace"] == "weather"
        assert body["runner_namespace"] == "weather.forecast"
        opts = body["opts"]["weather"]
        assert opts["extension_name"] == "weather"
        assert opts["runner_name"] == "forecast"
        assert opts["class_methods"]["get"]["args"] == [["keyreq", "city"], ["key", "units"]]

    def test_handles_multiple_functions(self) -> None:
        channel = MagicMock()
        publish_registration(
            channel,
            lex_name="weather",
            runner_name="forecast",
            functions={
                "get": {"args": [["keyreq", "city"]]},
                "list": {"args": []},
            },
        )
        body = json.loads(channel.basic_publish.call_args.kwargs["body"])
        methods = body["opts"]["weather"]["class_methods"]
        assert "get" in methods
        assert "list" in methods
