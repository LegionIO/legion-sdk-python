# tests/test_public_api.py
"""Tests that the public API surface is importable."""

from __future__ import annotations


class TestPublicImports:
    def test_import_worker(self) -> None:
        from legion_sdk import Worker

        assert Worker is not None

    def test_import_publisher(self) -> None:
        from legion_sdk import Publisher

        assert Publisher is not None

    def test_import_connection_config(self) -> None:
        from legion_sdk import ConnectionConfig

        assert ConnectionConfig is not None

    def test_import_incoming_message(self) -> None:
        from legion_sdk import IncomingMessage

        assert IncomingMessage is not None

    def test_import_version(self) -> None:
        from legion_sdk import __version__

        assert __version__ == "0.1.0"
