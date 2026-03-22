# examples/data_science_agent/agent.py
"""Example: Python data-science agent participating in a Legion cluster.

This agent registers two functions:
  - analyze.summarize: Takes a list of numbers, returns statistical summary.
  - analyze.correlate: Takes two lists, returns Pearson correlation.

Run:
  pip install legion-sdk
  python agent.py

Requires RabbitMQ running locally (or set LEGION_RABBIT_HOST).
"""

from __future__ import annotations

import os
import statistics
from typing import Any

from legion_sdk import ConnectionConfig, IncomingMessage, Worker


def summarize(msg: IncomingMessage) -> dict[str, Any]:
    """Compute statistical summary of a numeric list."""
    values = msg.body.get("values", [])
    if not values:
        return {"error": "no values provided"}

    return {
        "count": len(values),
        "mean": statistics.mean(values),
        "median": statistics.median(values),
        "stdev": statistics.stdev(values) if len(values) > 1 else 0.0,
        "min": min(values),
        "max": max(values),
    }


def correlate(msg: IncomingMessage) -> dict[str, Any]:
    """Compute Pearson correlation between two numeric lists."""
    x = msg.body.get("x", [])
    y = msg.body.get("y", [])
    if len(x) != len(y) or len(x) < 2:
        return {"error": "x and y must be equal-length lists with at least 2 elements"}

    return {"correlation": statistics.correlation(x, y)}


def main() -> None:
    config = ConnectionConfig(
        host=os.environ.get("LEGION_RABBIT_HOST", "127.0.0.1"),
        port=int(os.environ.get("LEGION_RABBIT_PORT", "5672")),
        username=os.environ.get("LEGION_RABBIT_USER", "guest"),
        password=os.environ.get("LEGION_RABBIT_PASS", "guest"),
    )

    worker = Worker(lex_name="datascience", config=config, node_name="py-datascience-01")
    worker.register("analyze", "summarize", summarize)
    worker.register("analyze", "correlate", correlate)

    print("Data science agent starting...")
    print("  Exchange: datascience")
    print("  Queue: datascience.analyze")
    print("  Functions: summarize, correlate")
    print()
    print("Send a task from Ruby:")
    print('  Legion::Transport::Messages::Task.new(')
    print("    function: 'summarize',")
    print("    routing_key: 'datascience.analyze.summarize',")
    print("    values: [1, 2, 3, 4, 5]")
    print("  ).publish")
    print()

    worker.start()


if __name__ == "__main__":
    main()
