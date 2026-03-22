# Legion SDK for Python

Python SDK for the [LegionIO](https://github.com/LegionIO) polyglot agent runtime. Build Python workers that participate in a Legion cluster over AMQP 0.9.1.

## Install

```bash
pip install legion-sdk
```

## Quick Start

```python
from legion_sdk import Worker, ConnectionConfig, IncomingMessage

def my_handler(msg: IncomingMessage) -> dict:
    city = msg.body.get("city", "Unknown")
    return {"forecast": f"Sunny in {city}", "temp_f": 72}

worker = Worker(lex_name="weather", node_name="py-weather-01")
worker.register("forecast", "get", my_handler)
worker.start()
```

This creates:
- Exchange: `weather` (topic, durable)
- Queue: `weather.forecast` (quorum, with DLX)
- Consumes messages, dispatches to `my_handler`, acks/nacks, reports status

## Trigger from Ruby

```ruby
Legion::Transport::Messages::Task.new(
  function: 'get',
  routing_key: 'weather.forecast.get',
  city: 'Minneapolis'
).publish
```

## Trigger from CLI

```bash
legion trigger queue --exchange weather --routing-key weather.forecast.get --args '{"city":"Minneapolis"}'
```

## API

### Worker

```python
Worker(lex_name, config=None, node_name="python-worker", prefetch=2)
worker.register(runner, function, handler)
worker.start()
```

### Publisher

```python
from legion_sdk import Publisher
pub = Publisher(channel)
pub.publish_status(task_id=123, status="task.completed")
pub.publish_task(exchange="http", routing_key="http.http.get", function="get", args={"url": "..."})
```

### ConnectionConfig

```python
ConnectionConfig(host="127.0.0.1", port=5672, username="guest", password="guest", vhost="/")
```

## Wire Protocol

This SDK implements the [Legion Wire Protocol v2.0.0](https://github.com/LegionIO/docs/blob/main/protocol/LEGION_WIRE_PROTOCOL.md). When this SDK and that document disagree, the document is canonical.

## Requirements

- Python >= 3.10
- RabbitMQ (AMQP 0.9.1)
- pika >= 1.3

## License

Apache-2.0
