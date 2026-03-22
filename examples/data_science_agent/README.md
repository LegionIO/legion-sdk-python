# Data Science Agent Example

A Python agent that provides statistical analysis functions to a Legion cluster.

## Functions

| Function | Args | Description |
|----------|------|-------------|
| `summarize` | `values: list[float]` | Returns count, mean, median, stdev, min, max |
| `correlate` | `x: list[float], y: list[float]` | Returns Pearson correlation coefficient |

## Run

```bash
pip install legion-sdk
python agent.py
```

## AMQP Topology

- **Exchange**: `datascience` (topic, durable)
- **Queue**: `datascience.analyze` (quorum, DLX: `datascience.dlx`)
- **Bindings**: `analyze`, `datascience.analyze.#`

## Trigger from Ruby

```ruby
Legion::Transport::Messages::Task.new(
  function: 'summarize',
  routing_key: 'datascience.analyze.summarize',
  values: [10, 20, 30, 40, 50]
).publish
```

## Trigger from CLI

```bash
legion trigger queue \
  --exchange datascience \
  --routing-key datascience.analyze.summarize \
  --args '{"values": [10, 20, 30, 40, 50]}'
```

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `LEGION_RABBIT_HOST` | `127.0.0.1` | RabbitMQ host |
| `LEGION_RABBIT_PORT` | `5672` | RabbitMQ port |
| `LEGION_RABBIT_USER` | `guest` | RabbitMQ username |
| `LEGION_RABBIT_PASS` | `guest` | RabbitMQ password |
