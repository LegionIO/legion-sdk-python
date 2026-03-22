# legion-sdk-python: LegionIO Python SDK

**Parent**: `/Users/miverso2/rubymine/legion/CLAUDE.md`

## Purpose

Python reference SDK for the LegionIO polyglot agent runtime. Lets Python workers participate in a Legion cluster over AMQP 0.9.1 by implementing the wire protocol defined in `docs/protocol/LEGION_WIRE_PROTOCOL.md`.

**GitHub**: https://github.com/LegionIO/legion-sdk-python
**PyPI**: legion-sdk

## Key Files

| File | Purpose |
|------|---------|
| `src/legion_sdk/connection.py` | RabbitMQ connection (pika wrapper) |
| `src/legion_sdk/topology.py` | Exchange/queue/binding declaration |
| `src/legion_sdk/envelope.py` | Message envelope serialize/deserialize |
| `src/legion_sdk/worker.py` | Worker: subscribe, dispatch, ack/nack |
| `src/legion_sdk/publisher.py` | Publish results, status updates |
| `src/legion_sdk/heartbeat.py` | Background heartbeat thread |
| `src/legion_sdk/registration.py` | Optional extension registration |
| `src/legion_sdk/types.py` | TypedDict/dataclass definitions |

## Development

```bash
pip install -e ".[dev]"
pytest
ruff check .
mypy src/
```

## Wire Protocol Reference

All conventions come from `docs/protocol/LEGION_WIRE_PROTOCOL.md` v2.0.0. When this SDK and that document disagree, the document is canonical.
