---
description: "How to install tempest-workers, which extra each transport needs, and how to check that no framework came along."
---

# Installation

```bash
uv add "tempest-workers[queue,tasks]"
```

Python 3.12 or newer. The base depends on `pydantic` and `tempest-common`; each
transport is an extra:

| Extra | Installs | For |
| --- | --- | --- |
| `queue` | `faststream[rabbit]` | `MessageBroker.rabbitmq` |
| `queue-kafka` | `faststream[kafka]`, `aiokafka` | `MessageBroker.kafka` |
| `queue-nats` | `faststream[nats]` | `MessageBroker.nats` |
| `queue-redis` | `faststream[redis]` | `MessageBroker.redis` |
| `tasks` | `taskiq`, `taskiq-aio-pika` | `TaskQueue.rabbitmq`, `TaskQueue.memory` |
| `tasks-redis` | `taskiq`, `taskiq-redis` | `TaskQueue.redis` |
| `redis` | `redis` | `RedisSchedulerLock.from_url` |
| `prometheus` | `prometheus-client` | `TaskMetrics`, `QueueMetrics` |
| `otel` | `opentelemetry-api` | trace context in the messages |
| `all` | everything above | |

Calling a constructor without its extra raises `ImportError` with the install
command.

## Checking it

```python
import sys

import tempest_workers.queue
import tempest_workers.tasks

print(sorted({"fastapi", "sqlalchemy", "faststream", "taskiq"} & set(sys.modules)))  # []
```

The subpackages import with no extra at all: the transport library is only
loaded when you call its constructor.

## Recap

- Install the extra of the transport you use, and only that one.
- No web framework comes along.
