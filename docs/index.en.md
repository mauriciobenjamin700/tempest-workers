---
description: "Message queues (FastStream) and background tasks (TaskIQ) without a web framework, for FastAPI, Django or a script."
---

# tempest-workers

**Message queues and background tasks, without a web framework.**

A worker needs neither FastAPI nor SQLAlchemy. This package is `queue/` and the
core of `tasks/` from `tempest-fastapi-sdk`, with the same names, to install
only in the process that consumes.

```python
import asyncio

from faststream.rabbit import RabbitBroker, TestRabbitBroker

from tempest_workers.queue import MessageBroker

broker: RabbitBroker = RabbitBroker("amqp://guest:guest@localhost:5672/")
mq: MessageBroker = MessageBroker(broker)
received: list[dict[str, int]] = []


@mq.on("orders.paid")
async def charge(event: dict[str, int]) -> None:
    """Handle one paid order."""
    received.append(event)


async def main() -> None:
    """Publish one event against the in-memory test broker."""
    async with TestRabbitBroker(broker), mq.lifespan():
        await mq.publish("orders.paid", {"order_id": 7})


asyncio.run(main())
print(received)  # [{'order_id': 7}]
```

`TestRabbitBroker` comes from FastStream: the message goes through the real
consumer, with no RabbitMQ running.

## Three subpackages

| Subpackage | What it has |
| --- | --- |
| [`tempest_workers.queue`](queue.md) | events over RabbitMQ, Kafka, NATS and Redis: retry, dead letter, deduplication, tracing |
| [`tempest_workers.tasks`](tasks.md) | tasks and schedules over TaskIQ: retry, dead letter, scheduler lease, heartbeat, progress |
| [`tempest_workers.alerts`](alerts.md) | the dead-letter sink that alerts the admins |

`import tempest_workers` loads none of them.

## Where to go next

- An event another service listens to:
  [Broker and typed events](recipes/broker.md).
- Work that must not hold the response: [Background tasks](tasks.md), and
  [Periodic tasks](recipes/periodic.md) for what runs by itself.
- When something fails: [Retry and dead queue](recipes/topology.md) and
  [Repeated delivery](recipes/dedup.md) in the queues,
  [Task reliability](recipes/tasks-reliability.md) in the tasks.
- Before you ship the service: [Production](recipes/production.md).

## Recap

- An event several services consume: `queue`. This service's own work: `tasks`.
- Each transport is an extra: see [installation](installation.md).
