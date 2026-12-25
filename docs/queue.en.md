---
description: "MessageBroker: publish and consume events on RabbitMQ, Kafka, NATS or Redis, the recipe for each subject and the metrics of the consumer."
---

# Message queues

`MessageBroker` publishes and consumes events on RabbitMQ, Kafka, NATS or
Redis. The consumer is a function with `@mq.on(channel)`; whoever publishes
calls `await mq.publish(channel, data)`. The first complete example is on the
[home page](index.md).

## Each subject in its own recipe

| To | Read |
| --- | --- |
| pick the transport, type the event, split the messages between replicas | [Broker and typed events](recipes/broker.md) |
| publish from a script or a task, without a lifespan | [Broker and typed events](recipes/broker.md#publishing-without-a-lifespan) |
| try again after a wait, keep what failed, limit the queue | [Retry and dead queue](recipes/topology.md) |
| skip a message that arrives twice, publish without losing one | [Repeated delivery](recipes/dedup.md) |
| stop the consumer without losing a message, tie the message to the request | [Production](recipes/production.md) |

## Measuring the consumer

`QueueMetrics` counts the messages and their time in Prometheus. It needs the
`prometheus` extra, and comes before connecting:

```python
import asyncio

from faststream.rabbit import RabbitBroker, TestRabbitBroker
from prometheus_client import CollectorRegistry

from tempest_workers.queue import MessageBroker, QueueMetrics

broker: RabbitBroker = RabbitBroker("amqp://guest:guest@localhost:5672/", logger=None)
mq: MessageBroker = MessageBroker(broker)
registry: CollectorRegistry = CollectorRegistry()
mq.enable_metrics(QueueMetrics(registry=registry, measure_lag=True))


@mq.on("orders.paid")
async def charge(event: dict[str, int]) -> None:
    """Handle one paid order."""


async def main() -> None:
    """Publish two events."""
    async with TestRabbitBroker(broker), mq.lifespan():
        await mq.publish("orders.paid", {"order_id": 7})
        await mq.publish("orders.paid", {"order_id": 8})


asyncio.run(main())
labels = {"channel": "orders.paid", "status": "ok"}
print(registry.get_sample_value("queue_messages_total", labels))  # 2.0
```

| Metric | What it tells |
| --- | --- |
| `queue_messages_total` | how many arrived, by channel and by `status` |
| `queue_message_duration_seconds` | how long the function took |
| `queue_message_lag_seconds` | from the `publish` to the start of the function, with `measure_lag=True` |

| `status` | When |
| --- | --- |
| `ok` | the function finished, or the copy arrived after everything was done |
| `error` | the function raised, running out of time included |
| `cancelled` | the worker shut down with the function halfway |
| `duplicate` | the copy waited for the first delivery and was skipped ([Repeated delivery](recipes/dedup.md)) |

`tests/queue/test_metrics_outcomes.py` measures the four. The time the copy
waited is not in the duration, as long as `enable_metrics` comes before
`deduplicate`.

The time of the `publish` travels in a header that `mq.publish` writes. A
message published by another library has no such header, and stays out of the
third metric (`tests/queue/test_lag_metrics.py`).

For Prometheus to read the three, open a port in the consumer's process, as in
the [Production](recipes/production.md#measuring-the-wait-and-the-delay)
recipe.

## Recap

- `MessageBroker.<transport>(url)`, `@mq.on(channel)`, `await mq.publish(channel, data)`.
- Each subject has a recipe; start with
  [Broker and typed events](recipes/broker.md).
- `mq.enable_metrics(QueueMetrics(...))` before connecting.
- [Full reference](reference/queue.md).
