---
description: "Why the same message arrives twice, how the consumer skips the copy with MemoryDedupStore or RedisDedupStore, and how to publish again without duplicating."
---

# Repeated delivery

The same message may arrive twice: when the publisher got no answer and published
it again, and, on RabbitMQ, when the worker dies before acknowledging it.
`mq.deduplicate` makes the consumer skip the copy:

```python
import asyncio

from faststream.rabbit import RabbitBroker, TestRabbitBroker

from tempest_workers.queue import MemoryDedupStore, MessageBroker

broker: RabbitBroker = RabbitBroker("amqp://guest:guest@localhost:5672/", logger=None)
mq: MessageBroker = MessageBroker(broker)
mq.deduplicate(MemoryDedupStore())
charged: list[int] = []


@mq.on("orders.paid")
async def charge(event: dict[str, int]) -> None:
    """Charge one order."""
    charged.append(event["order_id"])


async def main() -> None:
    """Deliver one message twice, and then another one."""
    async with TestRabbitBroker(broker), mq.lifespan():
        await mq.publish("orders.paid", {"order_id": 7}, message_id="paid-7")
        await mq.publish("orders.paid", {"order_id": 7}, message_id="paid-7")
        await mq.publish("orders.paid", {"order_id": 8}, message_id="paid-8")
    print(charged)  # [7, 8]


asyncio.run(main())
```

What happened:

- The first two messages have the same `message_id`. `charge` ran for the
  first, and the second was acknowledged without running.
- `paid-8` is another id, so it ran.
- Only what finished well is skipped. If `charge` raises, the next delivery
  runs.

`tests/queue/test_dedup.py` measures the three sentences, and also that all
four transports carry the `message_id` to the consumer.

!!! warning "Without a `message_id`, two publishes are two messages"
    `mq.publish` creates a new id on every call. To publish the same event
    again, repeat the id: use something that comes from the event, such as
    `f"paid-{order_id}"`.

!!! warning "Not every queue gives back the message of a dead worker"
    RabbitMQ delivers **at least once**. On Kafka the message is lost, because
    the position is saved every five seconds, whether the function finished or
    not. To get it back, use `ack_policy=AckPolicy.ACK` and a `group_id`. On NATS
    and Redis, without a stream, there is no acknowledgement, and the message is
    lost (`tests/queue/test_killed_worker_live.py`).

## More than one replica

`MemoryDedupStore` lives in the process: the second replica does not see what
the first one did. With more than one replica, keep it in Redis:

```python
from redis.asyncio import Redis

from tempest_workers.queue import MessageBroker, RedisDedupStore

store: RedisDedupStore = RedisDedupStore(Redis.from_url("redis://localhost:6379/1"))
mq: MessageBroker = MessageBroker.rabbitmq("amqp://guest:guest@localhost:5672/")
mq.deduplicate(store, ttl_seconds=86_400, claim_ttl_seconds=60)


@mq.on("orders.paid")
async def charge(event: dict[str, int]) -> None:
    """Charge one order."""
```

While the function runs, the message is marked in Redis. The copy finds the
mark, and what it does depends on the first delivery:

| The first delivery | The copy |
| --- | --- |
| finished well in the last 24 hours (`ttl_seconds`) | is acknowledged without running |
| failed | runs |
| is still running | waits: it is skipped if the first one finishes well, and runs if it fails |
| died with its worker | runs when the mark expires, up to 60 seconds later (`claim_ttl_seconds`) |

`tests/queue/test_dedup_claims.py` measures each row.
`tests/queue/test_dedup_live.py` repeats the wait and the worker's death on
RabbitMQ 4 with Redis 7.

The function may take longer than `claim_ttl_seconds`: the worker renews the
mark while it runs (`test_a_handler_may_outlast_the_claim_ttl`). A smaller
value only makes the next worker take over sooner what a dead one left.

Two limits:

- **A copy that waits takes a place in the `prefetch`.** With `prefetch=2`, one
  slow message and its copy stop the queue until the first one finishes
  (`test_a_waiting_copy_takes_a_place_in_the_prefetch`). Leave some room.
- **Synchronous code that blocks the worker stops the renewals.** If the function
  goes past `claim_ttl_seconds` without giving control back to the event loop,
  the copy runs at the same time (`test_a_blocked_event_loop_loses_the_claim`).
  Use `asyncio.to_thread` for heavy work, or a bigger value.

**If Redis goes down**, no message is lost. One that arrives waits,
unacknowledged, and runs when Redis is back. One that has already run is
acknowledged, with a warning in the log saying that the mark was not written
(`tests/queue/test_dedup_store_down.py`). `tests/queue/test_dedup_live.py` stops
Redis in the middle of 200 messages, and all 200 run.

Each consumer has its own mark. If `billing` and `mail` subscribe to the same
event, both run (`tests/queue/test_dedup_scope.py`).

## The effect can still repeat

The "finished well" is written after the function ends. If the process dies
between the charge and that write, the message runs again, and so does the
charge (`test_a_message_outlives_the_worker_that_was_running_it`). What solves
this is the effect, when repeating it changes nothing:

```python
import sqlite3

db: sqlite3.Connection = sqlite3.connect(":memory:")
db.execute("CREATE TABLE charges (order_id INTEGER PRIMARY KEY, amount_cents INTEGER)")


def charge(order_id: int, amount_cents: int) -> bool:
    """Write the charge once, and say whether this call wrote it."""
    with db:
        written = db.execute(
            "INSERT INTO charges VALUES (?, ?) ON CONFLICT DO NOTHING",
            (order_id, amount_cents),
        )
    return written.rowcount == 1


print(charge(7, 990), charge(7, 990))  # True False
```

The primary key is the order, and the second write does nothing. If the effect
is a call to another system, send the same id as an idempotency key, if it
takes one.

`deduplicate` saves work; the key is what guarantees the result.

## Publishing without losing or duplicating

On RabbitMQ, four things on the publisher's side:

```python
import asyncio

from faststream.rabbit import Channel

from tempest_workers.queue import MessageBroker

mq: MessageBroker = MessageBroker.rabbitmq(
    "amqp://guest:guest@localhost:5672/",
    default_channel=Channel(on_return_raises=True),
)


async def pay(order_id: int) -> None:
    """Publish one event, and raise unless RabbitMQ has it in a queue."""
    async with asyncio.timeout(10):
        await mq.publish(
            "orders.paid",
            {"order_id": order_id},
            message_id=f"paid-{order_id}",
            persist=True,
        )
```

| Without | What happens |
| --- | --- |
| a `message_id` of your own | the second try is another message |
| `persist=True` | RabbitMQ restarts and the message is gone, even in a durable queue |
| `on_return_raises=True` | publishing where there is no queue is not an error, and the message is gone |
| `asyncio.timeout(10)` | with the broker frozen, `publish` does not return |

`tests/queue/test_rabbit_limits_live.py` measures the last three on RabbitMQ 4.
In a `QueueTypeEnum.QUORUM` queue the message survives the restart without
`persist=True`.

!!! note "The deadline passed: did the message arrive?"
    There is no way to know. In the test, `publish` timed out and the message
    was in the queue when the broker came back. Publish again with the same
    `message_id`: if the first one arrived, the consumer skips the second.

When the event may only go out if a database row was written, write both in
the same transaction and publish afterwards. That pattern is the outbox, and
it lives in `tempest-fastapi-sdk`: see
[Transport from settings and the outbox](https://mauriciobenjamin700.github.io/tempest-fastapi-sdk/en/recipes/queue-tasks/from-settings/).

## Recap

- The queue repeats; `mq.deduplicate(store)` skips what already finished well.
- `MemoryDedupStore` for one process, `RedisDedupStore` for replicas.
- Whoever publishes again repeats the `message_id`.
- The effect needs a key of its own: the copy can still run if the process
  dies at the wrong moment.
