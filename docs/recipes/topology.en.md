---
description: "On RabbitMQ: a dead queue per consumer, delayed retry done by the broker, replaying what died, and queue limits."
---

# Retry and dead queue

On RabbitMQ, the message of a function that raised is rejected and, with no
dead queue, it is gone: the function runs once and the queue is empty
(`test_a_failure_without_a_dead_letter_queue_is_gone`). This page adds one
thing at a time: a place for what failed, a notice, and another try later.

## A dead queue

```python
from pydantic import BaseModel

from tempest_workers.queue import ExchangeSpec, MessageBroker, QueueSpec


class OrderPaid(BaseModel):
    """A payment that landed."""

    order_id: int


EVENTS: ExchangeSpec = ExchangeSpec("orders")
BILLING: QueueSpec = QueueSpec.consumer(
    "billing",
    "orders.paid",
    exchange=EVENTS,
    dead_letter_exchange="orders.dead",
)
mq: MessageBroker = MessageBroker.rabbitmq("amqp://guest:guest@localhost:5672/")


@mq.on(BILLING)
async def charge(event: OrderPaid) -> None:
    """Handle one paid order."""


async def pay(order_id: int) -> None:
    """Publish the event to the exchange, for every consumer of it."""
    await mq.publish("orders.paid", OrderPaid(order_id=order_id), exchange=EVENTS)


assert BILLING.dead_letter is not None
print(BILLING.name)  # billing.orders.paid
print(BILLING.dead_letter.queue)  # billing.orders.paid.dlq
```

- `QueueSpec.consumer` gives `billing` a queue of its own, bound to the
  exchange `orders` by the key `orders.paid`. Another consumer, `"mail"`,
  would have its own queue and its own copy of the event.
- Whatever `charge` cannot handle goes to `billing.orders.paid.dlq`. The dead
  queue belongs to the consumer too: a failure of `billing` does not show up
  in the one of `mail`.
- On connecting, the worker declares the dead-letter exchange and the dead
  queue before it receives the first message.

`tests/queue/test_fanout_live.py` measures the three points on RabbitMQ 4.

## Telling someone

`mq.dead_letter(sink)`, called before connecting, hands the sink every message
that failed for good. On a queue like the one above the first failure is
already the last one, because nothing gives the message back to `charge`
(`TestRetryChainWithoutManualSteps`, in the same file).

The sink gets a `DeadLetter`: `task_name` is the queue, `task_id` is the
`message_id`, `exception` is the error and `kwargs["body"]` is the body. To
tell people, use the [alerting sink](../alerts.md).

## Trying again, after a wait

Trying again at once does not help when the database is restarting.
`retry_queues` describes three queues, and the broker does the waiting:

```python
from tempest_workers.queue import (
    ConsumerRetryPolicy,
    MessageBroker,
    RetryTopology,
    retry_queues,
)
from tempest_workers.tasks import DeadLetter

POLICY: ConsumerRetryPolicy = ConsumerRetryPolicy(max_attempts=3, delay_ms=30_000)
PAYMENTS: RetryTopology = retry_queues(
    "payments",
    POLICY,
    main_exchange="payments.main",
    retry_exchange="payments.retry",
    dead_exchange="payments.dead",
)


async def report(letter: DeadLetter) -> None:
    """Say what failed for good."""
    print(letter.task_name, letter.task_id, letter.exception)


mq: MessageBroker = MessageBroker.rabbitmq("amqp://guest:guest@localhost:5672/")
mq.dead_letter(report, max_attempts=POLICY.max_attempts)


@mq.on(PAYMENTS)
async def settle(event: dict[str, int]) -> None:
    """Settle one payment."""


print(PAYMENTS.main.name)  # payments
print(PAYMENTS.retry.name)  # payments.retry
print(PAYMENTS.dead.name)  # payments.dead
```

```text
payments ── failed ──> payments.retry ── 30 s ──> payments
    └──── failed for the third time ────> payments.dead
```

- A message that fails spends 30 seconds in `payments.retry` and comes back.
  The worker stays free, and restarting it does not reset the count.
- `max_attempts` counts failures, the first one included. On the third the
  message goes to `payments.dead` and `report` is called once. A delivery the
  process died in does not count.
- Subscribe to the topology, `@mq.on(PAYMENTS)`, and not to `PAYMENTS.main`:
  that is how the worker knows where the dead queue is.

Publish with `await mq.publish("payments", data)`. The worker declares the
three queues on connecting; a process that only publishes calls
`await mq.declare_retry_topology(PAYMENTS)` first.

!!! warning "`dead_letter` is what ends the chain"
    RabbitMQ counts the failures, but does not stop on its own. Without
    `mq.dead_letter(...)` a message that never succeeds comes back forever,
    and the `max_attempts` that counts is the one passed there. That is why
    the example uses `POLICY` in both places.

If somebody deletes `payments.dead`, nothing is lost: the message stays in the
chain, the log shows an error with the name of the queue, and `report` is
called on every attempt. Restarting the worker creates the queue again
(`test_a_message_the_dead_queue_did_not_take_stays_in_the_chain`).

`tests/queue/test_fanout_live.py` and `test_rabbit_limits_live.py` measure the
chain with `dead_letter`, without it, and with the worker restarted or dead.

## Sending back what died

After fixing the function, send the messages back:

```python
from tempest_workers.queue import ExchangeSpec, MessageBroker, QueueSpec

BILLING: QueueSpec = QueueSpec.consumer(
    "billing",
    "orders.paid",
    exchange=ExchangeSpec("orders"),
    dead_letter_exchange="orders.dead",
)


async def replay(mq: MessageBroker) -> int:
    """Send up to a hundred dead messages back to the billing queue."""
    async with mq.lifespan():
        return await mq.replay_dead_letters(BILLING, limit=100)
```

They go back to the queue of the consumer that failed, and to no other, with
the count reset; the answer is how many went back (`TestReplay`, in
`test_fanout_live.py`). Pass `PAYMENTS` instead of `BILLING` to empty
`payments.dead`. If the connection drops halfway, a message may go back twice:
see [Repeated delivery](dedup.md).

## Queue limits

```python
from tempest_workers.queue import DeadLetterSpec, MessageBroker, QueueSpec

THUMBNAILS: QueueSpec = QueueSpec(
    "thumbnails",
    max_length=10_000,
    message_ttl_ms=600_000,
    max_priority=5,
    dead_letter=DeadLetterSpec(
        "thumbnails.dead",
        routing_key="thumbnails",
        queue="thumbnails.dlq",
    ),
)
mq: MessageBroker = MessageBroker.rabbitmq("amqp://guest:guest@localhost:5672/")


@mq.on(THUMBNAILS, prefetch=4)
async def render(event: dict[str, str]) -> None:
    """Render one thumbnail."""


async def ask(path: str, *, urgent: bool) -> None:
    """Ask for a thumbnail, ahead of the others when it is urgent."""
    await mq.publish(THUMBNAILS, {"path": path}, priority=5 if urgent else 0)
```

| Limit | What happens |
| --- | --- |
| `max_length=10_000` | full queue: the **oldest** message leaves for the dead queue |
| `message_ttl_ms=600_000` | whatever waits more than ten minutes leaves for the dead queue |
| `max_priority=5` | `priority=5` goes ahead of the messages that are waiting |
| `prefetch=4` | up to four `render` at a time in each replica |

Without `prefetch` there is no cap: with twelve messages in the queue, all
twelve ran at the same time. Without `dead_letter`, whatever leaves because of
a limit is gone. `tests/queue/test_rabbit_limits_live.py` measures the whole
table.

!!! note "An existing queue does not change its limits"
    A worker that starts with another value fails to connect, with
    `ChannelPreconditionFailed`. Give the queue another name, or drain and
    delete the old one.

## Outside RabbitMQ

The dead queue, the wait and the limits are RabbitMQ features. On the other
transports `@mq.on` refuses them instead of ignoring them:

```python
from tempest_workers.queue import MessageBroker, QueueSpec, UnsupportedTopologyError

mq: MessageBroker = MessageBroker.redis("redis://localhost:6379/0")


async def render(event: dict[str, str]) -> None:
    """Render one thumbnail."""


try:
    mq.on(QueueSpec("thumbnails", max_length=10_000))(render)
except UnsupportedTopologyError as error:
    print(type(error).__name__)  # UnsupportedTopologyError
```

`mq.dead_letter(sink)` works on all four. On Kafka, NATS and Redis nothing
counts the failures, and the sink is called on each one.

The exception, on RabbitMQ too, is `ack_policy=AckPolicy.NACK_ON_ERROR`: on
Kafka, JetStream and RabbitMQ the message comes back at once, until the function
succeeds, and the sink is not called (`tests/queue/test_dead_letter_live.py`,
`test_kafka_live.py`). A message that never succeeds goes round forever, without
a warning: prefer `retry_queues`.

## Recap

- `QueueSpec.consumer(...)` gives each consumer a queue and a dead queue.
- `mq.dead_letter(sink)` tells you; `retry_queues(...)` makes the broker wait
  and try again. Use both together.
- `mq.replay_dead_letters(...)` sends the messages back after the fix.
- A full queue loses the oldest message; `prefetch` is the cap on concurrent
  runs.
