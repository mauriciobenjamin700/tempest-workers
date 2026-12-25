---
description: "One MessageBroker per transport (RabbitMQ, Kafka, NATS, Redis), events typed with Pydantic, and who gets each message."
---

# Broker and typed events

`MessageBroker` ties a function to a channel. Annotate the event with a
Pydantic model and the function gets the model, ready to use:

```python
import asyncio

from faststream.rabbit import RabbitBroker, TestRabbitBroker
from pydantic import BaseModel, ValidationError

from tempest_workers.queue import MessageBroker


class OrderPaid(BaseModel):
    """What the orders service says when a payment lands."""

    order_id: int
    amount_cents: int


broker: RabbitBroker = RabbitBroker("amqp://guest:guest@localhost:5672/", logger=None)
mq: MessageBroker = MessageBroker(broker)


@mq.on("orders.paid")
async def charge(event: OrderPaid) -> None:
    """Handle one paid order."""
    print(event.order_id + 1, event.amount_cents)  # 8 990


async def main() -> None:
    """Publish one good event and one that does not fit the type."""
    async with TestRabbitBroker(broker), mq.lifespan():
        await mq.publish("orders.paid", OrderPaid(order_id=7, amount_cents=990))
        try:
            await mq.publish("orders.paid", {"order_id": "seven"})
        except ValidationError as error:
            print(error.error_count(), "errors")  # 2 errors


asyncio.run(main())
```

What happened:

- `@mq.on("orders.paid")` subscribed to the queue `orders.paid`.
- `mq.lifespan()` connected on the way into the block and disconnected on the
  way out. Publishing before connecting raises `RuntimeError`
  (`tests/queue/test_broker.py`).
- The first event arrived as an `OrderPaid`. The second one does not fit the
  type, and `charge` never ran.

`TestRabbitBroker` is FastStream's test double: it consumes in this process,
and the consumer's error comes out of `publish`. The process against a running
broker is in [Production](production.md).

!!! warning "On a real broker the publisher does not hear about it"
    RabbitMQ confirms the malformed event like any other. The message is
    refused at the consumer and goes to the dead queue, if the queue has one;
    if not, it is gone. The test
    `test_a_malformed_message_is_dead_lettered_unseen` measures this on
    RabbitMQ 4. The dead queue is in
    [Retry and dead queue](topology.md).

## One broker per transport

In production, use the transport's constructor. The consumer and `publish` do
not change, and building does not connect:

```python
from tempest_workers.queue import MessageBroker


async def charge(event: dict[str, int]) -> None:
    """Handle one paid order."""


brokers: list[MessageBroker] = [
    MessageBroker.rabbitmq("amqp://guest:guest@localhost:5672/"),
    MessageBroker.kafka("localhost:9092"),
    MessageBroker.nats("nats://localhost:4222"),
    MessageBroker.redis("redis://localhost:6379/0"),
]
for mq in brokers:
    mq.on("orders.paid")(charge)
print([mq.transport.value for mq in brokers])  # ['rabbitmq', 'kafka', 'nats', 'redis']
```

The code is the same; **the delivery is not**. That part belongs to the
server, and the package does not hide it:

| | RabbitMQ | Kafka | NATS | Redis |
| --- | --- | --- | --- | --- |
| Extra | `queue` | `queue-kafka` | `queue-nats` | `queue-redis` |
| The channel is a | queue | topic | subject | pub/sub channel |
| Two replicas of the service | share the queue | each gets everything | each gets everything | each gets everything |
| To share the work | nothing | `group_id="billing"` | `queue="billing"` | use [tasks](../tasks.md) |
| Published with nobody listening | waits, if the queue exists | stays in the topic | gone | gone |

The options in the "to share the work" row go in `@mq.on`. The table was
measured on RabbitMQ 4, Kafka 3.9, NATS 2 and Redis 7, by
`tests/queue/test_transport_delivery_live.py`.

!!! tip "A service with more than one replica"
    Without a group, two replicas charge the same order twice. On Kafka and
    NATS, give a group to every consumer whose effect must not repeat.

## Kafka: key and group

On Kafka, `key=` decides the order and `group_id=` decides who shares:

```python
from pydantic import BaseModel

from tempest_workers.queue import MessageBroker, OffsetResetEnum


class OrderPaid(BaseModel):
    """What the orders service says when a payment lands."""

    order_id: int


mq: MessageBroker = MessageBroker.kafka("localhost:9092")


@mq.on("orders.paid", group_id="billing", auto_offset_reset=OffsetResetEnum.EARLIEST)
async def charge(event: OrderPaid) -> None:
    """Handle one paid order."""


async def pay(order_id: int, customer: int) -> None:
    """Publish one event under the customer's key."""
    await mq.publish("orders.paid", OrderPaid(order_id=order_id), key=str(customer))
```

- Same `key`, same partition, read in the order it was published.
- A group splits the records among its replicas; another group gets a copy of
  its own.
- `auto_offset_reset` only matters to a group that never read the topic:
  `EARLIEST` starts from the beginning, and the default starts from whatever
  is published next.

`tests/queue/test_kafka_live.py` and `test_transport_delivery_live.py` measure
the three sentences. Outside Kafka, `key`, `group_id` and `auto_offset_reset`
raise `UnsupportedTopologyError` (`tests/queue/test_kafka.py`).

## From settings

`kafka_from_settings` and `TaskQueue.from_settings` read the fields of the
service's configuration object. Any object that has them will do:

```python
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from tempest_workers.queue import MessageBroker
from tempest_workers.tasks import TaskQueue


@dataclass(frozen=True)
class Settings:
    """What this service reads from its environment."""

    KAFKA_BOOTSTRAP_SERVERS: Sequence[str] = ("kafka-1:9092", "kafka-2:9092")
    TASKIQ_BROKER_URL: str = "redis://localhost:6379/0"
    TASKIQ_RESULT_BACKEND_URL: str | None = None
    TASKIQ_STORE_RESULTS: bool = True
    TASKIQ_RESULT_TTL_SECONDS: int = 3600

    def kafka_kwargs(self) -> Mapping[str, object]:
        """Return the other options of the Kafka broker."""
        return {"client_id": "billing"}


settings: Settings = Settings()
mq: MessageBroker = MessageBroker.kafka_from_settings(settings)
tq: TaskQueue = TaskQueue.from_settings(settings)
print(mq.transport.value)  # kafka
print(type(tq.broker).__name__)  # RedisStreamBroker
```

For RabbitMQ, NATS and Redis the URL is enough:
`MessageBroker.rabbitmq(settings.RABBITMQ_URL)`.

`TaskQueue.from_settings` picks the broker from the scheme of
`TASKIQ_BROKER_URL` (`tests/tasks/test_queue_from_settings.py`):

| `TASKIQ_BROKER_URL` | Broker | Task results |
| --- | --- | --- |
| empty | in memory, with a warning in the log | in memory |
| `redis://`, `rediss://`, `unix://` | Redis Streams | in the same Redis |
| `amqp://`, `amqps://` | RabbitMQ | only with `TASKIQ_RESULT_BACKEND_URL` |
| anything else | `ValueError` | — |

The ready-made settings classes stayed in `tempest-fastapi-sdk`: see
[Transport from settings and the outbox](https://mauriciobenjamin700.github.io/tempest-fastapi-sdk/en/recipes/queue-tasks/from-settings/).

## Publishing with a type

`mq.publish` takes any body. A subclass of `Publisher` ties the channel to the
model:

```python
from pydantic import BaseModel

from tempest_workers.queue import MessageBroker, Publisher


class OrderPaid(BaseModel):
    """What the orders service says when a payment lands."""

    order_id: int


class OrdersPaid(Publisher[OrderPaid]):
    """Publishes to ``orders.paid``, and nothing else."""

    channel = "orders.paid"
    schema = OrderPaid


mq: MessageBroker = MessageBroker.rabbitmq("amqp://guest:guest@localhost:5672/")
paid: OrdersPaid = mq.publisher_for(OrdersPaid)


async def pay(order_id: int) -> None:
    """Publish one event through the class."""
    await paid.publish(OrderPaid(order_id=order_id))
```

`paid.publish(...)` with another model is an error in the type checker and a
`TypeError` at run time, before anything leaves the process
(`tests/queue/test_publisher.py`).

## Publishing without a lifespan

A script or a task has nowhere to call `connect()`. With `auto_connect=True`,
the first `publish` connects:

```python
import asyncio

from tempest_workers.queue import MessageBroker

mq: MessageBroker = MessageBroker.rabbitmq(
    "amqp://guest:guest@localhost:5672/", auto_connect=True
)


async def notify(order_id: int) -> None:
    """Publish from a script, with no lifespan around it."""
    await mq.publish("orders.paid", {"order_id": order_id})


def run() -> None:
    """Publish in two event loops, one after the other."""
    asyncio.run(notify(7))
    asyncio.run(notify(8))
    asyncio.run(mq.reset())
```

- Many `publish` calls at once open a single connection.
- Each `asyncio.run` is a new event loop, and the connection of the previous one
  is of no use any more. `publish` notices, lets the old one go and opens
  another.
- `reset()` forgets the current connection, even one that will not close. It
  works with and without `auto_connect`, and does not raise what the old
  connection raises. While that connection's loop still runs, it waits up to
  `timeout` seconds (5) before abandoning it.

`tests/queue/test_auto_connect_live.py` measures the three: two `asyncio.run` in
a row on RabbitMQ, Redis, Kafka and NATS, and the connections the server counts
on RabbitMQ and Redis. `AsyncQueueManager` has the same `auto_connect` and
`reset()`.

!!! tip "Closing at the end of each run"
    An `asyncio.run` that ends with the RabbitMQ connection open leaves lines
    such as `Task was destroyed but it is pending!` in the log, with or without
    `auto_connect`. The message is already out. To not see them, end each run
    with `await mq.disconnect()`; the next `publish` connects again.

!!! warning "Connecting also consumes"
    `auto_connect` is the whole `connect()`: if this process registered
    functions with `@mq.on`, they start receiving messages. In a process that
    only publishes, do not import the consumers.

!!! note "One connection at a time"
    The broker keeps a single connection. Two threads that publish all the time,
    each on its own event loop, would take it from each other: give each one a
    `MessageBroker`. A loop that stopped without `close()` holds the old
    connection until it is closed.

## Recap

- `@mq.on(channel)` with the event annotated; `mq.lifespan()` around the
  process.
- A malformed event never reaches the function, and the publisher gets no
  error.
- Changing the transport changes only the constructor, but it changes who gets
  the message: check the table before starting a second replica.
- `kafka_from_settings` and `TaskQueue.from_settings` read the configuration;
  `Publisher` ties a channel to a model.
- `auto_connect=True` to publish without a lifespan; `reset()` lets the
  connection go.
