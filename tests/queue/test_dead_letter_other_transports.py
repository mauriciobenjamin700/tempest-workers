"""``dead_letter()`` on a transport that keeps no count of failures.

Only RabbitMQ records rejections in the message (``x-death``). On Kafka, NATS
and Redis the attempt always reads as the first, so waiting for
``max_attempts`` is waiting for something that never arrives, and the sink the
application registered would never hear of a failure.
"""

from __future__ import annotations

from typing import Any

import pytest
from faststream import AckPolicy
from faststream.kafka import TestKafkaBroker
from faststream.nats import JStream, TestNatsBroker
from faststream.redis import TestRedisBroker

from tempest_workers.queue import MessageBroker
from tempest_workers.tasks import DeadLetter


def _in_memory(transport: str) -> tuple[MessageBroker, Any]:
    """Build a facade next to the test double of its transport.

    Args:
        transport (str): ``kafka``, ``nats`` or ``redis``.

    Returns:
        tuple[MessageBroker, Any]: The facade and an async context manager
        that connects it in memory.
    """
    if transport == "kafka":
        kafka = MessageBroker.kafka("localhost:9092", logger=None)
        return kafka, TestKafkaBroker(kafka.broker)
    if transport == "nats":
        nats = MessageBroker.nats("nats://localhost:4222", logger=None)
        return nats, TestNatsBroker(nats.broker)
    redis = MessageBroker.redis("redis://localhost:6379", logger=None)
    return redis, TestRedisBroker(redis.broker)


class _Sink:
    """Keeps the dead letters it receives."""

    def __init__(self) -> None:
        """Start with none."""
        self.received: list[DeadLetter] = []

    async def __call__(self, letter: DeadLetter) -> None:
        """Keep one.

        Args:
            letter (DeadLetter): The failure.
        """
        self.received.append(letter)


@pytest.mark.parametrize("transport", ["kafka", "nats", "redis"])
async def test_the_first_failure_is_reported(transport: str) -> None:
    mq, in_memory = _in_memory(transport)
    sink = _Sink()
    mq.dead_letter(sink)

    @mq.on("orders.paid")
    async def handle(body: str) -> None:
        raise ValueError("handler bug")

    async with in_memory, mq.lifespan():
        with pytest.raises(ValueError, match="handler bug"):
            await mq.publish("orders.paid", "o-1")

    (letter,) = sink.received
    assert (letter.task_name, letter.retries) == ("orders.paid", 0)
    assert isinstance(letter.exception, ValueError)


@pytest.mark.parametrize(
    ("transport", "options"),
    [("kafka", {"group_id": "billing"}), ("nats", {"stream": JStream("ORDERS")})],
    ids=["kafka", "jetstream"],
)
async def test_a_message_that_is_read_again_is_not_dead(
    transport: str, options: dict[str, Any]
) -> None:
    """``NACK_ON_ERROR`` gives it back, so each failure has a next try."""
    mq, in_memory = _in_memory(transport)
    sink = _Sink()
    mq.dead_letter(sink)

    @mq.on("orders.paid", ack_policy=AckPolicy.NACK_ON_ERROR, **options)
    async def handle(body: str) -> None:
        raise ValueError("handler bug")

    stream = {"stream": "ORDERS"} if transport == "nats" else {}
    async with in_memory, mq.lifespan():
        with pytest.raises(ValueError, match="handler bug"):
            await mq.publish("orders.paid", "o-1", **stream)

    assert sink.received == []


async def test_core_nats_has_nothing_to_give_back() -> None:
    """A broker-wide ``NACK_ON_ERROR`` changes nothing without JetStream."""
    mq = MessageBroker.nats(
        "nats://localhost:4222", logger=None, ack_policy=AckPolicy.NACK_ON_ERROR
    )
    sink = _Sink()
    mq.dead_letter(sink)

    @mq.on("orders.paid")
    async def handle(body: str) -> None:
        raise ValueError("handler bug")

    async with TestNatsBroker(mq.broker), mq.lifespan():
        with pytest.raises(ValueError, match="handler bug"):
            await mq.publish("orders.paid", "o-1")

    assert [letter.task_name for letter in sink.received] == ["orders.paid"]


@pytest.mark.parametrize("transport", ["kafka", "nats", "redis"])
async def test_the_letter_carries_the_id_it_was_published_with(transport: str) -> None:
    """FastStream names a Kafka record ``<offset>-<timestamp>`` instead."""
    mq, in_memory = _in_memory(transport)
    sink = _Sink()
    mq.dead_letter(sink)

    @mq.on("orders.paid")
    async def handle(body: str) -> None:
        raise ValueError("handler bug")

    async with in_memory, mq.lifespan():
        with pytest.raises(ValueError, match="handler bug"):
            await mq.publish("orders.paid", "o-1", message_id="paid-7")

    assert [letter.task_id for letter in sink.received] == ["paid-7"]
