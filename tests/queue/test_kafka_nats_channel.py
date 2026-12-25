"""The channel of a Kafka or NATS message is the topic or subject consumed.

FastStream's message for these transports has no ``queue``, ``channel``,
``topic`` or ``subject`` attribute, and the raw message is neither the mapping
of Redis nor the ``routing_key`` of RabbitMQ. Metrics, dead letters and spans
all name the channel through the same function, so each one is read here.
"""

from __future__ import annotations

from typing import Any

import pytest
from faststream.kafka import TestKafkaBroker
from faststream.nats import TestNatsBroker
from prometheus_client import CollectorRegistry

from tempest_workers.queue import MessageBroker, QueueMetrics
from tempest_workers.tasks import DeadLetter


def _channels(registry: CollectorRegistry) -> set[str]:
    """Return every ``channel`` label the registry holds.

    Args:
        registry (CollectorRegistry): Where the metrics were registered.

    Returns:
        set[str]: The distinct label values.
    """
    return {
        sample.labels["channel"]
        for family in registry.collect()
        for sample in family.samples
    }


@pytest.fixture(params=["kafka", "nats"])
def broker(request: pytest.FixtureRequest) -> tuple[MessageBroker, Any]:
    """Build each facade next to the test double of its transport.

    Args:
        request (pytest.FixtureRequest): Carries the transport name.

    Returns:
        tuple[MessageBroker, Any]: The facade and an async context manager
        that connects it in memory.
    """
    if request.param == "kafka":
        kafka = MessageBroker.kafka("localhost:9092", logger=None)
        return kafka, TestKafkaBroker(kafka.broker)
    nats = MessageBroker.nats("nats://localhost:4222", logger=None)
    return nats, TestNatsBroker(nats.broker)


async def test_metrics_carry_the_name_the_handler_subscribed_to(
    broker: tuple[MessageBroker, Any],
) -> None:
    mq, in_memory = broker
    registry = CollectorRegistry()
    mq.enable_metrics(QueueMetrics(registry, measure_lag=True))

    @mq.on("orders.paid")
    async def handle(body: str) -> None:
        """Only the metrics are read."""

    async with in_memory, mq.lifespan():
        await mq.publish("orders.paid", "o-1")

    assert _channels(registry) == {"orders.paid"}


async def test_a_dead_letter_says_where_the_message_came_from(
    broker: tuple[MessageBroker, Any],
) -> None:
    mq, in_memory = broker
    letters: list[DeadLetter] = []

    async def keep(letter: DeadLetter) -> None:
        letters.append(letter)

    mq.dead_letter(keep, max_attempts=1)

    @mq.on("orders.paid")
    async def handle(body: str) -> None:
        raise ValueError("handler bug")

    async with in_memory, mq.lifespan():
        with pytest.raises(ValueError, match="handler bug"):
            await mq.publish("orders.paid", "o-1")

    assert [letter.task_name for letter in letters] == ["orders.paid"]


async def test_a_kafka_batch_is_one_run_of_its_topic() -> None:
    """The raw message of a batch is a tuple of records."""
    mq = MessageBroker.kafka("localhost:9092", logger=None)
    registry = CollectorRegistry()
    mq.enable_metrics(QueueMetrics(registry))

    @mq.on("orders.paid", batch=True)
    async def handle(bodies: list[str]) -> None:
        """Only the metrics are read."""

    async with TestKafkaBroker(mq.broker), mq.lifespan():
        await mq.publish("orders.paid", "o-1")

    assert _channels(registry) == {"orders.paid"}


async def test_a_nats_wildcard_is_one_series() -> None:
    """The concrete subject would make one series per order id."""
    mq = MessageBroker.nats("nats://localhost:4222", logger=None)
    registry = CollectorRegistry()
    mq.enable_metrics(QueueMetrics(registry))

    @mq.on("orders.*")
    async def handle(body: str) -> None:
        """Only the metrics are read."""

    async with TestNatsBroker(mq.broker), mq.lifespan():
        await mq.publish("orders.1", "o-1")
        await mq.publish("orders.2", "o-2")

    assert _channels(registry) == {"orders.*"}
