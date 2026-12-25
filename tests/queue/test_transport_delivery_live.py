"""Same handler, four transports: who gets a message, asked to the servers.

The facade makes the code identical and cannot make the delivery identical.
Two replicas of one service share the work on RabbitMQ and both do it on the
other three, and a message nobody was listening to waits, or is gone. The
recipe ``docs/recipes/broker.md`` prints the table these tests hold.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any
from uuid import uuid4

import pytest

from tempest_workers.queue import MessageBroker, OffsetResetEnum, TransportEnum
from tests.tasks.test_scheduler_lease import wait_until

pytestmark = pytest.mark.docker

SUBSCRIBED_SECONDS: dict[TransportEnum, float] = {TransportEnum.KAFKA: 2.0}
"""How long a subscriber may take to be known by the server.

A Kafka consumer still has to fetch metadata after it connects; on the other
transports the subscription is confirmed by then, and ``0.3`` is slack.
"""

QUIET_SECONDS: float = 1.0
"""How long nothing may arrive before a message counts as lost."""

MESSAGES: int = 20

Connect = Callable[[], MessageBroker]


async def _settle(mq: MessageBroker) -> None:
    """Wait until what ``mq`` subscribed to is known by the server.

    Args:
        mq (MessageBroker): A connected facade.
    """
    await asyncio.sleep(SUBSCRIBED_SECONDS.get(mq.transport, 0.3))


def _listener(connect: Connect, channel: str, **options: Any) -> Any:
    """Build a replica that records the messages it handles.

    Args:
        connect (Connect): Builds a broker of the transport under test.
        channel (str): The channel to subscribe to.
        **options (Any): Options of :meth:`MessageBroker.on`.

    Returns:
        Any: The facade, and the list its handler appends to.
    """
    mq = connect()
    handled: list[int] = []

    @mq.on(channel, **options)
    async def handle(event: dict[str, int]) -> None:
        handled.append(event["n"])
        await asyncio.sleep(0.01)

    return mq, handled


async def _replicas(connect: Connect, **options: Any) -> tuple[list[int], list[int]]:
    """Publish to two replicas of one subscriber.

    Args:
        connect (Connect): Builds a broker of the transport under test.
        **options (Any): Options of :meth:`MessageBroker.on`.

    Returns:
        tuple[list[int], list[int]]: What each replica handled.
    """
    channel = f"orders-{uuid4().hex[:8]}"
    first, one = _listener(connect, channel, **options)
    second, two = _listener(connect, channel, **options)
    async with first.lifespan(), second.lifespan(), connect().lifespan() as producer:
        await _settle(producer)
        for number in range(MESSAGES):
            await producer.publish(channel, {"n": number})
        assert await wait_until(lambda: len(one) + len(two) >= MESSAGES)
        await asyncio.sleep(QUIET_SECONDS)
    return one, two


async def _unheard(connect: Connect, *, known: bool, **options: Any) -> list[int]:
    """Publish with no subscriber connected, then start one.

    Args:
        connect (Connect): Builds a broker of the transport under test.
        known (bool): Whether a subscriber ran on the channel before.
        **options (Any): Options of :meth:`MessageBroker.on`.

    Returns:
        list[int]: What the late subscriber handled.
    """
    channel = f"orders-{uuid4().hex[:8]}"
    if known:
        earlier, seen = _listener(connect, channel, **options)
        async with earlier.lifespan(), connect().lifespan() as producer:
            await _settle(producer)
            await producer.publish(channel, {"n": 0})
            assert await wait_until(lambda: seen == [0])
            await asyncio.sleep(0.5)
    async with connect().lifespan() as producer:
        await producer.publish(channel, {"n": 1})
    late, handled = _listener(connect, channel, **options)
    async with late.lifespan():
        await _settle(late)
        await asyncio.sleep(QUIET_SECONDS)
    return handled


def _rabbitmq(url: str) -> Connect:
    """Return a factory of quiet RabbitMQ facades."""
    return lambda: MessageBroker.rabbitmq(url, logger=None)


def _nats(url: str) -> Connect:
    """Return a factory of quiet NATS facades."""
    return lambda: MessageBroker.nats(url, logger=None)


def _redis(url: str) -> Connect:
    """Return a factory of quiet Redis facades."""
    return lambda: MessageBroker.redis(url, logger=None)


def _kafka(servers: str) -> Connect:
    """Return a factory of quiet Kafka facades."""
    return lambda: MessageBroker.kafka(servers, logger=None)


async def test_rabbitmq_replicas_share_a_queue(amqp_url: str) -> None:
    one, two = await _replicas(_rabbitmq(amqp_url))

    assert one and two
    assert sorted(one + two) == list(range(MESSAGES))


async def test_nats_replicas_each_get_a_copy_without_a_group(nats_url: str) -> None:
    one, two = await _replicas(_nats(nats_url))

    assert sorted(one) == sorted(two) == list(range(MESSAGES))


async def test_nats_replicas_of_a_queue_group_share_it(nats_url: str) -> None:
    one, two = await _replicas(_nats(nats_url), queue="billing")

    assert one and two
    assert sorted(one + two) == list(range(MESSAGES))


async def test_redis_replicas_each_get_a_copy(redis_url: str) -> None:
    one, two = await _replicas(_redis(redis_url))

    assert sorted(one) == sorted(two) == list(range(MESSAGES))


async def test_kafka_replicas_each_get_a_copy_without_a_group(
    kafka_servers: str,
) -> None:
    """With a ``group_id`` they share it: see ``test_kafka_live.py``."""
    one, two = await _replicas(_kafka(kafka_servers))

    assert sorted(one) == sorted(two) == list(range(MESSAGES))


async def test_rabbitmq_keeps_what_a_known_queue_receives(amqp_url: str) -> None:
    connect = _rabbitmq(amqp_url)

    assert await _unheard(connect, known=True) == [1]
    assert await _unheard(connect, known=False) == []


async def test_nats_drops_what_nobody_hears(nats_url: str) -> None:
    assert await _unheard(_nats(nats_url), known=True) == []


async def test_redis_drops_what_nobody_hears(redis_url: str) -> None:
    assert await _unheard(_redis(redis_url), known=True) == []


async def test_kafka_keeps_the_record_and_the_group_decides(
    kafka_servers: str,
) -> None:
    connect = _kafka(kafka_servers)
    earliest = {"group_id": "audit", "auto_offset_reset": OffsetResetEnum.EARLIEST}

    assert await _unheard(connect, known=False) == []
    assert await _unheard(connect, known=False, group_id="late") == []
    assert await _unheard(connect, known=False, **earliest) == [1]
