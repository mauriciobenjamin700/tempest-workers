"""What happens to a failed message, asked to the servers.

``test_dead_letter_other_transports.py`` pins when the sink is called. Whether
that is the right moment depends on the server: a message it will not deliver
again has to be reported now, and one it is about to deliver again must not.
Kafka's half is in ``test_kafka_live.py``, and most of RabbitMQ's in
``test_fanout_live.py``.
"""

from __future__ import annotations

import asyncio
from typing import Any
from uuid import uuid4

import aio_pika
import pytest
from faststream import AckPolicy
from faststream.nats import JStream
from faststream.redis import ListSub, StreamSub

from tempest_workers.queue import (
    ConsumerRetryPolicy,
    MessageBroker,
    QueueSpec,
    QueueTypeEnum,
    retry_queues,
)
from tempest_workers.tasks import DeadLetter
from tests.tasks.test_scheduler_lease import wait_until

pytestmark = pytest.mark.docker

QUIET_SECONDS: float = 1.0
"""How long nothing may happen before a message counts as not coming back."""


async def _fail_once(
    mq: MessageBroker, subscription: dict[str, Any], destination: dict[str, Any]
) -> tuple[int, list[str]]:
    """Publish one message to a handler that always raises.

    Args:
        mq (MessageBroker): The facade, not yet connected.
        subscription (dict[str, Any]): Arguments of FastStream's ``subscriber``.
        destination (dict[str, Any]): Arguments of FastStream's ``publish``.

    Returns:
        tuple[int, list[str]]: How many times the handler ran, and the channel
        of each dead letter.
    """
    runs: list[str] = []
    letters: list[DeadLetter] = []

    async def keep(letter: DeadLetter) -> None:
        letters.append(letter)

    mq.dead_letter(keep)

    @mq.broker.subscriber(**subscription)
    async def handle(body: str) -> None:
        runs.append(body)
        raise ValueError("handler bug")

    async with mq.lifespan():
        await asyncio.sleep(0.5)
        await mq.broker.publish("o-1", **destination)
        assert await wait_until(lambda: bool(runs), timeout=10)
        await asyncio.sleep(QUIET_SECONDS)
    return len(runs), [letter.task_name for letter in letters]


@pytest.mark.parametrize("kind", ["core", "jetstream"])
async def test_a_failure_on_nats_is_the_last_delivery(nats_url: str, kind: str) -> None:
    name = f"orders-{uuid4().hex[:8]}"
    stream = {} if kind == "core" else {"stream": JStream(name, subjects=[name])}
    mq = MessageBroker.nats(nats_url, logger=None)

    outcome = await _fail_once(mq, {"subject": name, **stream}, {"subject": name})

    assert outcome == (1, [name])


@pytest.mark.parametrize("kind", ["channel", "list", "stream"])
async def test_a_failure_on_redis_is_the_last_delivery(
    redis_url: str, kind: str
) -> None:
    name = f"orders-{uuid4().hex[:8]}"
    subscription: dict[str, Any] = {
        "channel": {"channel": name},
        "list": {"list": ListSub(name)},
        "stream": {"stream": StreamSub(name, group="billing", consumer="billing-1")},
    }[kind]
    mq = MessageBroker.redis(redis_url, logger=None)

    outcome = await _fail_once(mq, subscription, {kind: name})

    assert outcome == (1, [name])


async def test_jetstream_delivers_again_under_nack_on_error(nats_url: str) -> None:
    """The next try succeeds, so there was never a dead letter to report."""
    name = f"orders-{uuid4().hex[:8]}"
    mq = MessageBroker.nats(nats_url, logger=None)
    runs: list[str] = []
    letters: list[DeadLetter] = []

    async def keep(letter: DeadLetter) -> None:
        letters.append(letter)

    mq.dead_letter(keep)

    @mq.on(
        name,
        stream=JStream(name, subjects=[name]),
        ack_policy=AckPolicy.NACK_ON_ERROR,
    )
    async def handle(body: str) -> None:
        runs.append(body)
        if len(runs) == 1:
            raise ConnectionError("transient")

    async with mq.lifespan():
        await mq.publish(name, "o-1", stream=name)
        assert await wait_until(lambda: len(runs) == 2, timeout=10)
        await asyncio.sleep(QUIET_SECONDS)

    assert runs == ["o-1", "o-1"]
    assert letters == []


async def test_a_message_the_dead_queue_did_not_take_stays_in_the_chain(
    amqp_url: str,
) -> None:
    """Somebody deleted ``<name>.dead``, and the exchange routes to nothing.

    The message is retried until the queue is back, instead of being
    acknowledged after a publish that reached no queue.
    """
    name = f"payments.{uuid4().hex[:8]}"
    topology = retry_queues(
        name,
        ConsumerRetryPolicy(max_attempts=1, delay_ms=300),
        main_exchange=f"{name}.main",
        retry_exchange=f"{name}.retry",
        dead_exchange=f"{name}.dead",
    )
    mq = MessageBroker.rabbitmq(amqp_url, logger=None)
    runs: list[str] = []

    async def keep(_: DeadLetter) -> None:
        """Take the dead letter."""

    mq.dead_letter(keep, max_attempts=1)

    @mq.on(topology)
    async def handle(body: str) -> None:
        runs.append(body)
        raise ValueError("handler bug")

    async with await aio_pika.connect(amqp_url) as connection, mq.lifespan():
        channel = await connection.channel()
        await channel.queue_delete(topology.dead.name)
        await mq.publish(name, "o-1", message_id="o-1")
        assert await wait_until(lambda: len(runs) >= 2, timeout=10)

        other = MessageBroker.rabbitmq(amqp_url, logger=None)
        async with other.lifespan():
            await other.declare_retry_topology(topology)
        dead = await channel.declare_queue(topology.dead.name, passive=True)
        async with asyncio.timeout(10):
            while (message := await dead.get(fail=False, no_ack=True)) is None:
                await asyncio.sleep(0.1)
    assert message.message_id == "o-1"


@pytest.mark.parametrize("queue_type", list(QueueTypeEnum))
async def test_rabbitmq_delivers_again_under_nack_on_error(
    amqp_url: str, queue_type: QueueTypeEnum
) -> None:
    """The sink was called on every one of the redeliveries, by the thousand.

    A quorum queue has a delivery limit of 20, and RabbitMQ 4.4 does not count
    a ``nack`` with requeue towards it, so the message comes back there too.
    """
    name = f"orders.{uuid4().hex[:8]}"
    mq = MessageBroker.rabbitmq(amqp_url, logger=None)
    runs: list[str] = []
    letters: list[DeadLetter] = []

    async def keep(letter: DeadLetter) -> None:
        letters.append(letter)

    mq.dead_letter(keep)

    @mq.on(QueueSpec(name, queue_type=queue_type), ack_policy=AckPolicy.NACK_ON_ERROR)
    async def handle(body: str) -> None:
        runs.append(body)
        raise ConnectionError("still down")

    async with mq.lifespan():
        await mq.publish(name, "o-1")
        assert await wait_until(lambda: len(runs) >= 20, timeout=10)
        await asyncio.sleep(QUIET_SECONDS)

    assert len(runs) > 21
    assert letters == []
