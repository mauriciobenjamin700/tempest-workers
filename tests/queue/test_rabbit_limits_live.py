"""What a queue's limits, and a publish, do on a real RabbitMQ.

``test_topology.py`` pins the arguments the facade sends. These are what the
broker does with them: which message leaves a full queue, where an expired one
goes, how many handlers run at once under a prefetch, and which publishes are
lost without an error. ``docs/recipes/topology.md`` and
``docs/recipes/dedup.md`` state the results.
"""

from __future__ import annotations

import asyncio
import subprocess
import time
from collections.abc import Callable
from typing import Any
from uuid import uuid4

import aio_pika
import pytest
from aiormq.exceptions import ChannelPreconditionFailed, PublishError
from faststream.rabbit import Channel
from pydantic import BaseModel

from tempest_workers.queue import (
    ConsumerRetryPolicy,
    DeadLetterSpec,
    ExchangeSpec,
    MessageBroker,
    QueueSpec,
    QueueTypeEnum,
    RetryTopology,
    retry_queues,
)
from tempest_workers.tasks import DeadLetter
from tests._containers import RABBITMQ_IMAGE, RABBITMQ_READY, running
from tests.tasks.test_scheduler_lease import wait_until

pytestmark = pytest.mark.docker


class Order(BaseModel):
    """The event the tests publish."""

    order_id: int


async def _ignore(event: Order) -> None:
    """Consume nothing of interest; the queue only has to exist."""


async def _declare(url: str, *specs: QueueSpec) -> None:
    """Declare queues the way a worker does, then leave them unattended.

    Args:
        url (str): The broker URL.
        *specs (QueueSpec): The queues.
    """
    mq = MessageBroker.rabbitmq(url, logger=None)
    for spec in specs:
        mq.on(spec)(_ignore)
    async with mq.lifespan():
        pass


async def _read(url: str, queue: str) -> list[tuple[int, str]]:
    """Empty ``queue`` and say why each message was dead-lettered.

    Args:
        url (str): The broker URL.
        queue (str): The queue name.

    Returns:
        list[tuple[int, str]]: The order id and the ``x-death`` reason of each
        message, ``""`` for one that never died.
    """
    connection = await aio_pika.connect(url)
    found: list[tuple[int, str]] = []
    async with connection:
        channel = await connection.channel()
        declared = await channel.declare_queue(queue, passive=True)
        while (message := await declared.get(fail=False)) is not None:
            deaths: Any = message.headers.get("x-death") or [{"reason": ""}]
            order = Order.model_validate_json(message.body)
            found.append((order.order_id, str(deaths[0]["reason"])))
            await message.ack()
    return found


def _limited(name: str, **limits: Any) -> QueueSpec:
    """Build a queue whose rejects land in ``<name>.dlq``.

    Args:
        name (str): The queue name.
        **limits (Any): The other fields of the spec.

    Returns:
        QueueSpec: The queue.
    """
    dead = DeadLetterSpec(f"{name}.dlx", routing_key=name, queue=f"{name}.dlq")
    return QueueSpec(name, dead_letter=dead, **limits)


async def test_the_oldest_message_leaves_a_full_queue(amqp_url: str) -> None:
    queue = f"full.{uuid4().hex[:8]}"
    await _declare(amqp_url, _limited(queue, max_length=2))

    async with MessageBroker.rabbitmq(amqp_url, logger=None).lifespan() as producer:
        for number in range(3):
            await producer.publish(queue, Order(order_id=number))
    await asyncio.sleep(0.5)

    assert await _read(amqp_url, queue) == [(1, ""), (2, "")]
    assert await _read(amqp_url, f"{queue}.dlq") == [(0, "maxlen")]


async def test_an_expired_message_is_dead_lettered(amqp_url: str) -> None:
    queue = f"ttl.{uuid4().hex[:8]}"
    await _declare(amqp_url, _limited(queue, message_ttl_ms=200))

    async with MessageBroker.rabbitmq(amqp_url, logger=None).lifespan() as producer:
        await producer.publish(queue, Order(order_id=9))
    await asyncio.sleep(1)

    assert await _read(amqp_url, queue) == []
    assert await _read(amqp_url, f"{queue}.dlq") == [(9, "expired")]


async def test_a_higher_priority_jumps_the_queue(amqp_url: str) -> None:
    spec = QueueSpec(f"priority.{uuid4().hex[:8]}", max_priority=5)
    await _declare(amqp_url, spec)

    async with MessageBroker.rabbitmq(amqp_url, logger=None).lifespan() as producer:
        for number in range(3):
            await producer.publish(spec, Order(order_id=number), priority=0)
        await producer.publish(spec, Order(order_id=99), priority=5)

    assert [order for order, _ in await _read(amqp_url, spec.name)] == [99, 0, 1, 2]


@pytest.mark.parametrize(("prefetch", "peak"), [(None, 12), (1, 1), (4, 4)])
async def test_prefetch_is_how_many_handlers_run_at_once(
    amqp_url: str, prefetch: int | None, peak: int
) -> None:
    """Without a cap the broker pushes everything and every handler starts."""
    queue = f"prefetch.{uuid4().hex[:8]}"
    running_now = 0
    most = 0
    finished = 0
    mq = MessageBroker.rabbitmq(amqp_url, logger=None)

    @mq.on(queue, prefetch=prefetch)
    async def handle(event: Order) -> None:
        nonlocal running_now, most, finished
        running_now += 1
        most = max(most, running_now)
        await asyncio.sleep(0.3)
        running_now -= 1
        finished += 1

    async with mq.lifespan():
        for number in range(12):
            await mq.publish(queue, Order(order_id=number))
        assert await wait_until(lambda: finished == 12)

    assert most == peak


async def test_a_malformed_message_is_dead_lettered_unseen(amqp_url: str) -> None:
    """The publisher hears nothing about it: the broker confirmed the message."""
    suffix = uuid4().hex[:8]
    events = ExchangeSpec(f"events.{suffix}")
    spec = QueueSpec.consumer(
        f"billing-{suffix}", "paid", exchange=events, dead_letter_exchange=suffix
    )
    seen: list[Order] = []
    mq = MessageBroker.rabbitmq(amqp_url, logger=None)

    @mq.on(spec)
    async def handle(event: Order) -> None:
        seen.append(event)

    async with mq.lifespan():
        result = await mq.publish("paid", {"order_id": "seven"}, exchange=events)
        await asyncio.sleep(1)

    assert type(result).__name__ == "Ack"
    assert seen == []
    connection = await aio_pika.connect(amqp_url)
    async with connection:
        channel = await connection.channel()
        dead = await channel.declare_queue(f"{spec.name}.dlq", passive=True)
        assert dead.declaration_result.message_count == 1


async def test_a_failure_without_a_dead_letter_queue_is_gone(amqp_url: str) -> None:
    queue = f"plain.{uuid4().hex[:8]}"
    runs: list[int] = []
    mq = MessageBroker.rabbitmq(amqp_url, logger=None)

    @mq.on(queue)
    async def handle(event: Order) -> None:
        runs.append(event.order_id)
        raise RuntimeError("handler bug")

    async with mq.lifespan():
        await mq.publish(queue, Order(order_id=1))
        await asyncio.sleep(1)

    assert runs == [1]
    assert await _read(amqp_url, queue) == []


def _chain(delay_ms: int) -> RetryTopology:
    """Build a retry chain nobody else uses.

    Args:
        delay_ms (int): How long a message waits between two attempts.

    Returns:
        RetryTopology: The three queues.
    """
    return retry_queues(
        f"chain.{uuid4().hex[:8]}",
        ConsumerRetryPolicy(delay_ms=delay_ms),
        main_exchange=f"main.{uuid4().hex[:8]}",
        retry_exchange=f"retry.{uuid4().hex[:8]}",
        dead_exchange=f"dead.{uuid4().hex[:8]}",
    )


def _failing(
    url: str, topology: RetryTopology, runs: list[str], letters: list[DeadLetter]
) -> Callable[[str], MessageBroker]:
    """Return a factory of workers that fail everything they consume.

    Args:
        url (str): The broker URL.
        topology (RetryTopology): The chain they consume, three attempts each
            message.
        runs (list[str]): Receives the worker's name on every run.
        letters (list[DeadLetter]): Receives what was given up on.

    Returns:
        Callable[[str], MessageBroker]: Builds the worker of that name.
    """

    async def report(letter: DeadLetter) -> None:
        letters.append(letter)

    def worker(name: str) -> MessageBroker:
        mq = MessageBroker.rabbitmq(url, logger=None)
        mq.dead_letter(report, max_attempts=3)

        @mq.on(topology)
        async def handle(event: Order) -> None:
            runs.append(name)
            raise RuntimeError("handler bug")

        return mq

    return worker


async def test_a_new_worker_goes_on_with_the_count(amqp_url: str) -> None:
    """It travels in the message, so a deploy does not start it over."""
    topology = _chain(delay_ms=300)
    runs: list[str] = []
    letters: list[DeadLetter] = []
    worker = _failing(amqp_url, topology, runs, letters)

    async with worker("first").lifespan() as first:
        await first.publish(topology.channel, Order(order_id=1))
        assert await wait_until(lambda: runs == ["first"])
    async with worker("second").lifespan():
        assert await wait_until(lambda: len(letters) == 1)
        await asyncio.sleep(1)

    assert runs == ["first", "second", "second"]
    assert [letter.retries for letter in letters] == [2]


async def test_a_delivery_nobody_answered_is_not_counted(amqp_url: str) -> None:
    """What a worker that dies mid-handler does: the connection just closes."""
    topology = _chain(delay_ms=100)
    runs: list[str] = []
    letters: list[DeadLetter] = []
    worker = _failing(amqp_url, topology, runs, letters)
    async with MessageBroker.rabbitmq(amqp_url, logger=None).lifespan() as producer:
        await producer.declare_retry_topology(topology)
        await producer.publish(topology.channel, Order(order_id=1))

    for _ in range(3):
        async with await aio_pika.connect(amqp_url) as connection:
            channel = await connection.channel()
            queue = await channel.declare_queue(topology.main.name, passive=True)
            assert await queue.get() is not None
    async with worker("alive").lifespan():
        assert await wait_until(lambda: len(letters) == 1)

    assert runs == ["alive"] * 3


async def test_a_chain_nobody_counts_never_ends(amqp_url: str) -> None:
    """The policy says three deliveries, and no ``dead_letter()`` enforces it."""
    topology = _chain(delay_ms=100)
    runs: list[int] = []
    mq = MessageBroker.rabbitmq(amqp_url, logger=None)

    @mq.on(topology)
    async def handle(event: Order) -> None:
        runs.append(event.order_id)
        raise RuntimeError("handler bug")

    async with mq.lifespan():
        await mq.publish(topology.channel, Order(order_id=1))
        assert await wait_until(lambda: len(runs) >= 6)

    assert await _read(amqp_url, topology.dead.name) == []


async def test_a_queue_does_not_change_its_limits(amqp_url: str) -> None:
    """The second worker does not start, so the change cannot go unnoticed."""
    queue = f"resized.{uuid4().hex[:8]}"
    await _declare(amqp_url, QueueSpec(queue, max_length=10))

    with pytest.raises(ChannelPreconditionFailed, match="x-max-length"):
        await _declare(amqp_url, QueueSpec(queue, max_length=20))


async def test_a_publish_with_no_queue_is_silent_unless_asked(amqp_url: str) -> None:
    nowhere = f"nowhere.{uuid4().hex[:8]}"
    quiet = MessageBroker.rabbitmq(amqp_url, logger=None)
    strict = MessageBroker.rabbitmq(
        amqp_url, logger=None, default_channel=Channel(on_return_raises=True)
    )

    async with quiet.lifespan(), strict.lifespan():
        await quiet.publish(nowhere, Order(order_id=1))
        with pytest.raises(PublishError, match="NO_ROUTE"):
            await strict.publish(nowhere, Order(order_id=1))


async def test_a_restart_keeps_only_what_was_persisted() -> None:
    """A durable queue is not a durable message, except on a quorum queue."""
    classic, kept, quorum = "classic", "classic-persist", "quorum"
    with running(RABBITMQ_IMAGE, 5672, ready=RABBITMQ_READY) as (name, port):
        url = f"amqp://guest:guest@127.0.0.1:{port}/"
        await _declare(
            url,
            QueueSpec(classic),
            QueueSpec(kept),
            QueueSpec(quorum, queue_type=QueueTypeEnum.QUORUM),
        )
        async with MessageBroker.rabbitmq(url, logger=None).lifespan() as producer:
            await producer.publish(classic, Order(order_id=1))
            await producer.publish(kept, Order(order_id=2), persist=True)
            await producer.publish(quorum, Order(order_id=3))

        subprocess.run(["docker", "restart", name], capture_output=True, check=True)
        survivors = await _read_after_boot(url, classic, kept, quorum)

    assert survivors == [[], [(2, "")], [(3, "")]]


async def _read_after_boot(url: str, *queues: str) -> list[list[tuple[int, str]]]:
    """Read queues of a broker that is still starting.

    Args:
        url (str): The broker URL.
        *queues (str): The queues to empty.

    Returns:
        list[list[tuple[int, str]]]: What each one held.
    """
    deadline = time.monotonic() + 60
    while True:
        try:
            await _read(url, queues[0])
            break
        except Exception:
            if time.monotonic() > deadline:
                raise
            await asyncio.sleep(1)
    return [await _read(url, queue) for queue in queues]


async def test_a_publish_that_timed_out_was_delivered_all_the_same() -> None:
    """A frozen broker fails nothing: the wait has no end of its own.

    And giving up says nothing about the message, which is why the next try
    has to carry the same ``message_id``.
    """
    with running(RABBITMQ_IMAGE, 5672, ready=RABBITMQ_READY) as (name, port):
        url = f"amqp://guest:guest@127.0.0.1:{port}/"
        await _declare(url, QueueSpec("orders"))
        async with MessageBroker.rabbitmq(url, logger=None).lifespan() as producer:
            subprocess.run(["docker", "pause", name], capture_output=True, check=True)
            try:
                with pytest.raises(TimeoutError):
                    async with asyncio.timeout(5):
                        await producer.publish("orders", Order(order_id=1))
                assert await producer.health_check(timeout=1)
            finally:
                subprocess.run(
                    ["docker", "unpause", name], capture_output=True, check=True
                )
            await asyncio.sleep(1)

        assert await _read(url, "orders") == [(1, "")]
