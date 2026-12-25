"""What ten calls of an unknown task do to a worker, on a real RabbitMQ.

``test_undeliverable.py`` pins that such a message is left unacknowledged when
no dead-letter sink exists. What that costs is up to the broker: RabbitMQ
counts it in the consumer's prefetch, ten by default in ``taskiq-aio-pika``,
and offers it to nobody else while the consumer is connected.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import uuid4

import pytest
from taskiq.api import run_receiver_task
from taskiq_aio_pika import Exchange, Queue

from tempest_workers.tasks import DeadLetter, TaskQueue
from tests.tasks.test_scheduler_lease import wait_until

pytestmark = pytest.mark.docker

PREFETCH: int = 10
"""What ``taskiq-aio-pika`` sets when nobody chooses."""


def _queue(url: str, suffix: str) -> TaskQueue:
    """Build one process of the service, with no task registered.

    Args:
        url (str): The broker URL.
        suffix (str): Makes the names unique to one case.

    Returns:
        TaskQueue: The process, not yet connected.
    """
    return TaskQueue.rabbitmq(
        url,
        exchange=Exchange(name=f"tasks.{suffix}"),
        task_queues=[Queue(name=f"tasks.{suffix}")],
    )


@asynccontextmanager
async def _working(tq: TaskQueue) -> AsyncIterator[None]:
    """Run ``tq`` as a worker while the block is open.

    Args:
        tq (TaskQueue): The process.

    Yields:
        None: The worker is consuming.
    """
    tq.broker.is_worker_process = True
    async with tq.lifespan():
        receiver = asyncio.create_task(run_receiver_task(tq.broker))
        try:
            yield
        finally:
            receiver.cancel()
            await asyncio.gather(receiver, return_exceptions=True)


async def _send(url: str, suffix: str) -> None:
    """Send ten calls of the new task, then five of one every worker knows.

    Args:
        url (str): The broker URL.
        suffix (str): Makes the names unique to one case.
    """
    sender = _queue(url, suffix)
    async with sender.lifespan():
        for _ in range(PREFETCH):
            await sender.enqueue_by_name("reports:build")
        for _ in range(5):
            await sender.enqueue_by_name("mail:send")


async def test_without_a_sink_ten_unknown_calls_stop_the_worker(amqp_url: str) -> None:
    """The newer worker beside it gets none of them until it leaves."""
    suffix = uuid4().hex[:8]
    old, new = _queue(amqp_url, suffix), _queue(amqp_url, suffix)
    sent: list[str] = []
    built: list[str] = []

    @old.task(name="mail:send")
    async def send() -> None:
        sent.append("old")

    @new.task(name="reports:build")
    async def build() -> None:
        built.append("new")

    @new.task(name="mail:send")
    async def send_too() -> None:
        sent.append("new")

    async with _working(old):
        await _send(amqp_url, suffix)
        await asyncio.sleep(2)
        assert (sent, built) == ([], [])
        async with _working(new):
            assert await wait_until(lambda: len(sent) == 5, timeout=20)
            await asyncio.sleep(2)
            assert (set(sent), built) == ({"new"}, [])
    async with _working(new):
        assert await wait_until(lambda: len(built) == PREFETCH, timeout=20)


async def test_with_a_sink_the_worker_goes_on(amqp_url: str) -> None:
    suffix = uuid4().hex[:8]
    old = _queue(amqp_url, suffix)
    sent: list[str] = []
    letters: list[DeadLetter] = []

    async def keep(letter: DeadLetter) -> None:
        letters.append(letter)

    old.dead_letter(keep)

    @old.task(name="mail:send")
    async def send() -> None:
        sent.append("old")

    async with _working(old):
        await _send(amqp_url, suffix)
        assert await wait_until(lambda: len(sent) == 5, timeout=20)
    assert [letter.task_name for letter in letters] == ["reports:build"] * PREFETCH
