"""Retrying ``connect()`` until the server is up, on the four real servers.

``test_failed_connect.py`` pins the order of the calls. Whether a second try
really starts over is up to the client of each transport and to what the
server still remembers of the first one.
"""

from __future__ import annotations

import asyncio
import subprocess
from collections.abc import AsyncIterator
from contextlib import AbstractContextManager

import aio_pika
import pytest
import pytest_asyncio
from aiormq.exceptions import ChannelPreconditionFailed

from tempest_workers.queue import MessageBroker, QueueSpec, TransportEnum
from tempest_workers.tasks import TaskQueue
from tests import _containers
from tests.tasks.test_scheduler_lease import wait_until

pytestmark = pytest.mark.docker


def _connect(transport: TransportEnum, port: int) -> MessageBroker:
    """Build a facade for a server on ``port``, up or not.

    Args:
        transport (TransportEnum): Which one.
        port (int): The port on ``127.0.0.1``.

    Returns:
        MessageBroker: The facade, not connected.
    """
    host = f"127.0.0.1:{port}"
    if transport is TransportEnum.RABBITMQ:
        return MessageBroker.rabbitmq(f"amqp://guest:guest@{host}/", logger=None)
    if transport is TransportEnum.KAFKA:
        return MessageBroker.kafka(host, logger=None)
    if transport is TransportEnum.NATS:
        return MessageBroker.nats(
            f"nats://{host}", logger=None, max_reconnect_attempts=1
        )
    return MessageBroker.redis(f"redis://{host}/0", logger=None)


def _server(transport: TransportEnum, port: int) -> AbstractContextManager[object]:
    """Return the server of ``transport``, to be started on ``port``.

    Args:
        transport (TransportEnum): Which one.
        port (int): The port on ``127.0.0.1``.

    Returns:
        AbstractContextManager[object]: The container, not started.
    """
    if transport is TransportEnum.KAFKA:
        return _containers.kafka(port)
    image, inner, ready = {
        TransportEnum.RABBITMQ: (
            _containers.RABBITMQ_IMAGE,
            5672,
            _containers.RABBITMQ_READY,
        ),
        TransportEnum.NATS: (_containers.NATS_IMAGE, 4222, _containers.NATS_READY),
        TransportEnum.REDIS: (_containers.REDIS_IMAGE, 6379, _containers.REDIS_READY),
    }[transport]
    return _containers.running(image, inner, ready=ready, host_port=port)


@pytest.mark.parametrize(
    "transport",
    [
        TransportEnum.RABBITMQ,
        TransportEnum.KAFKA,
        TransportEnum.NATS,
        TransportEnum.REDIS,
    ],
)
async def test_the_try_after_the_server_is_up_consumes(
    transport: TransportEnum,
) -> None:
    """Redis is why: its second try returned, connected to nothing."""
    port = _containers.free_port()
    seen: list[int] = []
    mq = _connect(transport, port)

    @mq.on("orders")
    async def handle(event: dict[str, int]) -> None:
        seen.append(event["n"])

    for _ in range(2):
        with pytest.raises(Exception, match=r"."):
            await mq.connect()
        assert not mq.is_connected

    with _server(transport, port):
        async with mq.lifespan(), _connect(transport, port).lifespan() as producer:
            await asyncio.sleep(2)
            await producer.publish("orders", {"n": 1})
            assert await wait_until(lambda: seen == [1])


class Rabbit:
    """A RabbitMQ holding queues no worker of ours would declare."""

    def __init__(self, name: str, port: int) -> None:
        """Keep the address.

        Args:
            name (str): The container.
            port (int): Its AMQP port on ``127.0.0.1``.
        """
        self.url: str = f"amqp://guest:guest@127.0.0.1:{port}/"
        self._name: str = name

    def connections(self) -> int:
        """Return how many clients the broker holds open.

        Returns:
            int: The number of AMQP connections.
        """
        query = ["list_connections", "--no-table-headers", "pid"]
        listed = subprocess.run(
            ["docker", "exec", self._name, "rabbitmqctl", "-q", *query],
            capture_output=True,
            text=True,
            check=True,
        )
        return len(listed.stdout.split())


@pytest_asyncio.fixture
async def rabbit() -> AsyncIterator[Rabbit]:
    """Run a RabbitMQ whose ``orders`` and ``taskiq`` queues are capped at 1.

    Yields:
        Rabbit: The broker, with nobody connected.
    """
    image, ready = _containers.RABBITMQ_IMAGE, _containers.RABBITMQ_READY
    with _containers.running(image, 5672, ready=ready) as (name, port):
        broker = Rabbit(name, port)
        connection = await aio_pika.connect(broker.url)
        async with connection:
            channel = await connection.channel()
            for queue in ("orders", "taskiq"):
                await channel.declare_queue(
                    queue, durable=True, arguments={"x-max-length": 1}
                )
        assert await wait_until(lambda: broker.connections() == 0)
        yield broker


async def test_a_refused_queue_leaves_no_connection(rabbit: Rabbit) -> None:
    """And the second try gives the same reason, not ``ChannelInvalidStateError``."""
    mq = MessageBroker.rabbitmq(rabbit.url, logger=None)

    @mq.on(QueueSpec("orders"))
    async def handle(event: dict[str, int]) -> None:
        """Never runs: the queue is refused."""

    for _ in range(2):
        with pytest.raises(ChannelPreconditionFailed, match="orders"):
            await mq.connect()

    assert await wait_until(lambda: rabbit.connections() == 0, timeout=10)


async def test_a_refused_task_queue_leaves_no_connection(rabbit: Rabbit) -> None:
    queue = TaskQueue.rabbitmq(rabbit.url)

    for _ in range(2):
        with pytest.raises(ChannelPreconditionFailed, match="taskiq"):
            await queue.connect()

    assert await wait_until(lambda: rabbit.connections() == 0, timeout=10)
