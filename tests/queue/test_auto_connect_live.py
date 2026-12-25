"""``auto_connect`` across event loops, on the real servers.

Every test here is synchronous on purpose: what is under test is a process
that calls ``asyncio.run`` more than once, as a task runner or a script does.
"""

from __future__ import annotations

import asyncio
import subprocess
import threading
import time
from collections.abc import Callable, Iterator

import aio_pika
import pytest
import redis

from tempest_workers.queue import AsyncQueueManager, MessageBroker
from tests import _containers

pytestmark = pytest.mark.docker


class Rabbit:
    """A RabbitMQ with one durable queue, ``orders``."""

    def __init__(self, name: str, url: str) -> None:
        """Keep the address.

        Args:
            name (str): The container.
            url (str): Its AMQP URL.
        """
        self.name: str = name
        self.url: str = url

    def connections(self) -> int:
        """Return how many clients the broker holds open.

        Returns:
            int: The number of AMQP connections.
        """
        query = ["list_connections", "--no-table-headers", "pid"]
        listed = subprocess.run(
            ["docker", "exec", self.name, "rabbitmqctl", "-q", *query],
            capture_output=True,
            text=True,
            check=True,
        )
        return len(listed.stdout.split())

    def drain(self) -> int:
        """Empty ``orders``, declaring it when it is not there.

        Returns:
            int: How many messages it had.
        """

        async def purge() -> int:
            async with await aio_pika.connect(self.url) as connection:
                channel = await connection.channel()
                queue = await channel.declare_queue("orders", durable=True)
                return (await queue.purge()).message_count or 0

        return asyncio.run(purge())


@pytest.fixture(scope="module")
def rabbit() -> Iterator[Rabbit]:
    """Run a RabbitMQ for this module.

    Yields:
        Rabbit: The broker, with ``orders`` declared.
    """
    image, ready = _containers.RABBITMQ_IMAGE, _containers.RABBITMQ_READY
    with _containers.running(image, 5672, ready=ready) as (name, port):
        broker = Rabbit(name, f"amqp://guest:guest@127.0.0.1:{port}/")
        broker.drain()
        yield broker


def eventually(count: Callable[[], int], expected: int, timeout: float = 10) -> bool:
    """Wait for ``count`` to reach ``expected``.

    Args:
        count (Callable[[], int]): What to read.
        expected (int): The value waited for.
        timeout (float): Seconds to wait.

    Returns:
        bool: Whether it got there.
    """
    deadline = time.monotonic() + timeout
    while count() != expected:
        if time.monotonic() > deadline:
            return False
        time.sleep(0.1)
    return True


def redis_clients(url: str) -> int:
    """Return how many FastStream clients the server holds open.

    Args:
        url (str): The Redis URL.

    Returns:
        int: The number of connections FastStream named as its own.
    """
    with redis.Redis.from_url(url) as client:
        return sum(row["lib-name"] == "faststream" for row in client.client_list())


def test_two_runs_publish_on_rabbitmq(rabbit: Rabbit) -> None:
    rabbit.drain()
    mq = MessageBroker.rabbitmq(rabbit.url, logger=None, auto_connect=True)

    for number in range(2):
        started = time.monotonic()
        asyncio.run(mq.publish("orders", {"n": number}))
        assert time.monotonic() - started < 3

    asyncio.run(mq.reset())
    assert rabbit.drain() == 2
    assert eventually(rabbit.connections, 0)


def test_two_runs_publish_on_redis(redis_url: str) -> None:
    mq = MessageBroker.redis(redis_url, logger=None, auto_connect=True)
    with redis.Redis.from_url(redis_url) as client, client.pubsub() as listener:
        listener.subscribe("orders")
        listener.get_message(timeout=5)

        for _ in range(3):
            assert asyncio.run(mq.publish("orders", {"n": 1})) == 1
            assert redis_clients(redis_url) == 1

        asyncio.run(mq.reset())
        assert eventually(lambda: redis_clients(redis_url), 0)


def test_two_runs_publish_on_kafka(kafka_servers: str) -> None:
    mq = MessageBroker.kafka(kafka_servers, logger=None, auto_connect=True)
    for _ in range(2):
        assert asyncio.run(mq.publish("orders", {"n": 1})) is not None
    asyncio.run(mq.reset())
    assert not mq.is_connected


def test_two_runs_publish_on_nats(nats_url: str) -> None:
    """Without it NATS took the second publish in silence and sent nothing."""
    received: list[int] = []
    listening = threading.Event()
    done = threading.Event()

    def listen() -> None:
        async def consume() -> None:
            consumer = MessageBroker.nats(nats_url, logger=None)

            @consumer.on("orders")
            async def handle(event: dict[str, int]) -> None:
                received.append(event["n"])

            async with consumer.lifespan():
                await consumer.broker.ping(timeout=5)
                listening.set()
                await asyncio.to_thread(done.wait, 30)

        asyncio.run(consume())

    thread = threading.Thread(target=listen)
    thread.start()
    try:
        assert listening.wait(10)
        mq = MessageBroker.nats(nats_url, logger=None, auto_connect=True)

        async def send(number: int) -> None:
            await mq.publish("orders", {"n": number})
            await mq.broker._connection.flush()

        for number in range(2):
            asyncio.run(send(number))
        asyncio.run(mq.reset())
        assert eventually(lambda: len(received), 2)
    finally:
        done.set()
        thread.join()
    assert received == [0, 1]


def test_two_runs_through_the_manager(rabbit: Rabbit) -> None:
    from faststream.rabbit import RabbitBroker

    rabbit.drain()
    queue = AsyncQueueManager(RabbitBroker(rabbit.url, logger=None), auto_connect=True)

    for number in range(2):
        asyncio.run(queue.publish({"n": number}, queue="orders"))

    asyncio.run(queue.reset())
    assert rabbit.drain() == 2
    assert eventually(rabbit.connections, 0)


def test_fifty_publishes_open_one_connection(rabbit: Rabbit) -> None:
    rabbit.drain()
    mq = MessageBroker.rabbitmq(rabbit.url, logger=None, auto_connect=True)

    async def burst() -> int:
        await asyncio.gather(*(mq.publish("orders", {"n": n}) for n in range(50)))
        opened = await asyncio.to_thread(rabbit.connections)
        await mq.disconnect()
        return opened

    assert asyncio.run(burst()) == 1
    assert rabbit.drain() == 50
    assert eventually(rabbit.connections, 0)


@pytest.mark.parametrize("transport", ["rabbitmq", "redis"])
def test_a_loop_closed_without_cancelling_leaks_nothing(
    transport: str, rabbit: Rabbit, redis_url: str
) -> None:
    """``loop.close()`` alone, unlike ``asyncio.run``, leaves the socket open."""
    if transport == "rabbitmq":
        mq = MessageBroker.rabbitmq(rabbit.url, logger=None, auto_connect=True)
    else:
        mq = MessageBroker.redis(redis_url, logger=None, auto_connect=True)

    def opened() -> int:
        return (
            rabbit.connections()
            if transport == "rabbitmq"
            else redis_clients(redis_url)
        )

    assert eventually(opened, 0)
    for _ in range(3):
        loop = asyncio.new_event_loop()
        loop.run_until_complete(mq.publish("orders", {"n": 1}))
        loop.close()

    assert eventually(opened, 1)
    asyncio.run(mq.reset())
    assert eventually(opened, 0)


@pytest.mark.parametrize("transport", ["rabbitmq", "redis"])
def test_a_consumer_follows_the_new_loop(
    transport: str, rabbit: Rabbit, redis_url: str
) -> None:
    """The handlers registered on the facade are started again, not lost."""
    mq = (
        MessageBroker.rabbitmq(rabbit.url, logger=None, auto_connect=True)
        if transport == "rabbitmq"
        else MessageBroker.redis(redis_url, logger=None, auto_connect=True)
    )
    seen: list[int] = []

    @mq.on("followed")
    async def handle(event: dict[str, int]) -> None:
        seen.append(event["n"])

    async def run(number: int) -> None:
        await mq.publish("followed", {"n": number})
        await asyncio.sleep(0.5)

    asyncio.run(run(1))
    asyncio.run(run(2))
    asyncio.run(mq.reset())
    assert seen == [1, 2]


def test_a_live_loop_closes_its_own_connection(rabbit: Rabbit) -> None:
    """The first loop runs in another thread, and its connection is closed there."""
    rabbit.drain()
    mq = MessageBroker.rabbitmq(rabbit.url, logger=None, auto_connect=True)
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever)
    thread.start()
    try:
        first = asyncio.run_coroutine_threadsafe(mq.publish("orders", {"n": 1}), loop)
        first.result(10)

        async def second() -> int:
            await mq.publish("orders", {"n": 2})
            opened = await asyncio.to_thread(eventually, rabbit.connections, 1)
            await mq.disconnect()
            return opened

        assert asyncio.run(second())
    finally:
        loop.call_soon_threadsafe(loop.stop)
        thread.join()
        loop.close()
    assert rabbit.drain() == 2
    assert eventually(rabbit.connections, 0)
