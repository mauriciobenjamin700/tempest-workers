"""A worker that disappears inside a handler, over real brokers.

``test_dedup_claims.py`` pins what the middleware does with a claim. What it
cannot show is where the message is afterwards: RabbitMQ redelivers what was
never acknowledged, and what becomes of that copy depends on the queue it came
from. Here a worker process is killed, or told to stop, while it holds the
claim, on each kind of queue the facade declares.
"""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import time
from collections.abc import AsyncIterator
from uuid import uuid4

import aio_pika
import pytest
import pytest_asyncio
from aio_pika.exceptions import ChannelNotFoundEntity
from redis.asyncio import Redis

from tempest_workers.queue import (
    ConsumerRetryPolicy,
    DeadLetterSpec,
    MessageBroker,
    QueueSpec,
    RedisDedupStore,
    RetryTopology,
    retry_queues,
)
from tests import _containers
from tests.tasks.test_scheduler_lease import wait_until

pytestmark = pytest.mark.docker

CLAIM_TTL_SECONDS: int = 3
"""Short, so the claim of a killed worker expires inside the test."""

WORKER: str = """
import asyncio
import signal
import sys
import time

from redis.asyncio import Redis

from tempest_workers.queue import MessageBroker, RedisDedupStore
from tests.queue.test_dedup_live import CLAIM_TTL_SECONDS, channel_of


async def main() -> None:
    amqp_url, redis_url, kind, suffix = sys.argv[1:]
    mq = MessageBroker.rabbitmq(amqp_url, graceful_timeout=1, logger=None)
    client = Redis.from_url(redis_url)
    mq.deduplicate(RedisDedupStore(client), claim_ttl_seconds=CLAIM_TTL_SECONDS)

    @mq.on(channel_of(kind, suffix))
    async def handle(body: str) -> None:
        print("running", flush=True)
        await asyncio.sleep(600)

    stopped = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stopped.set)
    async with mq.lifespan():
        print("ready", flush=True)
        await stopped.wait()
    await client.aclose()


asyncio.run(main())
"""
"""A consumer in a process of its own, whose handler never ends by itself."""


def channel_of(kind: str, suffix: str) -> str | QueueSpec | RetryTopology:
    """Build one of the three queues a message can come back to.

    Args:
        kind (str): ``plain``, ``dead-letter`` or ``retry-chain``.
        suffix (str): Makes the names unique to one case.

    Returns:
        str | QueueSpec | RetryTopology: What ``on`` subscribes to.
    """
    if kind == "plain":
        return f"plain.{suffix}"
    if kind == "dead-letter":
        return QueueSpec(
            f"dead-letter.{suffix}",
            dead_letter=DeadLetterSpec(
                exchange=f"dlx.{suffix}",
                routing_key=f"dead-letter.{suffix}",
                queue=f"dead-letter.{suffix}.dlq",
            ),
        )
    return retry_queues(
        f"retry-chain.{suffix}",
        ConsumerRetryPolicy(max_attempts=3, delay_ms=300),
        retry_exchange=f"retry.{suffix}",
        main_exchange=f"main.{suffix}",
        dead_exchange=f"dead.{suffix}",
    )


@pytest_asyncio.fixture
async def redis_client(redis_url: str) -> AsyncIterator[Redis]:
    """Open a client for the dedup store of the test's own consumers.

    Args:
        redis_url (str): The Redis of this module.

    Yields:
        Redis: The client.
    """
    async with Redis.from_url(redis_url) as client:
        yield client


async def _messages_left(amqp_url: str, prefix: str) -> dict[str, int]:
    """Count what is ready in every queue a case may have left a message in.

    Args:
        amqp_url (str): The broker URL.
        prefix (str): The name of the consumed queue.

    Returns:
        dict[str, int]: Ready messages by queue, for the queues that exist.
    """
    left: dict[str, int] = {}
    async with await aio_pika.connect(amqp_url) as connection:
        for name in (prefix, f"{prefix}.dlq", f"{prefix}.retry", f"{prefix}.dead"):
            channel = await connection.channel()
            try:
                queue = await channel.declare_queue(name, passive=True)
            except ChannelNotFoundEntity:
                continue
            left[name] = queue.declaration_result.message_count or 0
    return left


@pytest.mark.parametrize(
    "how", [signal.SIGKILL, signal.SIGTERM], ids=lambda how: how.name
)
@pytest.mark.parametrize("kind", ["plain", "dead-letter", "retry-chain"])
async def test_a_message_outlives_the_worker_that_was_running_it(
    amqp_url: str, redis_url: str, redis_client: Redis, kind: str, how: signal.Signals
) -> None:
    """The next worker runs it, whichever queue it came back to.

    ``SIGKILL`` leaves the claim behind, so the copy waits for it to expire;
    ``SIGTERM`` cancels the handler, which releases it.
    """
    suffix = uuid4().hex[:8]
    name = f"{kind}.{suffix}"
    worker = subprocess.Popen(
        [sys.executable, "-c", WORKER, amqp_url, redis_url, kind, suffix],
        stdout=subprocess.PIPE,
        text=True,
        env=os.environ,
    )
    runs: list[str] = []
    try:
        assert worker.stdout is not None
        assert await asyncio.to_thread(worker.stdout.readline) == "ready\n"
        sender = MessageBroker.rabbitmq(amqp_url, logger=None)
        async with sender.lifespan():
            await sender.publish(name, "order-1")
        assert await asyncio.to_thread(worker.stdout.readline) == "running\n"
        worker.send_signal(how)
        await asyncio.to_thread(worker.wait, 30)

        successor = MessageBroker.rabbitmq(amqp_url, logger=None)
        successor.deduplicate(
            RedisDedupStore(redis_client), claim_ttl_seconds=CLAIM_TTL_SECONDS
        )

        @successor.on(channel_of(kind, suffix))
        async def handle(body: str) -> None:
            runs.append(body)

        async with successor.lifespan():
            assert await wait_until(lambda: bool(runs), timeout=CLAIM_TTL_SECONDS + 5)
            await asyncio.sleep(1)
    finally:
        worker.kill()
        worker.communicate()

    assert runs == ["order-1"]
    assert set((await _messages_left(amqp_url, name)).values()) == {0}


async def test_a_copy_waits_for_a_handler_that_outlasts_its_claim(
    amqp_url: str, redis_client: Redis
) -> None:
    """The renewals keep one claim, and the second replica skips its copy."""
    queue = f"slow.{uuid4().hex[:8]}"
    runs: list[str] = []

    def replica() -> MessageBroker:
        """Build one replica that takes a message at a time.

        Returns:
            MessageBroker: The replica, not yet connected.
        """
        mq = MessageBroker.rabbitmq(amqp_url, prefetch=1, logger=None)
        mq.deduplicate(RedisDedupStore(redis_client), claim_ttl_seconds=1)

        @mq.on(queue)
        async def handle(body: str) -> None:
            runs.append(body)
            await asyncio.sleep(3)

        return mq

    first, second = replica(), replica()
    async with first.lifespan(), second.lifespan():
        await first.publish(queue, "order-1", message_id="order-1")
        await first.publish(queue, "order-1", message_id="order-1")
        await asyncio.sleep(5)

    assert runs == ["order-1"]
    assert await _messages_left(amqp_url, queue) == {queue: 0}


async def test_no_message_is_lost_while_the_dedup_redis_is_down(amqp_url: str) -> None:
    """They wait for the store instead of failing before the handler ran.

    The queue has no dead letter, so a rejected message is gone for good. The
    Redis is one of this test alone, because it is stopped halfway.
    """
    queue = f"store-down.{uuid4().hex[:8]}"
    total = 200
    runs: list[int] = []
    with _containers.running(
        _containers.REDIS_IMAGE, 6379, ready=_containers.REDIS_READY, options=[]
    ) as (name, port):
        async with Redis.from_url(f"redis://127.0.0.1:{port}/0") as client:
            mq = MessageBroker.rabbitmq(amqp_url, prefetch=20, logger=None)
            mq.deduplicate(RedisDedupStore(client), claim_ttl_seconds=CLAIM_TTL_SECONDS)

            @mq.on(queue)
            async def handle(body: int) -> None:
                runs.append(body)
                await asyncio.sleep(0.05)

            async with mq.lifespan():
                for number in range(total // 2):
                    await mq.publish(queue, number)
                assert await wait_until(lambda: len(runs) >= 20)
                await asyncio.to_thread(
                    subprocess.run,
                    ["docker", "stop", "-t", "1", name],
                    capture_output=True,
                    check=True,
                )
                for number in range(total // 2, total):
                    await mq.publish(queue, number)
                await asyncio.sleep(2)
                assert len(set(runs)) <= total // 2
                await asyncio.to_thread(
                    subprocess.run,
                    ["docker", "start", name],
                    capture_output=True,
                    check=True,
                )
                await wait_until(lambda: len(set(runs)) == total, timeout=15)

    lost = set(range(total)) - set(runs)
    assert len(lost) == 0
    assert await _messages_left(amqp_url, queue) == {queue: 0}


async def test_a_waiting_copy_takes_a_place_in_the_prefetch(
    amqp_url: str, redis_client: Redis
) -> None:
    """With a prefetch of two, one slow message and its copy stop the queue."""
    queue = f"places.{uuid4().hex[:8]}"
    started: dict[str, float] = {}
    mq = MessageBroker.rabbitmq(amqp_url, prefetch=2, logger=None)
    mq.deduplicate(RedisDedupStore(redis_client))

    @mq.on(queue)
    async def handle(body: str) -> None:
        started[body] = time.monotonic()
        await asyncio.sleep(3 if body == "slow" else 0)

    async with mq.lifespan():
        await mq.publish(queue, "slow", message_id=f"{queue}.slow")
        await mq.publish(queue, "slow", message_id=f"{queue}.slow")
        await mq.publish(queue, "next", message_id=f"{queue}.next")
        assert await wait_until(lambda: "next" in started, timeout=10)

    assert started["next"] - started["slow"] >= 3
