"""Whether a message comes back after the worker that ran it was killed.

``docs/recipes/dedup.md`` says when a queue delivers at least once. The answer
is in when the transport takes a message as delivered: RabbitMQ waits for the
acknowledgement, core NATS and Redis pub/sub have none, and a Kafka group
commits every five seconds whatever the handler did, unless ``AckPolicy.ACK``
says otherwise. So the worker is killed after the first of those commits.
"""

from __future__ import annotations

import asyncio
import subprocess
import sys
from typing import Any
from uuid import uuid4

import pytest
from faststream import AckPolicy

from tempest_workers.queue import MessageBroker, OffsetResetEnum
from tests.tasks.test_scheduler_lease import wait_until

pytestmark = pytest.mark.docker

PAST_THE_COMMIT_SECONDS: float = 7.0
"""Longer than the five seconds between two automatic Kafka commits."""

WORKER: str = """
import asyncio
import sys

from tests.queue.test_killed_worker_live import broker_of, options_of


async def main() -> None:
    kind, url, channel = sys.argv[1:]
    mq = broker_of(kind, url)

    @mq.on(channel, **options_of(kind))
    async def handle(body: str) -> None:
        print("running", flush=True)
        await asyncio.sleep(600)

    async with mq.lifespan():
        await asyncio.sleep(3)
        print("ready", flush=True)
        await asyncio.sleep(600)


asyncio.run(main())
"""
"""A consumer in a process of its own, whose handler never ends by itself."""


def broker_of(kind: str, url: str) -> MessageBroker:
    """Build a facade over the transport of ``kind``.

    Args:
        kind (str): The transport, with the ack policy after a dash.
        url (str): Where its server is.

    Returns:
        MessageBroker: The facade, not yet connected.
    """
    build: dict[str, Any] = {
        "rabbitmq": MessageBroker.rabbitmq,
        "nats": MessageBroker.nats,
        "redis": MessageBroker.redis,
        "kafka": MessageBroker.kafka,
    }
    mq: MessageBroker = build[kind.partition("-")[0]](url, logger=None)
    return mq


def options_of(kind: str) -> dict[str, Any]:
    """Return what :meth:`MessageBroker.on` takes besides the channel.

    Args:
        kind (str): The transport, with the ack policy after a dash.

    Returns:
        dict[str, Any]: A consumer group on Kafka, nothing elsewhere.
    """
    if not kind.startswith("kafka"):
        return {}
    options: dict[str, Any] = {
        "group_id": "billing",
        "auto_offset_reset": OffsetResetEnum.EARLIEST,
    }
    if kind == "kafka-ack":
        options["ack_policy"] = AckPolicy.ACK
    return options


@pytest.mark.parametrize(
    ("kind", "fixture", "comes_back"),
    [
        ("rabbitmq", "amqp_url", True),
        ("nats", "nats_url", False),
        ("redis", "redis_url", False),
        ("kafka", "kafka_servers", False),
        ("kafka-ack", "kafka_servers", True),
    ],
)
async def test_what_the_next_worker_receives(
    request: pytest.FixtureRequest, kind: str, fixture: str, comes_back: bool
) -> None:
    url: str = request.getfixturevalue(fixture)
    channel = f"orders-{uuid4().hex[:8]}"
    worker = subprocess.Popen(
        [sys.executable, "-c", WORKER, kind, url, channel],
        stdout=subprocess.PIPE,
        text=True,
    )
    runs: list[str] = []
    try:
        assert worker.stdout is not None
        assert await asyncio.to_thread(worker.stdout.readline) == "ready\n"
        async with broker_of(kind, url).lifespan() as producer:
            await producer.publish(channel, "o-1")
        assert await asyncio.to_thread(worker.stdout.readline) == "running\n"
        await asyncio.sleep(PAST_THE_COMMIT_SECONDS)
    finally:
        worker.kill()
        worker.communicate()

    successor = broker_of(kind, url)

    @successor.on(channel, **options_of(kind))
    async def handle(body: str) -> None:
        runs.append(body)

    async with successor.lifespan():
        await wait_until(lambda: bool(runs), timeout=20)

    assert runs == (["o-1"] if comes_back else [])
