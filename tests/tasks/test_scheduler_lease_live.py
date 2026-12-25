"""One schedule for several replicas, over a real Redis and a real RabbitMQ.

``test_scheduler_lease.py`` elects over ``fakeredis`` and counts loops. Here
the property is read where it matters, in the messages that reach the broker,
and the ways a leader can disappear are the real ones: a killed process, a
Redis that restarts, a lease taken by somebody else.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Literal
from uuid import uuid4

import pytest
from redis.asyncio import Redis

from tempest_workers.tasks import (
    SCHEDULED_FOR_LABEL,
    RedisSchedulerLock,
    TaskQueue,
)
from tests import _containers
from tests.tasks.test_scheduler_lease import wait_until

pytestmark = pytest.mark.docker

LEADER: str = """
import asyncio
import sys

from tempest_workers.tasks import TaskQueue


async def main() -> None:
    queue = TaskQueue.redis(sys.argv[1])
    async with queue.lifespan(
        scheduler=True, lease_name=sys.argv[2], lease_ttl_seconds=float(sys.argv[3])
    ):
        await asyncio.sleep(1)
        print("leading", flush=True)
        await asyncio.sleep(600)


asyncio.run(main())
"""
"""A replica in a process of its own, so it can be killed like one."""

CLI_MODULE: str = """
import os

from tempest_workers.tasks import TaskQueue, every_minute

tq = TaskQueue.redis(os.environ["PROBE_URL"], queue_name=os.environ["PROBE_STREAM"])


@tq.cron(every_minute())
async def tick() -> None:
    pass


scheduler = tq.scheduler
"""
"""What ``taskiq scheduler`` imports. No worker runs the task."""


def _loops() -> int:
    """Return how many scheduler loops run in this process.

    Returns:
        int: Pending tasks with the scheduler loop's name.
    """
    return sum(
        task.get_name() == "tempest-workers.tasks.scheduler" and not task.done()
        for task in asyncio.all_tasks()
    )


def _replica(url: str, stream: str, name: str) -> TaskQueue:
    """Build one replica of a service with a task due every second.

    Args:
        url (str): The Redis URL.
        stream (str): The stream the service sends to.
        name (str): Written on every message, to tell the senders apart.

    Returns:
        TaskQueue: The replica, not yet connected.
    """
    queue = TaskQueue.redis(url, queue_name=stream, results=False)

    @queue.interval(seconds=1, name="tick", replica=name)
    async def tick() -> None:
        """Never runs here: these cases start no worker."""

    return queue


async def _labels(url: str, stream: str, label: str) -> list[str]:
    """Return one label of every message of ``stream``.

    Args:
        url (str): The Redis URL.
        stream (str): The stream to read.
        label (str): The label.

    Returns:
        list[str]: Its value on every entry, oldest first.
    """
    async with Redis.from_url(url) as client:
        entries = await client.xrange(stream)
    return [str(json.loads(fields[b"data"])["labels"][label]) for _, fields in entries]


async def _senders(url: str, stream: str) -> list[str]:
    """Return which replica sent each message of ``stream``.

    Args:
        url (str): The Redis URL.
        stream (str): The stream to read.

    Returns:
        list[str]: The ``replica`` label of every entry, oldest first.
    """
    return await _labels(url, stream, "replica")


@pytest.mark.parametrize(("mode", "replicas"), [(True, 1), ("unlocked", 2)])
async def test_how_many_replicas_send_each_tick(
    redis_url: str, mode: Literal[True, "unlocked"], replicas: int
) -> None:
    """Under the lease one replica sends; ``"unlocked"`` doubles every tick."""
    stream = f"ticks-{uuid4().hex[:8]}"
    first, second = (_replica(redis_url, stream, name) for name in ("a", "b"))

    async with (
        first.lifespan(scheduler=mode, lease_name=f"{stream}:lease"),
        second.lifespan(scheduler=mode, lease_name=f"{stream}:lease"),
    ):
        await asyncio.sleep(4)
    senders = await _senders(redis_url, stream)

    assert len(set(senders)) == replicas
    assert 3 * replicas <= len(senders) <= 5 * replicas


async def test_two_scheduler_processes_send_every_tick_twice(
    redis_url: str, tmp_path: Path
) -> None:
    """``taskiq scheduler`` takes no lease, so there has to be one of it."""
    stream = f"ticks-{uuid4().hex[:8]}"
    (tmp_path / "probe_ticks.py").write_text(CLI_MODULE)
    command = str(Path(sys.executable).with_name("taskiq"))
    processes = [
        subprocess.Popen(
            [command, "scheduler", "probe_ticks:scheduler"],
            cwd=tmp_path,
            env={
                **os.environ,
                "PROBE_URL": redis_url,
                "PROBE_STREAM": stream,
                "PYTHONPATH": str(tmp_path),
            },
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        for _ in range(2)
    ]
    try:
        deadline = time.monotonic() + 75
        copies = 0
        while copies < 2 and time.monotonic() < deadline:
            await asyncio.sleep(0.5)
            due = await _labels(redis_url, stream, SCHEDULED_FOR_LABEL)
            copies = max(Counter(due).values(), default=0)
    finally:
        for process in processes:
            process.kill()
            process.wait()

    assert copies == 2


async def test_a_killed_leader_is_replaced_after_the_ttl(redis_url: str) -> None:
    """``SIGKILL`` releases nothing, so the standby waits the lease out."""
    ttl = 3.0
    lease = f"lease-{uuid4().hex[:8]}"
    leader = subprocess.Popen(
        [sys.executable, "-c", LEADER, redis_url, lease, str(ttl)],
        stdout=subprocess.PIPE,
        text=True,
        env=os.environ,
    )
    try:
        assert leader.stdout is not None
        assert await asyncio.to_thread(leader.stdout.readline) == "leading\n"
        standby = TaskQueue.redis(redis_url)
        async with standby.lifespan(
            scheduler=True, lease_name=lease, lease_ttl_seconds=ttl
        ):
            await asyncio.sleep(0.5)
            assert _loops() == 0
            leader.send_signal(signal.SIGKILL)
            killed_at = time.monotonic()
            assert await wait_until(lambda: _loops() == 1, timeout=ttl * 3)
            assert time.monotonic() - killed_at < ttl + ttl / 3 + 1
    finally:
        leader.kill()
        leader.wait()


async def test_the_schedule_comes_back_after_a_redis_outage() -> None:
    """Both replicas lose the lease store, and one of them schedules again."""
    port = _containers.free_port()
    image, ready = _containers.REDIS_IMAGE, _containers.REDIS_READY
    url = f"redis://127.0.0.1:{port}/0"
    before = _containers.running(image, 6379, ready=ready, host_port=port)
    after = _containers.running(image, 6379, ready=ready, host_port=port)
    first, second = (_replica(url, "ticks", name) for name in ("a", "b"))

    with before:
        contexts = [
            queue.lifespan(scheduler=True, lease_ttl_seconds=3.0)
            for queue in (first, second)
        ]
        for context in contexts:
            await context.__aenter__()
        try:
            assert await wait_until(lambda: _loops() == 1)
        except BaseException:
            for context in contexts:
                await context.__aexit__(None, None, None)
            raise
    try:
        assert await wait_until(lambda: _loops() == 0)
        await asyncio.sleep(3)
        with after:
            assert await wait_until(lambda: _loops() == 1)
            await asyncio.sleep(2)
            assert await _senders(url, "ticks") != []
    finally:
        for context in contexts:
            await context.__aexit__(None, None, None)


async def test_a_replica_that_loses_the_lease_still_enqueues(
    amqp_url: str, redis_url: str
) -> None:
    """The scheduler shares the broker with the application, and leaves it open."""
    import aio_pika

    queue = TaskQueue.rabbitmq(amqp_url)
    lock = RedisSchedulerLock.from_url(redis_url, name="work", ttl_seconds=3.0)

    @queue.task(name="work")
    async def work() -> None:
        """Never runs here: this case starts no worker."""

    async with queue.lifespan(
        scheduler=True, scheduler_lock=lock, lease_ttl_seconds=3.0
    ):
        assert await wait_until(lambda: _loops() == 1)
        async with Redis.from_url(redis_url) as client:
            await client.set(lock.name, "another replica", px=60_000)
        assert await wait_until(lambda: _loops() == 0)
        await work.enqueue()

    async with await aio_pika.connect(amqp_url) as connection:
        channel = await connection.channel()
        declared = await channel.declare_queue("taskiq", passive=True)
        assert declared.declaration_result.message_count == 1
