"""How a failing task is retried on a real broker, attempt by attempt.

``test_observability.py`` pins which failure is the last one. Whether there is
any time between the attempts is up to the middleware and to the broker, and
``docs/recipes/tasks-reliability.md`` states the answer: there is none, so the
retries do not outlast an outage.
"""

from __future__ import annotations

import asyncio
import time

import pytest
from taskiq.api import run_receiver_task

from tempest_workers.tasks import DeadLetter, RetryPolicy, TaskQueue
from tests.tasks.test_scheduler_lease import wait_until

pytestmark = pytest.mark.docker


@pytest.mark.parametrize("fixture", ["amqp_url", "redis_url"])
async def test_every_attempt_follows_the_last_one_at_once(
    request: pytest.FixtureRequest, fixture: str
) -> None:
    url: str = request.getfixturevalue(fixture)
    tq = TaskQueue.redis(url) if fixture == "redis_url" else TaskQueue.rabbitmq(url)
    runs: list[float] = []
    letters: list[DeadLetter] = []

    async def keep(letter: DeadLetter) -> None:
        letters.append(letter)

    tq.enable_retries()
    tq.dead_letter(keep)

    @tq.task(name="charge", retry=RetryPolicy(max_retries=3))
    async def charge() -> None:
        runs.append(time.monotonic())
        raise ConnectionError("the gateway is down")

    tq.broker.is_worker_process = True
    async with tq.lifespan():
        receiver = asyncio.create_task(run_receiver_task(tq.broker))
        await charge.enqueue()
        assert await wait_until(lambda: bool(letters), timeout=20)
        await asyncio.sleep(1)
        receiver.cancel()

    assert len(runs) == 3
    assert runs[-1] - runs[0] < 1
    assert [letter.retries for letter in letters] == [3]
