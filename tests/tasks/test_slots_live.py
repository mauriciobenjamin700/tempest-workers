"""``OwnerSlotLimiter`` on a real Redis: the race, and the clock of the server."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context

import pytest
import pytest_asyncio
import redis.asyncio as redis

from tempest_workers.tasks import OwnerSlotLimiter

pytestmark = pytest.mark.docker


@pytest_asyncio.fixture
async def client(redis_url: str) -> AsyncIterator[redis.Redis]:
    """Connect to an empty database.

    Yields:
        redis.Redis: The client.
    """
    async with redis.Redis.from_url(redis_url) as connected:
        await connected.flushdb()
        yield connected


def _race(url: str, attempts: int) -> list[str]:
    """Ask for ``attempts`` slots of one owner at once, in this process.

    Args:
        url (str): The Redis URL.
        attempts (int): How many calls run together.

    Returns:
        list[str]: The tokens granted.
    """

    async def run() -> list[str]:
        async with redis.Redis.from_url(url) as connected:
            slots = OwnerSlotLimiter(connected, limit=5, ttl_seconds=60)
            taken = await asyncio.gather(
                *(slots.acquire("user:7") for _ in range(attempts))
            )
            return [token for token in taken if token is not None]

    return asyncio.run(run())


async def test_four_processes_never_pass_the_limit(
    redis_url: str, client: redis.Redis
) -> None:
    """200 calls from 4 processes, 5 slots; then one release lets one in."""
    loop = asyncio.get_running_loop()
    with ProcessPoolExecutor(4, mp_context=get_context("spawn")) as pool:
        granted = await asyncio.gather(
            *(loop.run_in_executor(pool, _race, redis_url, 50) for _ in range(4))
        )
        tokens = [token for batch in granted for token in batch]
        assert len(tokens) == len(set(tokens)) == 5

        slots = OwnerSlotLimiter(client, limit=5, ttl_seconds=60)
        assert await slots.release(tokens[0])
        again = await asyncio.gather(
            *(loop.run_in_executor(pool, _race, redis_url, 50) for _ in range(4))
        )
    assert sum(len(batch) for batch in again) == 1


async def test_each_slot_runs_out_on_its_own(client: redis.Redis) -> None:
    """The renewed one outlives the forgotten one, and only one place opens."""
    slots = OwnerSlotLimiter(client, limit=2, ttl_seconds=2)
    forgotten = await slots.acquire("user:7")
    kept = await slots.acquire("user:7")
    assert forgotten is not None
    assert kept is not None

    await asyncio.sleep(1.2)
    assert await slots.renew(kept)
    await asyncio.sleep(1.2)

    assert await slots.renew(forgotten) is False
    assert await slots.acquire("user:7") is not None
    assert await slots.acquire("user:7") is None
    assert await slots.release(kept)


async def test_the_key_goes_away_with_its_last_slot(client: redis.Redis) -> None:
    slots = OwnerSlotLimiter(client, limit=2, ttl_seconds=0.5)
    await slots.acquire("user:7")
    assert await client.exists("tempest:slots:user:7")
    await asyncio.sleep(1)
    assert not await client.exists("tempest:slots:user:7")


async def test_a_shorter_slot_does_not_cut_a_longer_one(client: redis.Redis) -> None:
    """Two limiters of one key, during a deploy that changes the TTL."""
    long = OwnerSlotLimiter(client, limit=2, ttl_seconds=60)
    short = OwnerSlotLimiter(client, limit=2, ttl_seconds=0.3)
    token = await long.acquire("user:7")
    assert token is not None
    await short.acquire("user:7")
    await asyncio.sleep(0.6)
    assert await long.renew(token)


async def test_the_clock_is_the_server_s(
    client: redis.Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A machine one hour ahead takes and keeps slots like any other."""
    ahead = time.time() + 3600
    monkeypatch.setattr(time, "time", lambda: ahead)
    slots = OwnerSlotLimiter(client, limit=1, ttl_seconds=60)
    token = await slots.acquire("user:7")
    assert token is not None

    seconds, _ = await client.time()
    score = await client.zscore("tempest:slots:user:7", token.partition(":")[0])
    assert score is not None
    assert 55 < score / 1000 - seconds <= 61
    assert await slots.acquire("user:7") is None


async def test_hold_keeps_the_slot_of_a_job_longer_than_its_life(
    client: redis.Redis,
) -> None:
    slots = OwnerSlotLimiter(client, limit=1, ttl_seconds=1)
    token = await slots.acquire("user:7")
    assert token is not None

    async with slots.hold(token):
        await asyncio.sleep(2.5)
        assert await slots.acquire("user:7") is None

    assert await slots.acquire("user:7") is not None
