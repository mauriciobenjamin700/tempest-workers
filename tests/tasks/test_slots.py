"""``OwnerSlotLimiter`` against ``fakeredis``, which runs the Lua scripts."""

from __future__ import annotations

import asyncio
import logging

import pytest
from fakeredis import FakeAsyncRedis

from tempest_workers.tasks import OwnerSlotLimiter, SlotLimiter


def limiter(
    *, limit: int = 2, ttl_seconds: float = 60, client: FakeAsyncRedis | None = None
) -> OwnerSlotLimiter:
    """Build a limiter over an empty Redis.

    Args:
        limit (int): Slots of each owner.
        ttl_seconds (float): Life of a slot.
        client (FakeAsyncRedis | None): The Redis, a new one when omitted.

    Returns:
        OwnerSlotLimiter: The limiter.
    """
    return OwnerSlotLimiter(
        client or FakeAsyncRedis(), limit=limit, ttl_seconds=ttl_seconds
    )


async def take(slots: OwnerSlotLimiter, owner: str = "user:7") -> str:
    """Take a slot that has to be there.

    Args:
        slots (OwnerSlotLimiter): The limiter.
        owner (str): Who asks.

    Returns:
        str: The token.
    """
    token = await slots.acquire(owner)
    assert token is not None
    return token


async def test_the_one_past_the_limit_is_refused() -> None:
    slots = limiter(limit=2)
    first = await take(slots)
    await take(slots)

    assert await slots.acquire("user:7") is None
    assert await slots.acquire("user:8") is not None
    assert await slots.release(first)
    assert await slots.acquire("user:7") is not None


async def test_releasing_twice_frees_one_slot() -> None:
    slots = limiter(limit=2)
    first = await take(slots)
    await take(slots)

    assert await slots.release(first) is True
    assert await slots.release(first) is False
    await take(slots)
    assert await slots.acquire("user:7") is None


async def test_an_owner_may_have_colons() -> None:
    """An IPv6 address does."""
    slots = limiter(limit=1)
    token = await take(slots, "ip:2001:db8::1")

    assert await slots.renew(token)
    assert await slots.release(token)


async def test_nothing_stays_in_redis_after_the_last_release() -> None:
    client = FakeAsyncRedis()
    slots = limiter(client=client)
    token = await take(slots)
    assert await client.keys() == [b"tempest:slots:user:7"]

    await slots.release(token)
    assert await client.keys() == []


async def test_hold_releases_even_when_the_job_fails() -> None:
    slots = limiter(limit=1)
    token = await take(slots)

    with pytest.raises(RuntimeError, match="boom"):
        async with slots.hold(token):
            assert await slots.acquire("user:7") is None
            raise RuntimeError("boom")

    assert await slots.acquire("user:7") is not None


async def test_hold_runs_the_job_whose_slot_is_gone(
    caplog: pytest.LogCaptureFixture,
) -> None:
    slots = limiter(limit=1)
    token = await take(slots)
    await slots.release(token)

    with caplog.at_level(logging.WARNING, "tempest_workers.tasks"):
        async with slots.hold(token):
            assert await slots.acquire("user:7") is not None

    assert "its slot ran out" in caplog.text
    assert "user:7" not in caplog.text


@pytest.mark.parametrize(
    ("limit", "ttl_seconds"), [(0, 60), (-1, 60), (1, 0), (1, -1), (1, 0.0001)]
)
def test_a_limiter_that_limits_nothing_is_refused(
    limit: int, ttl_seconds: float
) -> None:
    with pytest.raises(ValueError, match="must be"):
        limiter(limit=limit, ttl_seconds=ttl_seconds)


async def test_an_empty_owner_and_a_foreign_token_are_refused() -> None:
    slots = limiter()
    with pytest.raises(ValueError, match="owner must not be empty"):
        await slots.acquire("")
    for call in (slots.renew, slots.release):
        with pytest.raises(ValueError, match="not a slot token"):
            await call("user")


async def test_a_job_store_can_depend_on_the_protocol_alone() -> None:
    """The shape ``tempest-fastapi-sdk`` is to plug its ``JobStore`` into."""

    class Store:
        def __init__(self, slots: SlotLimiter) -> None:
            self.slots = slots
            self.tokens: dict[int, str] = {}

        async def enqueue(self, job: int, owner: str) -> bool:
            token = await self.slots.acquire(owner)
            if token is None:
                return False
            self.tokens[job] = token
            return True

        async def finish(self, job: int) -> None:
            await self.slots.release(self.tokens[job])

    slots = limiter(limit=1)
    assert isinstance(slots, SlotLimiter)
    store = Store(slots)
    assert await asyncio.gather(store.enqueue(1, "a"), store.enqueue(2, "a")) == [
        True,
        False,
    ]
    await store.finish(1)
    assert await store.enqueue(3, "a")
