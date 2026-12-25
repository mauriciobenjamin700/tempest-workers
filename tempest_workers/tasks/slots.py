"""A cap on how many jobs one owner has queued or running.

An expensive job (a transcription, an export, a generation) needs a limit per
owner, a user or an IP, or one of them fills the queue for everybody. A
counter with ``INCR`` and ``EXPIRE`` almost does it: the expiry is of the
whole counter, so a worker that died without releasing either blocks its
owner until every other job is gone, or takes the count of the live ones with
it.

:class:`OwnerSlotLimiter` keeps one sorted set per owner instead, with one
member per slot and the time it expires as the score. Each slot runs out on
its own, and :meth:`~OwnerSlotLimiter.release` names the slot it gives back.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncGenerator, Awaitable
from contextlib import asynccontextmanager
from typing import Final, Protocol, runtime_checkable
from uuid import uuid4

from tempest_common.lifecycle import run_periodically

logger = logging.getLogger("tempest_workers.tasks")

DEFAULT_SLOT_PREFIX: Final[str] = "tempest:slots:"
"""Namespace of the keys, one per owner."""

_NOW_LUA: Final[str] = """
local time = redis.call("TIME")
local now = time[1] * 1000 + math.floor(time[2] / 1000)
redis.call("ZREMRANGEBYSCORE", KEYS[1], "-inf", now)
"""
"""Read the clock of the server and drop the slots it says are over.

The clock is the server's so that two machines whose clocks disagree still
agree on when a slot ends.
"""

_KEEP_LUA: Final[str] = """
redis.call("ZADD", KEYS[1], now + ARGV[2], ARGV[1])
local last = redis.call("ZREVRANGE", KEYS[1], 0, 0, "WITHSCORES")[2]
redis.call("PEXPIRE", KEYS[1], string.format("%.0f", last - now))
return 1
"""
"""Write one slot, and let the key live as long as its last slot."""

_ACQUIRE_LUA: Final[str] = (
    _NOW_LUA
    + """
if redis.call("ZCARD", KEYS[1]) >= tonumber(ARGV[3]) then
    return 0
end
"""
    + _KEEP_LUA
)

_RENEW_LUA: Final[str] = (
    _NOW_LUA
    + """
if not redis.call("ZSCORE", KEYS[1], ARGV[1]) then
    return 0
end
"""
    + _KEEP_LUA
)


@runtime_checkable
class SlotLimiter(Protocol):
    """What a job store needs from a limiter.

    The store of a service keeps the token next to the job and calls
    :meth:`release` when the job reaches its end. It depends on this, not on
    Redis, so a test hands it a fake.
    """

    async def acquire(self, owner: str, /) -> str | None:
        """Take a slot for ``owner`` without waiting.

        Args:
            owner (str): Who the job belongs to.

        Returns:
            str | None: The token of the slot, or ``None`` when the owner has
            no slot left.
        """
        ...

    async def renew(self, token: str, /) -> bool:
        """Give a slot its whole life again.

        Args:
            token (str): What :meth:`acquire` returned.

        Returns:
            bool: ``False`` when the slot is gone.
        """
        ...

    async def release(self, token: str, /) -> bool:
        """Give a slot back. Must accept a slot that is already gone.

        Args:
            token (str): What :meth:`acquire` returned.

        Returns:
            bool: ``False`` when there was nothing to give back.
        """
        ...


@runtime_checkable
class RedisSlotClient(Protocol):
    """The two methods :class:`OwnerSlotLimiter` needs from a client.

    ``redis.asyncio.Redis`` satisfies this, and so does the async client of
    ``fakeredis``.
    """

    def eval(
        self, script: str, numkeys: int, /, *keys_and_args: str | int
    ) -> Awaitable[object]:
        """Run a Lua script atomically.

        Args:
            script (str): The source.
            numkeys (int): How many of the arguments are keys.
            *keys_and_args (str | int): The keys, then the arguments.

        Returns:
            Awaitable[object]: What the script returned.
        """
        ...

    def zrem(self, name: str, /, *values: str) -> Awaitable[int]:
        """Remove members of a sorted set.

        Args:
            name (str): The key.
            *values (str): The members.

        Returns:
            Awaitable[int]: How many were there.
        """
        ...


class OwnerSlotLimiter:
    """At most ``limit`` jobs at a time for each owner, counted in Redis.

    Taking a slot is one Lua script, so concurrent calls never pass the limit.
    A slot nobody releases runs out ``ttl_seconds`` after it was taken or last
    renewed, by the clock of the Redis server, without touching the others.

    Example:

        >>> import redis.asyncio as redis
        >>> from tempest_workers.tasks import OwnerSlotLimiter
        >>>
        >>> slots: OwnerSlotLimiter = OwnerSlotLimiter(
        ...     redis.Redis.from_url("redis://localhost:6379/0"),
        ...     limit=3,
        ...     ttl_seconds=600,
        ... )

    A Redis that does not answer raises the client's own error: whether a job
    goes in uncounted or is refused then is for the service to say.

    Attributes:
        client (RedisSlotClient): The Redis client.
        limit (int): How many slots each owner has.
        ttl_seconds (float): How long a slot lives without a renewal.
        prefix (str): The namespace of the keys.
    """

    def __init__(
        self,
        client: RedisSlotClient,
        *,
        limit: int,
        ttl_seconds: float,
        prefix: str = DEFAULT_SLOT_PREFIX,
    ) -> None:
        """Wrap a Redis client as a limiter.

        Args:
            client (RedisSlotClient): An async Redis client.
            limit (int): How many jobs one owner may have at a time.
            ttl_seconds (float): How long a slot lives without a renewal.
                Count the wait in the queue too, not only the run: the slot
                starts when the job is accepted.
            prefix (str): Key namespace. Two limits for the same owner, say
                one for exports and one for transcriptions, need one each.

        Raises:
            ValueError: When ``limit`` is below 1, or ``ttl_seconds`` below a
                millisecond.
        """
        if limit < 1:
            raise ValueError(f"limit must be at least 1, got {limit!r}.")
        if ttl_seconds < 0.001:
            raise ValueError(f"ttl_seconds must be positive, got {ttl_seconds!r}.")
        self.client: RedisSlotClient = client
        self.limit: int = limit
        self.ttl_seconds: float = ttl_seconds
        self.prefix: str = prefix

    def _slot(self, token: str) -> tuple[str, str]:
        """Split a token into where the slot is and which one it is.

        Args:
            token (str): What :meth:`acquire` returned.

        Returns:
            tuple[str, str]: The key of the owner and the id of the slot.

        Raises:
            ValueError: When ``token`` did not come from :meth:`acquire`.
        """
        slot, _, owner = token.partition(":")
        if not (slot and owner):
            raise ValueError("not a slot token: pass what acquire() returned.")
        return f"{self.prefix}{owner}", slot

    async def _keep(self, script: str, token: str) -> bool:
        """Run one of the scripts that write a slot.

        Args:
            script (str): The Lua source.
            token (str): The token of the slot.

        Returns:
            bool: Whether the slot was written.
        """
        key, slot = self._slot(token)
        ttl = int(self.ttl_seconds * 1000)
        return await self.client.eval(script, 1, key, slot, ttl, self.limit) == 1

    async def acquire(self, owner: str, /) -> str | None:
        """Take a slot for ``owner`` without waiting.

        Args:
            owner (str): Who the job belongs to: a user id, an IP. Give users
                and IPs their own shape (``user:42``, ``ip:198.51.100.7``) when
                both reach the same limiter.

        Returns:
            str | None: The token of the slot, to keep with the job, or
            ``None`` when ``owner`` already has ``limit`` jobs. The token
            carries ``owner`` in clear text, so keep it on the server.

        Raises:
            ValueError: When ``owner`` is empty: everybody without a name
                would share one limit.
        """
        if not owner:
            raise ValueError("owner must not be empty.")
        token = f"{uuid4().hex}:{owner}"
        return token if await self._keep(_ACQUIRE_LUA, token) else None

    async def renew(self, token: str, /) -> bool:
        """Give the slot ``ttl_seconds`` from now.

        A slot that already ran out is not brought back: another job may have
        taken its place.

        Args:
            token (str): What :meth:`acquire` returned.

        Returns:
            bool: ``False`` when the slot ran out or was released.

        Raises:
            ValueError: When ``token`` did not come from :meth:`acquire`.
        """
        return await self._keep(_RENEW_LUA, token)

    async def release(self, token: str, /) -> bool:
        """Give the slot back. Doing it twice frees one slot, not two.

        Args:
            token (str): What :meth:`acquire` returned.

        Returns:
            bool: ``False`` when the slot had already run out or been
            released.

        Raises:
            ValueError: When ``token`` did not come from :meth:`acquire`.
        """
        key, slot = self._slot(token)
        return await self.client.zrem(key, slot) == 1

    @asynccontextmanager
    async def hold(self, token: str, /) -> AsyncGenerator[None, None]:
        """Renew the slot while the block runs, and release it at the end.

        For the worker, around a job that may outlast ``ttl_seconds``. The
        slot is renewed on entry and then every third of its life. A slot that
        is gone does not stop the job; it is logged once, on entry. A renewal
        that fails is logged and tried again on the next round.

        The slot is released on an exception too. Around a task that will be
        retried, call :meth:`renew` and release on the last failure instead.

        Args:
            token (str): What :meth:`acquire` returned.

        Yields:
            None: While the slot is kept.

        Raises:
            ValueError: When ``token`` did not come from :meth:`acquire`.
        """
        if not await self.renew(token):
            logger.warning("a job started after its slot ran out; raise ttl_seconds")
        try:
            async with run_periodically(
                lambda: self.renew(token),
                every=self.ttl_seconds / 3,
                label="owner slot renewal",
                run_on_start=False,
            ):
                yield
        finally:
            await self.release(token)


__all__: list[str] = [
    "DEFAULT_SLOT_PREFIX",
    "OwnerSlotLimiter",
    "RedisSlotClient",
    "SlotLimiter",
]
