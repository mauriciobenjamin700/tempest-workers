"""A claim lasts as long as the worker that made it, and no longer.

The mark of a message in progress used to live as long as the mark of a
finished one, a day by default, and a delivery that met it was rejected. So a
worker killed inside a handler left a message nobody could run: on a queue
without a dead letter the broker discarded the copy, on a plain dead-letter
queue it was parked without a retry. ``test_dedup_live.py`` kills real workers;
these cases pin the pieces.
"""

from __future__ import annotations

import asyncio
import time
from types import SimpleNamespace
from typing import Any

import fakeredis.aioredis as fakeredis
import pytest

from tempest_workers.queue import (
    ConcurrentDeliveryError,
    DedupStateEnum,
    MemoryDedupStore,
    RedisDedupStore,
    RenewableDedupStore,
)
from tempest_workers.queue import dedup as dedup_module
from tempest_workers.queue.dedup import DONE, IN_FLIGHT, make_dedup_middleware

MESSAGE: SimpleNamespace = SimpleNamespace(message_id="m-1", correlation_id=None)
"""What the middleware reads of a FastStream message."""


@pytest.fixture(autouse=True)
def quick_polls(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make a waiting copy ask every 10 ms instead of every second.

    Args:
        monkeypatch (pytest.MonkeyPatch): Restores the interval.
    """
    monkeypatch.setattr(dedup_module, "_WAIT_POLL_SECONDS", 0.01)


def _deliver(middleware: Any, handler: Any) -> asyncio.Task[Any]:
    """Deliver the message once, in a task of its own.

    Args:
        middleware (Any): The dedup middleware class.
        handler (Any): The async handler.

    Returns:
        asyncio.Task[Any]: The delivery.
    """
    from faststream._internal.context.repository import ContextRepo

    built = middleware(MESSAGE, context=ContextRepo())
    return asyncio.create_task(built.consume_scope(handler, MESSAGE))


class _Handler:
    """A handler that starts, waits to be let go, and ends as told."""

    def __init__(self, *, fail: bool = False) -> None:
        """Start with no run.

        Args:
            fail (bool): Whether a run ends in an error.
        """
        self.runs: int = 0
        self.fail: bool = fail
        self.started: asyncio.Event = asyncio.Event()
        self.let_go: asyncio.Event = asyncio.Event()

    async def __call__(self, _: Any) -> str:
        """Run until let go.

        Returns:
            str: A marker value.

        Raises:
            ValueError: When configured to fail.
        """
        self.runs += 1
        self.started.set()
        await self.let_go.wait()
        if self.fail:
            raise ValueError("handler bug")
        return "ran"


class TestACopyOfAMessageInProgress:
    """It waits for the outcome, because acking or rejecting may lose it."""

    async def test_it_is_skipped_once_the_first_finishes(self) -> None:
        middleware = make_dedup_middleware(MemoryDedupStore())
        first, second = _Handler(), _Handler()
        running = _deliver(middleware, first)
        await first.started.wait()
        copy = _deliver(middleware, second)
        await asyncio.sleep(0.05)
        assert not copy.done()

        first.let_go.set()
        assert await running == "ran"
        assert await copy is None
        assert (first.runs, second.runs) == (1, 0)

    async def test_it_runs_when_the_first_fails(self) -> None:
        middleware = make_dedup_middleware(MemoryDedupStore())
        first, second = _Handler(fail=True), _Handler()
        running = _deliver(middleware, first)
        await first.started.wait()
        copy = _deliver(middleware, second)
        first.let_go.set()
        second.let_go.set()

        with pytest.raises(ValueError, match="handler bug"):
            await running
        assert await copy == "ran"

    async def test_it_runs_when_the_first_is_cancelled(self) -> None:
        """A shutdown cancels the handler, and that is not an ``Exception``."""
        store = MemoryDedupStore()
        middleware = make_dedup_middleware(store)
        first, second = _Handler(), _Handler()
        running = _deliver(middleware, first)
        await first.started.wait()
        running.cancel()

        with pytest.raises(asyncio.CancelledError):
            await running
        assert store.entries == {}
        second.let_go.set()
        assert await _deliver(middleware, second) == "ran"

    async def test_it_runs_once_the_claim_of_a_dead_worker_expires(self) -> None:
        """Nobody renews it, so it lasts the claim TTL and not the mark's."""
        store = MemoryDedupStore()
        assert await store.claim("m-1", ttl_seconds=1) is DedupStateEnum.NEW
        handler = _Handler()
        handler.let_go.set()

        copy = _deliver(make_dedup_middleware(store, claim_ttl_seconds=1), handler)
        await asyncio.sleep(0.2)
        assert handler.runs == 0
        assert await asyncio.wait_for(copy, 3) == "ran"


class TestTheClaimWhileTheHandlerRuns:
    """Short, and renewed for as long as somebody is there to renew it."""

    async def test_a_handler_may_outlast_the_claim_ttl(self) -> None:
        middleware = make_dedup_middleware(MemoryDedupStore(), claim_ttl_seconds=1)
        first, second = _Handler(), _Handler()
        running = _deliver(middleware, first)
        await first.started.wait()
        copy = _deliver(middleware, second)
        await asyncio.sleep(1.5)
        assert (copy.done(), second.runs) == (False, 0)

        first.let_go.set()
        assert await running == "ran"
        assert await copy is None

    async def test_the_claim_is_short_and_the_mark_is_long(self) -> None:
        client = fakeredis.FakeRedis()
        middleware = make_dedup_middleware(
            RedisDedupStore(client), ttl_seconds=600, claim_ttl_seconds=20
        )
        handler = _Handler()
        running = _deliver(middleware, handler)
        await handler.started.wait()
        assert 0 < await client.ttl("tempest:dedup:m-1") <= 20

        handler.let_go.set()
        await running
        assert await client.get("tempest:dedup:m-1") == DONE.encode()
        assert 20 < await client.ttl("tempest:dedup:m-1") <= 600

    async def test_a_store_that_cannot_release_does_not_hide_the_failure(
        self,
    ) -> None:
        """The claim expires by itself; the handler's error must get out."""

        class Broken(MemoryDedupStore):
            """A store that is gone by the time the handler ends."""

            async def release(self, key: str) -> None:
                """Fail.

                Args:
                    key (str): Ignored.

                Raises:
                    ConnectionError: Always.
                """
                raise ConnectionError("redis is gone")

        handler = _Handler(fail=True)
        handler.let_go.set()
        with pytest.raises(ValueError, match="handler bug"):
            await _deliver(make_dedup_middleware(Broken()), handler)

    async def test_a_renewal_that_fails_is_tried_again(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """One bad answer from the store does not cost the claim."""

        class Flaky(MemoryDedupStore):
            """A store whose first renewal is lost."""

            asked: int = 0

            async def renew(self, key: str, *, ttl_seconds: int) -> None:
                """Fail once, then renew.

                Args:
                    key (str): The message id.
                    ttl_seconds (int): How long the claim lives.

                Raises:
                    ConnectionError: The first time.
                """
                self.asked += 1
                if self.asked == 1:
                    raise ConnectionError("redis blinked")
                await super().renew(key, ttl_seconds=ttl_seconds)

        store = Flaky()
        handler = _Handler()
        running = _deliver(make_dedup_middleware(store, claim_ttl_seconds=1), handler)
        await asyncio.sleep(1.5)
        assert await store.claim("m-1", ttl_seconds=1) is DedupStateEnum.IN_FLIGHT
        assert caplog.messages == ["could not renew the claim on message 'm-1'"]

        handler.let_go.set()
        assert await running == "ran"

    def test_a_claim_that_never_lives_is_refused(self) -> None:
        with pytest.raises(ValueError, match="claim_ttl_seconds"):
            make_dedup_middleware(MemoryDedupStore(), claim_ttl_seconds=0)


class TestRenew:
    """It moves the expiry of a claim, and touches nothing else."""

    async def test_redis_extends_a_claim_and_never_creates_one(self) -> None:
        client = fakeredis.FakeRedis()
        store = RedisDedupStore(client)
        await store.renew("gone", ttl_seconds=60)
        assert await client.exists("tempest:dedup:gone") == 0

        await store.claim("k", ttl_seconds=5)
        await store.renew("k", ttl_seconds=60)
        assert await client.get("tempest:dedup:k") == IN_FLIGHT.encode()
        assert await client.ttl("tempest:dedup:k") > 5

    async def test_redis_leaves_a_finished_message_alone(self) -> None:
        """A late renewal must not shorten the memory of a done message."""
        client = fakeredis.FakeRedis()
        store = RedisDedupStore(client)
        await store.complete("k", ttl_seconds=600)
        await store.renew("k", ttl_seconds=5)
        assert await client.get("tempest:dedup:k") == DONE.encode()
        assert await client.ttl("tempest:dedup:k") > 5

    async def test_memory_extends_a_claim_and_never_creates_one(self) -> None:
        store = MemoryDedupStore()
        await store.renew("gone", ttl_seconds=60)
        assert store.entries == {}

        await store.claim("k", ttl_seconds=5)
        before = store.entries["k"][1]
        await store.renew("k", ttl_seconds=60)
        assert store.entries["k"][0] == IN_FLIGHT
        assert store.entries["k"][1] > before

    async def test_memory_leaves_a_finished_message_alone(self) -> None:
        store = MemoryDedupStore()
        await store.complete("k", ttl_seconds=5)
        before = store.entries["k"]
        await store.renew("k", ttl_seconds=60)
        assert store.entries["k"] == before

    def test_both_stores_renew(self) -> None:
        assert isinstance(MemoryDedupStore(), RenewableDedupStore)
        assert isinstance(RedisDedupStore(fakeredis.FakeRedis()), RenewableDedupStore)


class TestAClaimReleasedWhileItIsRead:
    """``SET NX`` lost, and the key was gone by the ``GET``."""

    async def test_it_is_claimed_again_and_not_read_as_done(self) -> None:
        """Reading it as done would acknowledge a message that failed."""

        class ReleasedInBetween(fakeredis.FakeRedis):
            """A client whose first ``GET`` finds the key just deleted."""

            reads: int = 0

            async def get(self, name: Any) -> Any:
                """Delete the key before the first read.

                Args:
                    name (Any): The key.

                Returns:
                    Any: What is left under it.
                """
                self.reads += 1
                if self.reads == 1:
                    await self.delete(name)
                return await super().get(name)

        store = RedisDedupStore(ReleasedInBetween())
        await store.claim("k", ttl_seconds=60)
        assert await store.claim("k", ttl_seconds=60) is DedupStateEnum.NEW


class TestAStoreThatCannotRenew:
    """The three calls of ``DedupStore`` are still enough."""

    async def test_the_copy_is_rejected_and_the_claim_lasts_the_mark(self) -> None:
        """Waiting for a claim that may live a day would hold the queue."""

        class ThreeCalls:
            """A store written against ``DedupStore`` alone."""

            def __init__(self) -> None:
                """Wrap a table."""
                self.inner: MemoryDedupStore = MemoryDedupStore()
                self.claimed_for: list[int] = []

            async def claim(self, key: str, *, ttl_seconds: int) -> DedupStateEnum:
                """Claim.

                Args:
                    key (str): The id.
                    ttl_seconds (int): Kept, to see what was asked.

                Returns:
                    DedupStateEnum: The prior state.
                """
                self.claimed_for.append(ttl_seconds)
                return await self.inner.claim(key, ttl_seconds=ttl_seconds)

            async def complete(self, key: str, *, ttl_seconds: int) -> None:
                """Mark done.

                Args:
                    key (str): The id.
                    ttl_seconds (int): How long.
                """
                await self.inner.complete(key, ttl_seconds=ttl_seconds)

            async def release(self, key: str) -> None:
                """Forget.

                Args:
                    key (str): The id.
                """
                await self.inner.release(key)

        store = ThreeCalls()
        middleware = make_dedup_middleware(store, ttl_seconds=600)
        first, second = _Handler(), _Handler()
        running = _deliver(middleware, first)
        await first.started.wait()

        with pytest.raises(ConcurrentDeliveryError, match="m-1"):
            await _deliver(middleware, second)
        first.let_go.set()
        await running
        assert store.claimed_for == [600, 600]


async def test_a_blocked_event_loop_loses_the_claim() -> None:
    """Nothing renews it then, and the copy runs beside the first delivery."""
    store = MemoryDedupStore()

    async def blocks(_: Any) -> DedupStateEnum:
        time.sleep(1.2)
        return await store.claim("m-1", ttl_seconds=1)

    delivery = _deliver(make_dedup_middleware(store, claim_ttl_seconds=1), blocks)
    assert await delivery is DedupStateEnum.NEW


async def test_a_mark_left_by_the_sdk_waits_for_another_prefix() -> None:
    """Its worker claimed for the whole ``ttl_seconds``, and nobody renews it."""
    client = fakeredis.FakeRedis()
    await client.set("tempest:dedup:m-1", IN_FLIGHT, ex=86_400)
    same, other = _Handler(), _Handler()
    same.let_go.set()
    other.let_go.set()

    held = _deliver(make_dedup_middleware(RedisDedupStore(client)), same)
    store = RedisDedupStore(client, prefix="billing:dedup:")
    assert await _deliver(make_dedup_middleware(store), other) == "ran"
    await asyncio.sleep(0.1)
    held.cancel()
    assert (same.runs, other.runs) == (0, 1)
