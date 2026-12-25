"""A dedup store that stops answering costs time, never a message.

The handler had not run when the claim failed, and had already run when the
completion failed. Both used to count as a failure of the handler: with Redis
down, every message of the queue was rejected, which on a queue without a
dead letter discards it.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from tempest_workers.queue import DedupStateEnum, MemoryDedupStore
from tempest_workers.queue import dedup as dedup_module
from tempest_workers.queue.dedup import make_dedup_middleware

MESSAGE: SimpleNamespace = SimpleNamespace(message_id="m-1", correlation_id=None)
"""What the middleware reads of a FastStream message."""


@pytest.fixture(autouse=True)
def quick_polls(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ask the store again every 10 ms instead of every second.

    Args:
        monkeypatch (pytest.MonkeyPatch): Restores the interval.
    """
    monkeypatch.setattr(dedup_module, "_WAIT_POLL_SECONDS", 0.01)


class _Store(MemoryDedupStore):
    """A store that can be taken down, one call at a time."""

    claims_down: bool = False
    completions_down: bool = False

    async def claim(self, key: str, *, ttl_seconds: int) -> DedupStateEnum:
        """Claim, unless claims are down.

        Args:
            key (str): The message id.
            ttl_seconds (int): How long the claim lives.

        Returns:
            DedupStateEnum: The prior state.

        Raises:
            ConnectionError: While claims are down.
        """
        if self.claims_down:
            raise ConnectionError("redis is gone")
        return await super().claim(key, ttl_seconds=ttl_seconds)

    async def complete(self, key: str, *, ttl_seconds: int) -> None:
        """Mark done, unless completions are down.

        Args:
            key (str): The message id.
            ttl_seconds (int): How long the mark lives.

        Raises:
            ConnectionError: While completions are down.
        """
        if self.completions_down:
            raise ConnectionError("redis is gone")
        await super().complete(key, ttl_seconds=ttl_seconds)


class _ThreeCalls:
    """The same store, written against ``DedupStore`` alone: no ``renew``."""

    def __init__(self, inner: _Store) -> None:
        """Wrap ``inner``.

        Args:
            inner (_Store): The store that answers.
        """
        self.claim: Any = inner.claim
        self.complete: Any = inner.complete
        self.release: Any = inner.release


class _Handler:
    """Counts its runs."""

    def __init__(self) -> None:
        """Start with no run."""
        self.runs: int = 0

    async def __call__(self, _: Any) -> str:
        """Record one run.

        Returns:
            str: A marker value.
        """
        self.runs += 1
        return "ran"


def _deliver(store: Any, handler: Any) -> asyncio.Task[Any]:
    """Deliver the message once, in a task of its own.

    Args:
        store (Any): The dedup store.
        handler (Any): The async handler.

    Returns:
        asyncio.Task[Any]: The delivery.
    """
    from faststream._internal.context.repository import ContextRepo

    built: Any = make_dedup_middleware(store)(
        MESSAGE,  # type: ignore[arg-type]
        context=ContextRepo(),
    )
    return asyncio.create_task(built.consume_scope(handler, MESSAGE))


class TestAStoreThatDoesNotAnswerTheClaim:
    """The message waits, unacknowledged, until the store is back."""

    @pytest.mark.parametrize("renewable", [True, False])
    async def test_the_message_runs_once_the_store_is_back(
        self, renewable: bool, caplog: pytest.LogCaptureFixture
    ) -> None:
        store = _Store()
        store.claims_down = True
        handler = _Handler()
        delivery = _deliver(store if renewable else _ThreeCalls(store), handler)
        await asyncio.sleep(0.1)
        assert (delivery.done(), handler.runs) == (False, 0)
        assert caplog.messages == [
            "could not claim message 'm-1'; asking the store until it answers"
        ]

        store.claims_down = False
        assert await asyncio.wait_for(delivery, 2) == "ran"
        assert handler.runs == 1

    async def test_a_shutdown_gives_the_message_back(self) -> None:
        """The cancellation gets out, and the broker offers it again."""
        store = _Store()
        store.claims_down = True
        handler = _Handler()
        delivery = _deliver(store, handler)
        await asyncio.sleep(0.05)
        delivery.cancel()
        with pytest.raises(asyncio.CancelledError):
            await delivery
        assert handler.runs == 0


class TestAStoreThatDoesNotAnswerTheCompletion:
    """The handler ran: failing the message would run it a second time."""

    async def test_the_message_still_ends_well(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        store = _Store()
        store.completions_down = True
        handler = _Handler()
        assert await _deliver(store, handler) == "ran"
        assert handler.runs == 1
        assert caplog.messages == [
            "message 'm-1' was handled, but could not be marked done; "
            "a copy that arrives later runs again"
        ]
