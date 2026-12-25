"""The scheduler inside a serving process survives a bad lease store.

``lifespan(scheduler=True)`` puts two things in one process: the broker the
application enqueues on, and an election that depends on a Redis which can go
away. Neither may take the other down. These cases pin what happens to the
broker when the lease is lost, and to the schedule when the lease store fails
and comes back. ``test_scheduler_lease_live.py`` repeats both against real
brokers.
"""

from __future__ import annotations

import asyncio
import logging
import time

import pytest

from tempest_workers.tasks import AsyncTaskScheduler, TaskQueue
from tests.tasks.test_scheduler_lease import wait_until

TTL_SECONDS: float = 0.06
"""Lease duration of these cases; the supervisor polls at a third of it."""


class ScriptedLock:
    """A lease that answers from a script, then keeps its last answer.

    Attributes:
        grants (list[bool | Exception]): What each ``acquire`` does: returns
            the value or raises the exception.
        renewals (list[bool | Exception]): The same for ``renew``.
        releases (int): How many times the lease was given up.
    """

    def __init__(
        self,
        grants: list[bool | Exception],
        renewals: list[bool | Exception] | None = None,
    ) -> None:
        """Keep the script.

        Args:
            grants (list[bool | Exception]): The answers of ``acquire``.
            renewals (list[bool | Exception] | None): The answers of
                ``renew``. Always ``True`` when omitted.
        """
        self.grants: list[bool | Exception] = grants
        self.renewals: list[bool | Exception] = renewals or [True]
        self.releases: int = 0

    @staticmethod
    def _next(script: list[bool | Exception]) -> bool:
        """Play the next answer, keeping the last one for good.

        Args:
            script (list[bool | Exception]): The remaining answers.

        Returns:
            bool: The answer.

        Raises:
            Exception: When the script says so.
        """
        answer = script.pop(0) if len(script) > 1 else script[0]
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def acquire(self) -> bool:
        """Play the next ``acquire``.

        Returns:
            bool: The scripted answer.
        """
        return self._next(self.grants)

    async def renew(self) -> bool:
        """Play the next ``renew``.

        Returns:
            bool: The scripted answer.
        """
        return self._next(self.renewals)

    async def release(self) -> None:
        """Count the release."""
        self.releases += 1


def _running_loops() -> int:
    """Return how many scheduler loops run in this process.

    Returns:
        int: Pending tasks with the scheduler loop's name.
    """
    return sum(
        task.get_name() == "tempest-workers.tasks.scheduler" and not task.done()
        for task in asyncio.all_tasks()
    )


def _recording_queue() -> tuple[TaskQueue, list[str]]:
    """Build an in-memory queue that records its startup and shutdown.

    Returns:
        tuple[TaskQueue, list[str]]: The queue and the shared record.
    """
    queue = TaskQueue.memory()
    events: list[str] = []
    queue.on_startup(lambda: events.append("up"))
    queue.on_shutdown(lambda: events.append("down"))
    return queue, events


class TestTheBrokerBelongsToTheQueue:
    """The scheduler of a queue uses the broker; it does not own it."""

    async def test_scheduling_starts_and_stops_the_broker_once(self) -> None:
        """A second startup ran every hook again and leaked a connection."""
        queue, events = _recording_queue()

        async with queue.lifespan(scheduler=True):
            assert events == ["up"]
        assert events == ["up", "down"]

    async def test_losing_the_lease_leaves_the_broker_open(self) -> None:
        """The process goes on serving, so it has to go on enqueuing."""
        queue, events = _recording_queue()
        ran: list[int] = []

        @queue.task(name="work")
        async def work(number: int) -> None:
            ran.append(number)

        lock = ScriptedLock([True, False], renewals=[False])
        async with queue.lifespan(
            scheduler=True, scheduler_lock=lock, lease_ttl_seconds=TTL_SECONDS
        ):
            assert await wait_until(lambda: _running_loops() == 1)
            assert await wait_until(lambda: _running_loops() == 0)
            assert events == ["up"]
            await (await work.enqueue(7)).wait_result()
        assert ran == [7]
        assert events == ["up", "down"]

    async def test_a_scheduler_on_its_own_still_starts_its_broker(self) -> None:
        """Without a queue around it, nothing else would."""
        queue, events = _recording_queue()

        async with AsyncTaskScheduler(queue.broker).lifespan():
            assert events == ["up"]
        assert events == ["up", "down"]


class TestALeaseStoreThatFails:
    """An outage costs the ticks it covers, not the schedule."""

    async def test_a_standby_keeps_asking(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """One failed ``acquire`` used to end the supervisor for good."""
        refused = ConnectionError("redis is restarting")
        lock = ScriptedLock([refused, refused, True])
        queue = TaskQueue.memory()

        with caplog.at_level(logging.WARNING, logger="tempest_workers.tasks"):
            async with queue.lifespan(
                scheduler=True, scheduler_lock=lock, lease_ttl_seconds=TTL_SECONDS
            ):
                assert await wait_until(lambda: _running_loops() == 1)
        said = [record for record in caplog.records if "lease" in record.getMessage()]
        assert len(said) == 1
        assert said[0].exc_info is not None

    async def test_a_leader_stands_down_and_comes_back(self) -> None:
        """A ``renew`` that raises is a lease nobody can vouch for."""
        refused = ConnectionError("redis is restarting")
        lock = ScriptedLock([True, refused, True], renewals=[True, refused, True])
        queue = TaskQueue.memory()

        async with queue.lifespan(
            scheduler=True, scheduler_lock=lock, lease_ttl_seconds=TTL_SECONDS
        ):
            assert await wait_until(lambda: _running_loops() == 1)
            assert await wait_until(lambda: _running_loops() == 0)
            assert await wait_until(lambda: _running_loops() == 1)
        assert _running_loops() == 0

    async def test_a_renewal_that_hangs_stops_the_loop(self) -> None:
        """Waiting for it would outlive the TTL, and another replica starts."""

        class Unreachable(ScriptedLock):
            """A lease behind a network that stopped answering."""

            async def renew(self) -> bool:
                """Never answer.

                Returns:
                    bool: Not reached.
                """
                await asyncio.Event().wait()
                return True

        queue = TaskQueue.memory()
        async with queue.lifespan(
            scheduler=True,
            scheduler_lock=Unreachable([True, False]),
            lease_ttl_seconds=TTL_SECONDS,
        ):
            assert await wait_until(lambda: _running_loops() == 1)
            started = time.monotonic()
            assert await wait_until(lambda: _running_loops() == 0, timeout=5)
            assert time.monotonic() - started < 1

    async def test_a_loop_that_does_not_start_gives_the_lease_back(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Holding it would keep every other replica from scheduling."""
        lock = ScriptedLock([True])
        queue = TaskQueue.memory()
        start = queue.start_scheduler
        attempts: list[int] = []

        async def flaky() -> asyncio.Task[None]:
            attempts.append(lock.releases)
            if len(attempts) == 1:
                raise ConnectionError("a schedule source is down")
            return await start()

        monkeypatch.setattr(queue, "start_scheduler", flaky)
        async with queue.lifespan(
            scheduler=True, scheduler_lock=lock, lease_ttl_seconds=TTL_SECONDS
        ):
            assert await wait_until(lambda: _running_loops() == 1)
        assert attempts == [0, 1]
