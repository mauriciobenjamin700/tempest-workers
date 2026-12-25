"""A ``connect()`` that fails closes what it opened, and can be tried again.

TaskIQ leaves a startup that raised as it is. A service that retries until
its broker is up then kept one more connection per try, which
``test_failed_connect_live.py`` counts on a real RabbitMQ. Here the resource
is a double, and the order is what matters: opened, failed, closed, and
opened once more by the try that works.
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from taskiq import AsyncBroker, InMemoryBroker, ScheduledTask, ScheduleSource

from tempest_workers.tasks import (
    AsyncTaskBrokerManager,
    AsyncTaskScheduler,
    TaskQueue,
)

Facade = TaskQueue | AsyncTaskBrokerManager | AsyncTaskScheduler


class FailsOnce(InMemoryBroker):
    """A broker whose server is not ready the first time."""

    def __init__(self) -> None:
        """Start with nothing recorded."""
        super().__init__()
        self.events: list[str] = []

    async def startup(self) -> None:
        """Open, then fail on the first call.

        Raises:
            ConnectionError: On the first call.
        """
        await super().startup()
        self.events.append("open")
        if self.events == ["open"]:
            raise ConnectionError("the broker is starting")

    async def shutdown(self) -> None:
        """Close, and complain about it, as a connection that never opened.

        Raises:
            RuntimeError: Always.
        """
        await super().shutdown()
        self.events.append("close")
        raise RuntimeError("not connected")


@pytest.mark.parametrize(
    "facade", [TaskQueue, AsyncTaskBrokerManager, AsyncTaskScheduler]
)
async def test_the_next_try_starts_over(
    facade: Callable[[AsyncBroker], Facade],
) -> None:
    broker = FailsOnce()
    tasks = facade(broker)

    with pytest.raises(ConnectionError, match="the broker is starting"):
        await tasks.connect()
    assert broker.events == ["open", "close"]
    assert not tasks.is_connected

    await tasks.connect()
    assert broker.events == ["open", "close", "open"]
    assert tasks.is_connected


async def test_a_resource_opened_before_the_failure_is_closed() -> None:
    """The hooks run before the broker connects, so they are part of it."""
    open_now: list[str] = []

    class Database:
        """Something ``resources=`` manages."""

        async def connect(self) -> None:
            """Open."""
            open_now.append("database")

        async def disconnect(self) -> None:
            """Close."""
            open_now.remove("database")

    queue = TaskQueue(FailsOnce())
    queue.use(Database(), scope="client")

    with pytest.raises(ConnectionError):
        await queue.connect()

    assert open_now == []


class _Broker(InMemoryBroker):
    """A broker that records when it opens and closes."""

    def __init__(self, events: list[str]) -> None:
        """Share ``events`` with the schedule sources.

        Args:
            events (list[str]): Where every call is recorded.
        """
        super().__init__()
        self.events: list[str] = events

    async def startup(self) -> None:
        """Open."""
        await super().startup()
        self.events.append("open broker")

    async def shutdown(self) -> None:
        """Close."""
        await super().shutdown()
        self.events.append("close broker")


class _Source(ScheduleSource):
    """A schedule source kept in a server, as a database or Redis is."""

    def __init__(self, name: str, events: list[str], *, failures: int = 0) -> None:
        """Name the source and say how many starts fail.

        Args:
            name (str): What the events call it.
            events (list[str]): Where every call is recorded.
            failures (int): Starts that raise before one works.
        """
        self.name: str = name
        self.events: list[str] = events
        self.failures: int = failures

    async def startup(self) -> None:
        """Open, then fail while there are failures left.

        Raises:
            ConnectionError: While ``failures`` is positive.
        """
        self.events.append(f"open {self.name}")
        if self.failures > 0:
            self.failures -= 1
            raise ConnectionError(f"{self.name} is starting")

    async def shutdown(self) -> None:
        """Close, and complain about it.

        Raises:
            RuntimeError: Always.
        """
        self.events.append(f"close {self.name}")
        raise RuntimeError("not connected")

    async def get_schedules(self) -> list[ScheduledTask]:
        """Return no schedule.

        Returns:
            list[ScheduledTask]: Always empty.
        """
        return []


@pytest.mark.parametrize("manage_broker", [True, False])
async def test_a_schedule_source_that_fails_leaves_nothing_open(
    manage_broker: bool,
) -> None:
    """The broker had already connected, so each try kept one connection."""
    events: list[str] = []
    scheduler = AsyncTaskScheduler(
        _Broker(events),
        sources=[_Source("first", events), _Source("second", events, failures=1)],
        manage_broker=manage_broker,
    )

    with pytest.raises(ConnectionError, match="second is starting"):
        await scheduler.connect()
    managed = ["close broker"] if manage_broker else []
    assert not scheduler.is_connected
    assert [event for event in events if event.startswith("close")] == [
        "close second",
        "close first",
        *managed,
    ]

    events.clear()
    await scheduler.connect()
    assert scheduler.is_connected
    assert not [event for event in events if event.startswith("close")]
