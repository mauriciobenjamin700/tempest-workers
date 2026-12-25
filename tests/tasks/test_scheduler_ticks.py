"""Which ticks a scheduler sends when it starts, stops and starts again.

TaskIQ's loop remembers what it already sent in memory only, so a restart
forgets it, and it never looks back. ``docs/recipes/periodic.md`` tells the
reader to expect both, and these are the runs behind it: the real loop on a
clock the test sets.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta, tzinfo

import pytest
import taskiq.cli.scheduler.run as scheduler_run
from taskiq import Context, TaskiqDepends

from tempest_workers.tasks import SCHEDULED_FOR_LABEL, TaskQueue, daily

DUE: datetime = datetime(2026, 12, 24, 3, 0, tzinfo=UTC)
"""The minute ``daily(hour=3)`` matches."""


class WallClock:
    """A wall clock the test sets, advancing with the event loop's."""

    def __init__(self) -> None:
        """Start at :data:`DUE`."""
        self.set(DUE)

    def set(self, moment: datetime) -> None:
        """Move the clock.

        Args:
            moment (datetime): What it reads now.
        """
        self._base: datetime = moment
        self._since: float = asyncio.get_running_loop().time()

    def now(self) -> datetime:
        """Return the reading.

        Returns:
            datetime: The current time, in UTC.
        """
        elapsed = asyncio.get_running_loop().time() - self._since
        return self._base + timedelta(seconds=elapsed)


@pytest.fixture
async def clock(monkeypatch: pytest.MonkeyPatch) -> WallClock:
    """Give TaskIQ's loop, and the package's stamp, a clock the test sets.

    Returns:
        WallClock: The clock.
    """
    wall = WallClock()

    class Patched(datetime):
        """``datetime`` whose ``now`` is the test's clock."""

        @classmethod
        def now(cls, tz: tzinfo | None = None) -> datetime:  # type: ignore[override]
            """Return the test's time.

            Args:
                tz (tzinfo | None): The time zone to answer in.

            Returns:
                datetime: The reading.
            """
            return wall.now().astimezone(tz)

    monkeypatch.setattr(scheduler_run, "datetime", Patched)
    return wall


async def _run_scheduler(clock: WallClock, moment: datetime) -> list[tuple[str, float]]:
    """Run one process's worth of scheduler and return what it sent.

    Args:
        clock (WallClock): The patched clock.
        moment (datetime): When the process starts.

    Returns:
        list[tuple[str, float]]: The name of each task and the time it was
        due, ``0.0`` when the message does not say.
    """
    clock.set(moment)
    queue = TaskQueue.memory()
    sent: list[tuple[str, float]] = []

    def note(context: Context) -> None:
        due = float(context.message.labels.get(SCHEDULED_FOR_LABEL) or 0)
        sent.append((context.message.task_name, due))

    @queue.cron(daily(hour=3), name="cron")
    async def nightly(context: Context = TaskiqDepends()) -> None:
        note(context)

    @queue.interval(3600, name="interval")
    async def hourly(context: Context = TaskiqDepends()) -> None:
        note(context)

    queue._ensure_scheduler().scheduler.clock = lambda: clock.now().timestamp()
    async with queue.lifespan(scheduler=True):
        await asyncio.sleep(2.2)
    return sorted(sent)


async def test_a_restart_in_the_same_minute_sends_the_tick_again(
    clock: WallClock,
) -> None:
    """Same tick, same due time: what a task can tell the two runs by."""
    due = DUE.timestamp()

    first = await _run_scheduler(clock, DUE + timedelta(seconds=5))
    second = await _run_scheduler(clock, DUE + timedelta(seconds=40))

    assert ("cron", due) in first
    assert ("cron", due) in second


async def test_a_minute_nobody_scheduled_is_not_made_up_for(clock: WallClock) -> None:
    sent = await _run_scheduler(clock, DUE + timedelta(seconds=62))

    assert [name for name, _ in sent] == ["interval"]


async def test_an_interval_starts_with_a_run(clock: WallClock) -> None:
    """Every start, so a deploy runs the task whatever the interval says."""
    for _ in range(2):
        sent = await _run_scheduler(clock, DUE + timedelta(hours=5))
        assert sent == [("interval", 0.0)]


async def test_a_call_by_hand_has_no_due_time() -> None:
    """Only the scheduler stamps one, so a task has to allow for its absence."""
    queue = TaskQueue.memory()
    labels: list[dict[str, object]] = []

    @queue.cron(daily(hour=3))
    async def nightly(context: Context = TaskiqDepends()) -> None:
        labels.append(context.message.labels)

    async with queue.lifespan():
        await nightly.enqueue()
        await asyncio.sleep(0.2)

    assert len(labels) == 1
    assert SCHEDULED_FOR_LABEL not in labels[0]
