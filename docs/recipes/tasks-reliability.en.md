---
description: "Retries, dead letter, a task the worker does not know, cancelling, progress, and tasks longer than the broker's limit."
---

# Task reliability

A task fails, reaches a worker that does not know it, is cancelled, or takes
too long. One section for each case.

## Trying again, and knowing what failed

```python
import asyncio

from tempest_workers.tasks import DeadLetter, RetryPolicy, TaskQueue

tq: TaskQueue = TaskQueue.memory()
attempts: list[int] = []


async def report(letter: DeadLetter) -> None:
    """Say what failed for good."""
    print(letter.task_name, letter.args, letter.exception)  # charge [7] bank is away


tq.enable_retries()
tq.dead_letter(report)


@tq.task(name="charge", retry=RetryPolicy(max_retries=3))
async def charge(order_id: int) -> None:
    """Charge one order; the bank never answers."""
    attempts.append(order_id)
    raise ConnectionError("bank is away")


async def main() -> None:
    """Enqueue one charge and give the attempts time to run."""
    async with tq.lifespan():
        await charge.enqueue(7)
        await asyncio.sleep(0.5)
    print(len(attempts))  # 3


asyncio.run(main())
```

What happened:

- `enable_retries()` installs what repeats, and `RetryPolicy` says which tasks.
  Without the first, the second does nothing, and the task runs once.
- `max_retries=3` is three runs **in all**, counting the first.
- Only after the last one was `report` called, once. It gets a `DeadLetter`
  with the name, the arguments and the error.

Register both before connecting. `tests/tasks/test_observability.py` measures
the three sentences.

!!! warning "The attempts do not wait"
    The second one starts right after the first: on Redis 7 and on RabbitMQ 4,
    all three fit in less than a second (`tests/tasks/test_retry_live.py`).
    That solves a momentary failure, and not a database that is down for a
    minute. To wait, use a queue with `retry_queues`
    ([Retry and dead queue](topology.md)) or a [periodic task](periodic.md)
    that processes what was left pending.

What reaches the sink:

| What happened | The sink gets |
| --- | --- |
| the last attempt failed | its error |
| the task has a `RetryPolicy`, and `enable_retries()` is missing | the error of the only run |
| the worker does not know the task | `UnknownTaskError`, with the name asked for |
| the body of the message could not be read | a `DeadLetter` with an empty `task_name` |

The last two are measured by `tests/tasks/test_undeliverable.py`. If the sink
itself fails, the worker logs it and goes on. To keep the failures in a table,
with an admin screen, `tempest-fastapi-sdk` has `DbDeadLetterSink`:
[Task reliability and observability](https://mauriciobenjamin700.github.io/tempest-fastapi-sdk/en/recipes/queue-tasks/tasks-reliability/).

## A task the worker does not know

It happens in a deploy: the new version of the service sends `reports:build`,
and the worker that is up is still the old one.

- With `tq.dead_letter(...)`, the message leaves the queue and goes to the
  sink.
- Without it, the message stays pending in the old worker, which says so in the
  log once per name.

!!! warning "On RabbitMQ, always register a sink"
    A pending message takes one of the ten places the worker keeps for what is
    in progress. With ten of them it stops, even for the tasks it knows. The new
    worker, next to it, only gets them when the old one leaves
    (`tests/tasks/test_undeliverable_live.py`).

In both cases nothing runs (`tests/tasks/test_undeliverable.py`,
`tests/tasks/test_enqueue_by_name_live.py`). It is better to avoid it: update
the worker before whoever sends.

## Cancelling

The user clicked "cancel", and the task is already running. `run_cancellable`
runs the work and asks, from time to time, whether to stop:

```python
import asyncio

from tempest_workers.tasks import StageInterruptedError, run_cancellable

cancelled: set[str] = set()


async def render(video: str) -> str:
    """Take a minute to render."""
    await asyncio.sleep(60)
    return f"{video}.mp4"


async def main() -> None:
    """Start a render and cancel it a moment later."""

    async def is_cancelled() -> bool:
        return "video-1" in cancelled

    asyncio.get_running_loop().call_later(0.2, cancelled.add, "video-1")
    try:
        await run_cancellable(
            render("video-1"), interrupted=is_cancelled, poll_seconds=0.1
        )
    except StageInterruptedError:
        print("stopped")  # stopped


asyncio.run(main())
```

- `is_cancelled` is yours: in a service, it reads the job's row in the
  database. The question is asked every 2 seconds, or every `poll_seconds`.
- The work is really interrupted: the coroutine receives `CancelledError`, and
  does not go on running with nobody waiting.
- If `is_cancelled` raises, the work goes on. A database that does not answer
  is not a request to cancel.

`tests/tasks/test_cancellation.py` measures the three. Code running in a thread
does not get the `CancelledError`: pass `stop_event=` and check the event inside
the thread (`test_a_thread_stops_only_through_the_event`).

## Showing progress

A progress bar has to know how long each phase takes. Measure once and
describe it in seconds:

```python
import asyncio
from uuid import UUID, uuid4

from tempest_workers.tasks import PhasePlan, ProgressTracker

PLAN: PhasePlan = PhasePlan.from_seconds({"download": 5, "transcribe": 45})


class Screen:
    """Where the progress goes; a service writes it to the job's row."""

    def __init__(self) -> None:
        """Start with nothing shown."""
        self.shown: list[str] = []

    async def report_progress(
        self, job_id: UUID, *, progress: float, stage: str | None = None
    ) -> bool:
        """Show one update."""
        self.shown.append(f"{stage} {progress:.0%}")
        return True

    async def is_cancelled(self, job_id: UUID) -> bool:
        """Say whether somebody asked to stop."""
        return False


async def transcribe(tracker: ProgressTracker) -> str:
    """Transcribe two pages, reporting each one."""
    for page in (1, 2):
        await tracker.report("transcribe", done=page / 2)
    return "text"


async def main() -> None:
    """Run the two phases of one job."""
    screen = Screen()
    tracker = ProgressTracker(screen, uuid4(), plan=PLAN)
    await tracker.run("download", asyncio.sleep(0))
    await tracker.run("transcribe", transcribe(tracker))
    print(screen.shown[:3])  # ['download 0%', 'transcribe 10%', 'transcribe 55%']


asyncio.run(main())
```

- Each phase takes its share of the bar: `download` goes from 0 to 10%,
  `transcribe` from 10 to 100%.
- `tracker.report` uses the work's own count. Without it, the bar moves with
  the clock and stops a little before the end of the phase, until the phase
  finishes.
- `tracker.run` also asks `is_cancelled`, and raises the same
  `StageInterruptedError`.

`tests/tasks/test_progress.py` measures the three. If you use
`tempest-fastapi-sdk`, its `JobStore` writes the progress and the cancellation
to a table:
[Jobs (long work with status)](https://mauriciobenjamin700.github.io/tempest-fastapi-sdk/en/recipes/jobs/).

## Long tasks

The broker waits a while for the task to be acknowledged. Past that, it
delivers the message again, and cannot tell whether the worker died or is only
slow. The task **runs again in parallel**, with the first one still up:

| Broker | Limit | Default |
| --- | --- | --- |
| Redis | `idle_timeout`, in `TaskQueue.redis` | 10 minutes (taskiq-redis 1.2) |
| RabbitMQ | `consumer_timeout`, in the server's configuration | 30 minutes (RabbitMQ 4) |

`tests/tasks/test_worker_signals_live.py` measures both. Put the limit above
your longest task; on Redis, in milliseconds:

```python
from tempest_workers.tasks import TaskQueue

tq: TaskQueue = TaskQueue.redis("redis://localhost:6379/0", idle_timeout=3_600_000)
```

On Redis this limit is also how long the message of a worker that died waits
for another one. RabbitMQ notices the connection drop and delivers at once.

## Recap

- `enable_retries()` with `RetryPolicy(max_retries=3)`: three runs, with no
  wait between them.
- `tq.dead_letter(sink)` gets what failed for good, what nobody knows and what
  could not be read.
- `run_cancellable` stops the work; `ProgressTracker` shows where it is.
- The broker's limit (`idle_timeout` or `consumer_timeout`) goes above your
  longest task.
