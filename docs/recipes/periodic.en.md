---
description: "Tasks by interval and by cron, who sends when there are two replicas, and what the scheduler misses or repeats on a restart."
---

# Periodic tasks

`@tq.interval` and `@tq.cron` put a task on the clock:

```python
import asyncio

from tempest_workers.tasks import TaskQueue

tq: TaskQueue = TaskQueue.memory()
runs: list[str] = []


@tq.interval(seconds=1)
async def refresh_rates() -> None:
    """Fetch the exchange rates again."""
    runs.append("rates")


async def main() -> None:
    """Keep the scheduler running for two and a half seconds."""
    async with tq.lifespan(scheduler=True):
        await asyncio.sleep(2.5)
    print(len(runs) >= 2)  # True


asyncio.run(main())
```

What happened:

- `tq.lifespan(scheduler=True)` connected the queue and started the scheduler,
  which sent the task every second.
- The scheduler only **sends**. The worker is what runs it. With
  `TaskQueue.memory()` the worker is this process; with Redis or RabbitMQ,
  start one ([Production](production.md)). Without a worker, the messages pile
  up in the queue.

## At a time of day, with cron

```python
from tempest_workers.tasks import (
    CronOffsetEnum,
    TaskQueue,
    WeekdayEnum,
    daily,
    every_n_minutes,
    monthly,
    weekdays,
    weekly,
)

tq: TaskQueue = TaskQueue.redis("redis://localhost:6379/0")


@tq.cron(daily(hour=3), cron_offset=CronOffsetEnum.BRASILIA)
async def close_day() -> None:
    """Close yesterday's books, at three in the morning in Brasília."""


print(daily(hour=3))  # 0 3 * * *
print(every_n_minutes(15))  # */15 * * * *
print(weekdays(hour=8, minute=30))  # 30 8 * * MON-FRI
print(weekly(WeekdayEnum.MON, hour=9))  # 0 9 * * MON
print(monthly(day=1, hour=6))  # 0 6 1 * *
```

- The functions return the five-field expression. Writing the expression
  yourself works too: `@tq.cron("*/15 * * * *")`.
- Without `cron_offset`, the time is in UTC. `CronOffsetEnum` has the time
  zones of Brazil: `BRASILIA`, `FERNANDO_DE_NORONHA`, `MANAUS` and `ACRE`.
- An expression that would never match (`"60 * * * *"`) raises `ValueError` on
  the decorator's line, and not in the middle of the night.

`tests/tasks/test_cron.py` measures the three.

## Two replicas

Start the service twice, each replica with `tq.lifespan(scheduler=True)`, and
each time still goes out only once. The replicas compete for a mark in Redis:
the one that has it sends, and the others wait.

With `TaskQueue.redis(url)` there is nothing to configure, because the mark
lives in the same Redis. RabbitMQ has nowhere to keep it, and
`lifespan(scheduler=True)` raises `ValueError` until you name a Redis:

```python
import asyncio

from tempest_workers.tasks import RedisSchedulerLock, TaskQueue

tq: TaskQueue = TaskQueue.rabbitmq("amqp://guest:guest@localhost:5672/")


async def serve(stop: asyncio.Event) -> None:
    """Run one replica of the service, scheduler included."""
    lock = RedisSchedulerLock.from_url(
        "redis://localhost:6379/0", name="billing:scheduler"
    )
    async with tq.lifespan(scheduler=True, scheduler_lock=lock):
        await stop.wait()
```

| What happens | Who sends |
| --- | --- |
| two replicas are up | one of them |
| the sender stops cleanly | it gives the mark back, and another takes over within 10 seconds |
| the sender is killed | another takes over when the mark expires, within 40 seconds |
| Redis goes down | nobody, until it is back |
| the scheduler loop dies with an error | it logs the error and gives the mark back; another takes over, or it starts again |

`tests/tasks/test_scheduler_lease.py` and `test_scheduler_lease_live.py`
measure the first four rows, the fourth with Redis down for a few seconds;
`TestALoopThatDies` measures the last one. The mark
lasts 30 seconds and is renewed every 10. Change it with `lease_ttl_seconds=`
or, if you passed a `RedisSchedulerLock`, with its `ttl_seconds=`: the renewals
follow the shorter of the two (`TestAShortLeaseOfTheCaller`).

!!! warning "Two services on the same Redis"
    The default name of the mark is the same for every service. If two of them
    share a Redis, one never sends. Give each one a name:
    `tq.lifespan(scheduler=True, lease_name="billing:scheduler")`.

## In a process of its own

The scheduler also runs alone, with `taskiq scheduler`. The module and the
command are in [Production](production.md).

That process does not compete for the mark, so keep **only one**. Two of them
send each time twice (`test_two_scheduler_processes_send_every_tick_twice`).

## What is missed and what repeats

The scheduler keeps in memory what it already sent, and it does not look back:

| Situation | What happens |
| --- | --- |
| no scheduler is up during the cron's minute | that time does not run, not even later |
| the scheduler restarts within the cron's minute | the same time is sent again |
| the scheduler starts, with an `interval` | the task runs at once, whatever the interval |

`tests/tasks/test_scheduler_ticks.py` measures the three rows.

For what is missed, write the task to process **everything that is pending**,
and not only today's: the next run makes up for the previous one.

For what repeats, the task knows which time it was sent for:

```python
import asyncio
from datetime import UTC, datetime

from taskiq import Context, TaskiqDepends

from tempest_workers.tasks import SCHEDULED_FOR_LABEL, TaskQueue, every_minute

tq: TaskQueue = TaskQueue.memory()


@tq.cron(every_minute())
async def close_minute(context: Context = TaskiqDepends()) -> None:
    """Close the minute this run is for."""
    due = float(context.message.labels[SCHEDULED_FOR_LABEL])
    print(datetime.fromtimestamp(due, UTC).second)  # 0


async def main() -> None:
    """Run the scheduler long enough to send the current minute."""
    async with tq.lifespan(scheduler=True):
        await asyncio.sleep(1.5)


asyncio.run(main())
```

`SCHEDULED_FOR_LABEL` carries the scheduled instant, in seconds. Both copies of
the same time have the same value: write it as a unique key next to the effect,
as in [Repeated delivery](dedup.md#the-effect-can-still-repeat).

The label exists only in what the scheduler sends. `close_minute.enqueue()`,
called by hand, does not carry it, and neither does the first send of an
`interval`: in those cases use `labels.get(SCHEDULED_FOR_LABEL)`.

!!! tip "Once a day is cron"
    `interval` counts from the start of the process. With one deploy a day,
    `@tq.interval(seconds=86_400)` runs on the deploy, and not at the time you
    wanted. Use `daily(hour=3)`.

## Recap

- `@tq.interval` and `@tq.cron` declare; the scheduler sends; the worker runs.
- `tq.lifespan(scheduler=True)` may run in every replica: only one sends.
- `taskiq scheduler` is a single process.
- A time can be missed or repeated on a restart: process what is pending and
  use `SCHEDULED_FOR_LABEL` as a key.
