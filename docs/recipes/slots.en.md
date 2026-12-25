---
description: "OwnerSlotLimiter: how many jobs one user or IP may have in the queue, with one slot per job that expires by itself in Redis."
---

# Limit per owner

An expensive job, such as an export or a transcription, needs a limit per user.
Without one, a single person fills everybody's queue. `OwnerSlotLimiter` counts
in Redis how many jobs each owner has:

```python
import asyncio

from fakeredis import FakeAsyncRedis

from tempest_workers.tasks import OwnerSlotLimiter

slots: OwnerSlotLimiter = OwnerSlotLimiter(FakeAsyncRedis(), limit=2, ttl_seconds=600)


async def main() -> None:
    """Take the two slots of one user, and give one back."""
    first = await slots.acquire("user:7")
    second = await slots.acquire("user:7")
    print(first is not None, second is not None)  # True True
    print(await slots.acquire("user:7"))  # None
    print(await slots.acquire("user:8") is not None)  # True

    if first is not None:
        await slots.release(first)
    print(await slots.acquire("user:7") is not None)  # True


asyncio.run(main())
```

- `acquire(owner)` returns the **token** of the slot, or `None` when the owner
  is at the limit. It does not wait.
- `release(token)` gives that slot back. Calling it twice frees only one.
- The owner is any text of yours. Give users and IPs different shapes:
  `user:7`, `ip:198.51.100.7`.

`FakeAsyncRedis` is the double, so that the example runs here. In production,
pass `redis.asyncio.Redis.from_url(url)`, with the `redis` extra.

## From the request to the worker

Whoever accepts the request takes the slot. Whoever does the work gives it back.
The token travels with the task:

```python
import asyncio

from fakeredis import FakeAsyncRedis

from tempest_workers.tasks import OwnerSlotLimiter, TaskQueue

tq: TaskQueue = TaskQueue.memory()
slots: OwnerSlotLimiter = OwnerSlotLimiter(FakeAsyncRedis(), limit=1, ttl_seconds=600)


@tq.task(name="report:export")
async def export(month: str, slot: str) -> str:
    """Build one report, keeping the slot while it runs."""
    async with slots.hold(slot):
        return f"report of {month}"


async def request_export(user_id: int, month: str) -> str:
    """Accept a report, or say why not."""
    slot = await slots.acquire(f"user:{user_id}")
    if slot is None:
        return "wait for the one that is running"
    try:
        handle = await export.enqueue(month, slot)
    except Exception:
        await slots.release(slot)
        raise
    return str((await handle.wait_result()).return_value)


async def main() -> None:
    """Ask for two reports, one after the other."""
    async with tq.lifespan():
        print(await request_export(7, "2026-11"))  # report of 2026-11
        print(await request_export(7, "2026-12"))  # report of 2026-12


asyncio.run(main())
```

`hold(token)` renews the slot while the block runs, and gives it back at the
end, also when the function fails. The `except` covers a queue that did not
take the task: nobody else would give the slot back.

!!! warning "Tasks that are retried"
    `hold` gives the slot back on every failure, and the next try runs without
    it. If that matters, call `renew(token)` in the task and `release(token)`
    only on the failure that is final, in
    [`tq.dead_letter`](tasks-reliability.md).

## When nobody gives it back

The worker died halfway. Its slot ends by itself, `ttl_seconds` after the last
renewal, and the other slots of the same owner stay as they were.

Pick `ttl_seconds` counting the **wait in the queue** too: the slot starts when
the request is accepted, and is only renewed once the worker starts. A slot
that ended does not come back, because another job may have taken its place.
The job runs anyway, and `hold` says so in the log.

`tests/tasks/test_slots_live.py` measures this on a Redis 7: 200 requests from
four processes for 5 slots give 5 accepted, and a machine whose clock is an hour
ahead counts the same, because the time is the server's.

!!! note "Redis is down"
    `acquire` raises the client's error. Taking the job uncounted or refusing it
    is your service's decision.

## In a table of jobs

If you keep the jobs in a table, keep the token in the row and call `release`
when the job ends. Annotate the dependency as `SlotLimiter`, the `Protocol` with
`acquire`, `renew` and `release`: a test passes a double, with no Redis.

!!! tip "The token stays on the server"
    It holds the owner in clear text. Do not send it to the browser: use the id
    of the job.

## Recap

- `acquire(owner)` on the request; `None` is the refusal.
- `async with slots.hold(token)` in the worker: renews and gives back.
- `ttl_seconds` above the wait in the queue; a forgotten slot ends by itself.
