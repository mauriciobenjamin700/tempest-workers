---
description: "TaskQueue: hand a function to another process, with a typed result, call a task by its name, and the recipe for each subject."
---

# Background tasks

`TaskQueue` hands a function to another process:

```python
import asyncio

from tempest_workers.tasks import TaskQueue

tq: TaskQueue = TaskQueue.memory()


@tq.task(name="math:add")
async def add(a: int, b: int) -> int:
    """Add two numbers in a worker."""
    return a + b


async def main() -> None:
    """Enqueue a call and read its result."""
    async with tq.lifespan():
        handle = await add.enqueue(2, 3)
        result = await handle.wait_result()
        print(result.return_value)  # 5


asyncio.run(main())
```

`add.enqueue(2, 3)` sent the call, and `wait_result()` waited for it. To send
and move on, `enqueue` is enough.

`TaskQueue.memory()` runs everything in this process, with no broker. In
production, use `TaskQueue.redis(url)`, `TaskQueue.rabbitmq(url)` or
`TaskQueue.from_settings(settings)`, and start the worker in a process of its
own ([Production](recipes/production.md)).

## Calling it by name

The service that sends does not have to import the task's module, nor its
dependencies. The name is enough:

```python
import asyncio

from tempest_workers.tasks import TaskQueue

tq: TaskQueue = TaskQueue.memory()


@tq.task(name="reports:build")
async def build(month: str) -> str:
    """Build one report."""
    return f"report of {month}"


async def main() -> None:
    """Send the call by name, as another service would."""
    async with tq.lifespan():
        handle = await tq.enqueue_by_name("reports:build", "2026-12")
        result = await handle.wait_result()
        print(result.return_value)  # report of 2026-12


asyncio.run(main())
```

In the service that sends, the queue is the same and the task does not appear.
Its `RetryPolicy` still applies, because the worker is what applies it
(`tests/tasks/test_enqueue_by_name_live.py`).

On Redis and RabbitMQ the send does not check the name. If it is wrong, the
worker is what finds out: see
[A task the worker does not know](recipes/tasks-reliability.md#a-task-the-worker-does-not-know).

## Each subject in its own recipe

| To | Read |
| --- | --- |
| try again, know what failed for good, cancel, show the progress | [Task reliability](recipes/tasks-reliability.md) |
| limit how many jobs each user has in the queue | [Limit per owner](recipes/slots.md) |
| run at a time of day or every so often | [Periodic tasks](recipes/periodic.md) |
| the worker and the scheduler up, healthcheck, metrics | [Production](recipes/production.md) |

## Recap

- `@tq.task`, `await task.enqueue(...)`, `await handle.wait_result()`.
- `tq.enqueue_by_name(name, ...)` to call without importing.
- Before going to production, register a sink for what fails:
  [Task reliability](recipes/tasks-reliability.md).
- [Full reference](reference/tasks.md).
