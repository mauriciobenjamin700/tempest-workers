# tempest-workers

Message queues ([FastStream](https://faststream.ag2.ai/)) and background tasks
([TaskIQ](https://taskiq-python.github.io/)) without a web framework: typed
events, retry topology, dead letters, deduplication, a leased scheduler,
heartbeat files, and queue-wait and lag metrics. No FastAPI, Starlette,
SQLAlchemy or Alembic, so a worker installs only what it runs.

## Install

```bash
uv add "tempest-workers[queue,tasks]"
```

Python 3.12+. The base depends on `pydantic` and `tempest-common`; each
transport is an extra.

| Extra | Installs | For |
| --- | --- | --- |
| `queue` | `faststream[rabbit]` | `MessageBroker.rabbitmq` |
| `queue-kafka` | `faststream[kafka]`, `aiokafka` | `MessageBroker.kafka` |
| `queue-nats` | `faststream[nats]` | `MessageBroker.nats` |
| `queue-redis` | `faststream[redis]` | `MessageBroker.redis` |
| `tasks` | `taskiq`, `taskiq-aio-pika` | `TaskQueue.rabbitmq`, `TaskQueue.memory` |
| `tasks-redis` | `taskiq`, `taskiq-redis` | `TaskQueue.redis` |
| `redis` | `redis` | `RedisSchedulerLock.from_url`, the client of `OwnerSlotLimiter` |
| `prometheus` | `prometheus-client` | `TaskMetrics`, `QueueMetrics` |
| `otel` | `opentelemetry-api` | trace context in the messages |
| `all` | everything above | |

## Example

```python
import asyncio

from tempest_workers.tasks import TaskQueue, daily

tq: TaskQueue = TaskQueue.memory()


@tq.task(name="math:add")
async def add(a: int, b: int) -> int:
    """Add two numbers in a worker."""
    return a + b


@tq.cron(daily(3), name="reports:nightly")
async def nightly() -> None:
    """Run every day at 03:00 UTC."""


async def main() -> None:
    """Enqueue a call and read its result."""
    async with tq.lifespan():
        handle = await add.enqueue(2, 3)
        result = await handle.wait_result()
        print(result.return_value)  # 5


asyncio.run(main())
print(daily(3))  # 0 3 * * *
```

## What is in it

| Subpackage | Main names |
| --- | --- |
| `tempest_workers.queue` | `MessageBroker`, `Publisher`, `Consumer`, `QueueSpec`, `retry_queues`, `MemoryDedupStore`, `RedisDedupStore`, `QueueMetrics` |
| `tempest_workers.tasks` | `TaskQueue`, `TaskDef`, `RetryPolicy`, `DeadLetter`, `RedisSchedulerLock`, `OwnerSlotLimiter`, `HeartbeatLoop`, `QueueBacklogProbe`, `ProgressTracker`, `run_cancellable`, `CronEnum` |
| `tempest_workers.alerts` | `AlertingDeadLetterSink`, `dead_letter_alert` |

The code moved from `tempest-fastapi-sdk`, with the same names. `JobStore`,
`DbDeadLetterSink` and everything else that needs SQLAlchemy stayed there.

## License

MIT
