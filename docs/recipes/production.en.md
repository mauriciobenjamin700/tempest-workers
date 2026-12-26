---
description: "The worker, the scheduler and the consumer as processes: how they stop, how the container knows they are alive, and what to measure."
---

# Production

In development everything runs in one process. In production there are three:
the worker, which runs tasks; the scheduler, which sends the periodic ones; and
the consumer, which handles the messages of the queue.

The processes of this page run against Redis 7 and RabbitMQ 4 in
`tests/test_production_recipe_live.py`, which measures what it says about them.

## The worker and the scheduler

```python title="app/tasks.py"
import os

from taskiq import AsyncBroker, TaskiqScheduler

from tempest_workers.tasks import TaskQueue, daily

tq: TaskQueue = TaskQueue.redis(os.environ.get("REDIS_URL", "redis://localhost:6379/0"))


@tq.cron(daily(hour=3))
async def close_day() -> None:
    """Close yesterday's books."""


broker: AsyncBroker = tq.broker
scheduler: TaskiqScheduler = tq.scheduler
```

```console
$ taskiq worker app.tasks:broker --workers 1
$ taskiq scheduler app.tasks:scheduler
```

- `broker` and `scheduler` are names of the module because the command only
  takes `module:name`. With `app.tasks:tq.broker` each worker dies with
  `AttributeError`, and the command goes on starting others.
- Start as many workers as you like, and only one scheduler
  ([Periodic tasks](periodic.md#in-a-process-of-its-own)).
- `--workers 1` puts one process in each container. The default of TaskIQ 0.13
  is 2.

## Stopping without losing a task

| The worker gets | The task that is running |
| --- | --- |
| `SIGTERM` | finishes, and only then the process exits |
| `SIGTERM`, with `--wait-tasks-timeout 30`, and the task takes longer | is abandoned, and runs again in another worker |
| `SIGKILL` | runs again: at once on RabbitMQ; on Redis, after `idle_timeout` and only when another message arrives |

`tests/tasks/test_worker_signals_live.py` measures the three rows. Since a task
may run again, its effect must not repeat: see
[Repeated delivery](dedup.md#the-effect-can-still-repeat).

`docker stop` sends `SIGTERM`, waits 10 seconds and sends `SIGKILL`. Raise the
wait (`stop_grace_period` in Compose) above your longest task.

The scheduler only obeys `SIGINT` (TaskIQ 0.13). In a container it ignores
`SIGTERM`, and Docker kills it at the end of the wait, without running
`tq.on_shutdown`. Ask for the other signal, with `stop_signal: SIGINT`.

## The consumer

```python title="app/consumer.py"
# docs-example: skip (consumes from a live RabbitMQ until SIGTERM)
import asyncio
import os
import signal

from tempest_workers.queue import MessageBroker

mq: MessageBroker = MessageBroker.rabbitmq(
    os.environ["RABBITMQ_URL"], prefetch=10, graceful_timeout=60
)


@mq.on("orders.paid")
async def charge(event: dict[str, int]) -> None:
    """Handle one paid order."""


async def main() -> None:
    """Consume until the process is asked to stop."""
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    async with mq.lifespan():
        await stop.wait()


asyncio.run(main())
```

!!! note "This block does not run with the other examples"
    It consumes until it gets a `SIGTERM`. The test at the top of the page runs it.

- `add_signal_handler` makes the process obey: it stops receiving, waits for the
  functions that are running and exits. Without it, in a container, the process
  ignores `SIGTERM` until it is killed.
- `graceful_timeout=60` is how long it waits; the default of FastStream 0.7 is
  15 seconds. A function that takes longer is interrupted, and its message goes
  back to the queue.
- With RabbitMQ down, `mq.lifespan()` raises. Let the process exit and the
  orchestrator start it again, or repeat `mq.connect()`: it starts over
  (`tests/queue/test_failed_connect_live.py`).

## Knowing whether it is alive

The worker and the scheduler have no HTTP port for a healthcheck. They write
the time to a file, and a command checks its age:

```python
from datetime import timedelta

from tempest_workers.tasks import TaskQueue

tq: TaskQueue = TaskQueue.redis("redis://localhost:6379/0")
tq.enable_heartbeat(
    worker_file="/tmp/worker.heartbeat",
    scheduler_file="/tmp/scheduler.heartbeat",
    every=timedelta(seconds=30),
)
```

```yaml title="compose.yaml"
services:
  worker:
    build: .
    command: taskiq worker app.tasks:broker --workers 1
    stop_grace_period: 2m
    healthcheck:
      test: ["CMD", "python", "-m", "tempest_workers.tasks.heartbeat",
             "/tmp/worker.heartbeat", "--max-age", "90"]
      interval: 30s
      start_period: 30s
  scheduler:
    build: .
    command: taskiq scheduler app.tasks:scheduler
    stop_signal: SIGINT
```

- Use three times the period in `--max-age`. The scheduler takes the same
  `healthcheck`, with `/tmp/scheduler.heartbeat`.
- The event loop is what writes. Slow synchronous code inside an `async` task
  blocks it, and the file gets old: that is the stuck worker you want to find.

!!! warning "Docker does not restart an `unhealthy` container"
    `restart:` answers to a process that exits, and not to the healthcheck. The
    stuck container stays up, marked `unhealthy`: create an alert for that
    state. On Kubernetes, use the same command in a `livenessProbe`.

## Measuring the wait and the delay

Each process measures its own part, so each one opens its own port:

```python title="app/tasks.py"
from prometheus_client import CollectorRegistry, start_http_server

from tempest_workers.tasks import TaskMetrics, TaskQueue

registry: CollectorRegistry = CollectorRegistry()
tq: TaskQueue = TaskQueue.redis("redis://localhost:6379/0")
tq.enable_metrics(
    TaskMetrics(registry=registry, measure_wait=True, measure_schedule_delay=True)
)


@tq.on_startup(scope="both")
def expose_metrics() -> None:
    """Serve the metrics of this process, worker or scheduler."""
    start_http_server(9100, registry=registry)
```

| Metric | Process | What it tells |
| --- | --- | --- |
| `tasks_runs_total` | worker | how many ran, by `status` |
| `tasks_duration_seconds` | worker | how long they took |
| `tasks_wait_seconds` | worker | from the send to the start: rises when workers are missing |
| `tasks_schedule_delay_seconds` | scheduler | from the scheduled time to the send |

- `scope="both"` runs the function in the scheduler too.
- One process per container: with `--workers 2`, the second one cannot open the
  port, and TaskIQ restarts it over and over.
- The consumer measures with `QueueMetrics`
  ([Message queues](../queue.md#measuring-the-consumer)). The size of the task
  queue comes from `QueueBacklogProbe` ([reference](../reference/tasks.md)).
  With `history=True`, each reading also goes to the sink's `record()`, to keep the
  mean and the peak per window; there the value is the reading, not milliseconds.

## Following a message

`mq.enable_tracing()` creates an OpenTelemetry span for each consumed message,
tied to whoever published it. It needs the `otel` extra. The extra brings only the
API; what records and sends the spans is the OpenTelemetry SDK, which the example
uses:

```bash
uv add "tempest-workers[queue,otel]" opentelemetry-sdk
```

```python
import asyncio

from faststream.rabbit import RabbitBroker, TestRabbitBroker
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from tempest_workers.queue import MessageBroker

spans: InMemorySpanExporter = InMemorySpanExporter()
provider: TracerProvider = TracerProvider()
provider.add_span_processor(SimpleSpanProcessor(spans))
trace.set_tracer_provider(provider)

broker: RabbitBroker = RabbitBroker("amqp://guest:guest@localhost:5672/", logger=None)
mq: MessageBroker = MessageBroker(broker)
mq.enable_tracing()


@mq.on("orders.paid")
async def charge(event: dict[str, int]) -> None:
    """Handle one paid order."""


async def main() -> None:
    """Publish from inside the span of a request."""
    async with TestRabbitBroker(broker), mq.lifespan():
        with trace.get_tracer("web").start_as_current_span("POST /orders"):
            await mq.publish("orders.paid", {"order_id": 7})


asyncio.run(main())
by_name = {span.name: span for span in spans.get_finished_spans()}
request, consumed = by_name["POST /orders"], by_name["orders.paid process"]
print(consumed.links[0].context.trace_id == request.context.trace_id)  # True
```

The consumer's span has a **link** to the request's, and is not its child: the
message may run much later. The `x-request-id` travels too, and
`tempest_common.context.get_request_id()` returns it inside the function.
`tests/queue/test_tracing.py` measures both.

## Recap

- One container for each process, with `--workers 1` and a single scheduler.
- The worker finishes the task before it exits: give it more time than your
  longest task, and give the scheduler `stop_signal: SIGINT`.
- `tq.enable_heartbeat` with the healthcheck, and an alert for `unhealthy`.
- `tasks_wait_seconds` says when workers are missing; `mq.enable_tracing()`
  ties the message to the request.
