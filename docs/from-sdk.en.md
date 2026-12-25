---
description: "What moved from tempest-fastapi-sdk to tempest-workers, what stayed there, and what changes in the behaviour."
---

# Coming from tempest-fastapi-sdk

The names are the same; the package changes:

| Before | Now |
| --- | --- |
| `tempest_fastapi_sdk.queue` | `tempest_workers.queue` |
| `tempest_fastapi_sdk.tasks` | `tempest_workers.tasks` |
| `tempest_fastapi_sdk.alerts.AlertingDeadLetterSink` | `tempest_workers.alerts` |

## What stayed in the SDK

- `JobStore`, `BaseJobModel`, `make_job_model` and the rest of `tasks/jobs.py`.
- `DbDeadLetterSink`, `BaseDeadLetterModel` and the admin screens, with the
  `TaskInfo` and `task_inventory` they use.
- `TaskIQSettings` and `KafkaSettings`. Here `from_settings` and
  `kafka_from_settings` take any object with the same fields
  (`TaskIQSettingsLike`, `KafkaSettingsLike`). The checks of those mixins stayed
  with them: with an object of your own, an empty `TASKIQ_BROKER_URL` in
  production does not stop the service from starting, and the tasks run in the
  memory of the process, with a warning in the log. Kafka TLS and SASL are not
  checked either. In a service that uses the SDK, keep passing its classes.
- `.lifespan_dependency`, the FastAPI shortcut. Here use `lifespan()`.

## What changes in the queues

Compared with `tempest-fastapi-sdk` 1.9.0:

- **The copy waits.** With `deduplicate()`, a copy that arrives while the first
  delivery is still running waits for its outcome, instead of raising
  `ConcurrentDeliveryError`. While it waits, it takes a place in the `prefetch`.
- **`claim_ttl_seconds=60`** is new in `deduplicate()`: how long the mark of a
  message being handled lasts without being renewed. The worker renews it, so
  the client of `RedisDedupStore` needs the `EVAL` command. A store of your own
  without `renew()` still raises `ConcurrentDeliveryError`
  ([Repeated delivery](recipes/dedup.md#more-than-one-replica)).
- **A function that blocks the event loop for more than 60 seconds** loses the
  mark, and the copy runs at the same time. In the SDK the mark lasted 24 hours.
  Change the limit with `claim_ttl_seconds`.
- **When migrating, give the store another `prefix`.** The mark an SDK worker
  left when it died lasts 24 hours, and the copy would wait all that time. With
  `RedisDedupStore(client, prefix="billing:dedup:")` it runs at once. The price:
  what the SDK marked as done is not seen either, and such a copy runs again
  (`test_a_mark_left_by_the_sdk_waits_for_another_prefix`).
- **A deduplication Redis that is down discards no message.** The message waits
  for Redis to come back. In the SDK each one counted as a failure of the
  function, and went to the dead queue or was gone
  ([Repeated delivery](recipes/dedup.md#more-than-one-replica)).
- **`dead_letter(sink)` works on the four transports.** On Kafka, NATS and Redis
  the sink is called on every failure
  ([Retry and dead queue](recipes/topology.md#outside-rabbitmq)).
- **With `NACK_ON_ERROR` on RabbitMQ, the sink is no longer called.** The message
  comes back at once, so no failure is the last. In the SDK it was called on
  every round: 3297 times in 2 seconds, in one measurement.
- **A deleted dead queue loses no message.** The message stays in the
  `retry_queues` chain, with an error in the log. In the SDK it was acknowledged
  while being in no queue
  ([Retry and dead queue](recipes/topology.md#trying-again-after-a-wait)).
- **The names in metrics and traces.** On Kafka and NATS, the `channel` label
  and the name of the span are the topic and the subject
  (`tests/queue/test_kafka_nats_channel.py`). `messaging.system` tells which
  transport it is (`tests/queue/test_tracing.py`). Check your dashboards.
- **An unreadable header does not fail the message.** With `enable_tracing()`, a
  `traceparent` that is not text is ignored. So is the request id, when it is
  not text, has a line break or another control character, or is longer than 1024
  characters. In the SDK the function did not even run, or got the id as it came
  (`tests/queue/test_tracing.py`).
- **A new `status` in `queue_messages_total`.** A handler stopped by the shutdown
  counts as `cancelled`, and no longer as `ok`. `duplicate` is the copy that
  waited and was skipped
  ([Measuring the consumer](queue.md#measuring-the-consumer)).

## What changes in the tasks

- **`AsyncTaskScheduler(broker, manage_broker=False)`** uses a broker that
  another manager of the process already opens and closes.
  `tq.lifespan(scheduler=True)` does it by itself: the broker opens and closes
  once, and each `on_startup` runs once
  (`tests/tasks/test_scheduler_resilience.py`).
- **The scheduler stops when it cannot reach the Redis** that holds the mark of
  who sends, and comes back with it by itself
  ([Periodic tasks](recipes/periodic.md#two-replicas)).
- **A smaller `ttl_seconds` in your `RedisSchedulerLock` is enough.** The
  renewals now follow it. In the SDK you had to lower `lease_ttl_seconds` too, or
  two replicas sent at the same time (`tests/tasks/test_scheduler_lease.py`).
- **`dead_letter(sink)` looks at who will run the call again.** A task with a
  `RetryPolicy`, without `enable_retries()`, reaches the sink on its first
  failure ([Task reliability](recipes/tasks-reliability.md)).
- **What `TaskMetrics` counts as an error.** Every attempt that runs out of time
  counts, even one that will be repeated: `error` in Prometheus and `timeout` in
  the `MetricSink`. `Context.requeue()` is not an error
  (`tests/tasks/test_observability.py`).
- **An unreadable label does not hold the message.** A time or a count that
  cannot be read counts as absent. In the SDK, ten such messages stopped the
  RabbitMQ worker (`tests/tasks/test_corrupted_labels.py`).

## What changes in both

- **`connect()` can be repeated.** When it fails, it closes what it opened and
  raises the error. Calling it again starts over, until the server is up
  (`tests/queue/test_failed_connect_live.py`).
- **A refused value goes neither to the trace nor to the log.** A pydantic error
  quotes the value it refused. The span of the consume and the warning about an
  unreadable message now show only the field and the reason
  (`tests/queue/test_tracing.py`, `tests/tasks/test_undeliverable.py`). The
  `dead_letter` sink still gets the whole exception.
- The loggers are named `tempest_workers.queue`, `tempest_workers.tasks` and
  `tempest_workers.alerts`.
- The alert's `redact_exception` defaults to `safe_exc_info` from
  `tempest-common`: see the warning in [alerts](alerts.md).
