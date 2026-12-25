"""Failure handling for the event path: dead letters, retry, metrics.

The consumer's ack policy is ``REJECT_ON_ERROR``: a handler that raises
issues ``basic.reject`` with ``requeue=False``. That is the right choice
— it avoids a poison message looping forever — but on its own it means a
failed message is **discarded**, with no error surface, no dead queue and
no metric. A bug in one handler silently drops the event that triggered
it.

Three pieces close that, mirroring what
:class:`~tempest_workers.tasks.TaskQueue` already has for background
tasks:

* :func:`make_dead_letter_middleware` hands every terminal failure to a
  :class:`~tempest_workers.tasks.DeadLetterSink` — the **same**
  protocol, sink implementations and admin panel the task path uses, so
  a dead task and a dead event land on one screen.
* :func:`retry_queues` builds the RabbitMQ delayed-retry topology out of
  :class:`~tempest_workers.queue.QueueSpec`, so a transient failure
  is retried by the broker rather than by a loop that dies with the pod.
* :class:`QueueMetrics` publishes consume counts and durations to the
  shared Prometheus registry, because a failure rate nobody can graph is
  a failure rate nobody alerts on.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from tempest_common.metrics import (
    MetricSink,
    outcome_for_exception,
    report_sink_failure,
)

from tempest_workers.queue.dedup import (
    _DELIVERY_NOTE,
    MESSAGE_ID_HEADER,
    ConcurrentDeliveryError,
    _DeliveryNote,
)
from tempest_workers.queue.topology import (
    DeadLetterSpec,
    QueueSpec,
    QueueTypeEnum,
)
from tempest_workers.tasks.observability import (
    DeadLetter,
    DeadLetterSink,
    _label_epoch,
)

if TYPE_CHECKING:
    from collections.abc import Awaitable

    from faststream import BaseMiddleware
    from faststream.message import StreamMessage
    from faststream.types import AsyncFuncAny
    from prometheus_client import CollectorRegistry

PUBLISHED_AT_HEADER: Final[str] = "x-published-at"
"""Header holding the epoch second :meth:`MessageBroker.publish` sent a message.

Written on every publish through
:meth:`~tempest_workers.queue.MessageBroker.publish` (and so through
every :class:`~tempest_workers.queue.Publisher`) on a transport whose
publish takes headers, replacing a value the caller passed. Read by
:class:`QueueMetrics` with ``measure_lag=True``.
"""

RETRY_SUFFIX: Final[str] = ".retry"
"""Suffix of the waiting queue a message sits in between attempts."""

DEAD_SUFFIX: Final[str] = ".dead"
"""Suffix of the terminal queue a message lands in once attempts run out."""

DEFAULT_RETRY_DELAY_MS: Final[int] = 30_000
"""Delay before a failed message is offered to the consumer again.

Thirty seconds is long enough to ride out the failure that dominates this
path — a dependency restarting or briefly rate-limiting — and short
enough that a transient blip does not read as an outage. It is a starting
point, not a measurement: the right value depends on what the handler
calls, which is why it is a parameter.
"""

DEFAULT_MAX_ATTEMPTS: Final[int] = 3
"""How many times a message is delivered before it is given up on."""

DEFAULT_REPLAY_LIMIT: Final[int] = 1000
"""Messages :meth:`~tempest_workers.queue.MessageBroker.replay_dead_letters`
moves per call when no ``limit`` is given.

A bound on one run, not a measurement: enough to drain the backlog of a
consumer that was broken for a while, small enough that replaying into a
consumer that is **still** broken does not spin on the same messages.
"""

DEATH_HEADERS: Final[frozenset[str]] = frozenset(
    {
        "x-death",
        "x-first-death-exchange",
        "x-first-death-queue",
        "x-first-death-reason",
        "x-last-death-exchange",
        "x-last-death-queue",
        "x-last-death-reason",
    },
)
"""Headers RabbitMQ writes when it dead-letters a message.

Measured, not recalled: a message rejected on ``rabbitmq:4-alpine`` comes
out of the dead-letter queue with exactly these ``x-`` headers added, and
``tests/queue/test_fanout_live.py`` (``make test-docker``) fails if a
broker adds one more or one fewer.
"""

EXPIRED_REASON: Final[str] = "expired"
"""``x-death`` reason recorded when a message is dead-lettered by a TTL.

The one reason that is **not** a failed delivery: it is the retry queue's
waiting room emptying itself, which is how the delay is implemented.
"""


@dataclass(frozen=True)
class ConsumerRetryPolicy:
    """How many times to retry a failing consumer, and how long to wait.

    Attributes:
        max_attempts (int): Total deliveries, including the first. ``1``
            disables retrying and sends the first failure straight to the
            dead queue.
        delay_ms (int): Milliseconds a message waits before being offered
            again.
    """

    max_attempts: int = DEFAULT_MAX_ATTEMPTS
    delay_ms: int = DEFAULT_RETRY_DELAY_MS

    def __post_init__(self) -> None:
        """Reject values that would silently disable the policy.

        Raises:
            ValueError: When ``max_attempts`` is below 1 or ``delay_ms``
                is not positive.
        """
        if self.max_attempts < 1:
            raise ValueError(
                f"ConsumerRetryPolicy.max_attempts must be at least 1, "
                f"got {self.max_attempts!r}.",
            )
        if self.delay_ms <= 0:
            raise ValueError(
                f"ConsumerRetryPolicy.delay_ms must be positive, "
                f"got {self.delay_ms!r}.",
            )


@dataclass(frozen=True)
class RetryTopology:
    """The three queues a retried channel needs.

    Carries the exchange names as well as the queues, because the queues
    alone are not a working topology: each has to be **bound** to its
    exchange, and a chain declared without the bindings routes a rejected
    message into an exchange with nothing behind it — where RabbitMQ
    silently drops it. See
    :meth:`~tempest_workers.queue.MessageBroker.declare_retry_topology`.

    Attributes:
        main (QueueSpec): What the consumer subscribes to. Dead-letters
            to the retry exchange when the handler rejects.
        retry (QueueSpec): The waiting room. Holds nothing but a TTL;
            when a message expires it is dead-lettered **back** to the
            main exchange, which is what makes the delay work without a
            plugin.
        dead (QueueSpec): Terminal. Nothing routes out of it — it is read
            by a human, or by the admin panel.
        channel (str): The routing key every binding uses.
        main_exchange (str): Exchange the main queue is bound to.
        retry_exchange (str): Exchange the retry queue is bound to.
        dead_exchange (str): Exchange the dead queue is bound to.
    """

    main: QueueSpec
    retry: QueueSpec
    dead: QueueSpec
    channel: str
    main_exchange: str
    retry_exchange: str
    dead_exchange: str


def retry_queues(
    channel: str,
    policy: ConsumerRetryPolicy | None = None,
    *,
    retry_exchange: str,
    main_exchange: str,
    dead_exchange: str,
    queue_type: QueueTypeEnum = QueueTypeEnum.CLASSIC,
) -> RetryTopology:
    """Build the delayed-retry topology for ``channel``.

    RabbitMQ has no per-message delay of its own. The portable way to get
    one is a pair of queues: the main queue dead-letters a rejected
    message into a **retry queue whose only job is to hold it**, and that
    queue's TTL dead-letters it back to the main exchange when it
    expires. The message therefore reappears at the consumer ``delay_ms``
    later, with the broker doing the waiting — so a worker restart in the
    meantime changes nothing.

    The alternative is the ``rabbitmq_delayed_message_exchange`` plugin,
    which is simpler to declare and **requires the plugin installed** —
    not available on several managed offerings, including the free
    CloudAMQP tier. This builds on stock AMQP instead.

    Args:
        channel (str): The channel the consumer subscribes to.
        policy (ConsumerRetryPolicy | None): Attempts and delay. Defaults
            to :class:`ConsumerRetryPolicy`.
        retry_exchange (str): Exchange the main queue dead-letters to.
        main_exchange (str): Exchange the retry queue returns messages
            to. Must route back to ``channel``.
        dead_exchange (str): Exchange the terminal queue is fed from.
        queue_type (QueueTypeEnum): Queue implementation for all three.

    Returns:
        RetryTopology: The three specs, ready to declare and subscribe.

    Notes:
        ``max_attempts`` is **not** enforced by this topology — AMQP
        counts redeliveries in the ``x-death`` header but will not stop
        on its own. The count is enforced by the consumer middleware
        (:func:`make_dead_letter_middleware`), which reads that header
        and routes to the dead queue once the budget is spent. Declaring
        the topology without installing the middleware yields infinite
        retries, which is why they are documented together.
    """
    effective = policy or ConsumerRetryPolicy()
    return RetryTopology(
        channel=channel,
        main_exchange=main_exchange,
        retry_exchange=retry_exchange,
        dead_exchange=dead_exchange,
        main=QueueSpec(
            name=channel,
            dead_letter=DeadLetterSpec(exchange=retry_exchange),
            queue_type=queue_type,
        ),
        retry=QueueSpec(
            name=f"{channel}{RETRY_SUFFIX}",
            dead_letter=DeadLetterSpec(
                exchange=main_exchange,
                routing_key=channel,
            ),
            message_ttl_ms=effective.delay_ms,
            queue_type=queue_type,
        ),
        dead=QueueSpec(
            name=f"{channel}{DEAD_SUFFIX}",
            dead_letter=None,
            queue_type=queue_type,
        ),
    )


def delivery_attempt(message: object) -> int:
    """Return which delivery this is, counting from 1.

    RabbitMQ records every dead-lettering in the message's ``x-death``
    header, so the number of times a message has already been rejected is
    readable without any state of our own — which matters, because a
    consumer restart must not reset the budget.

    Entries whose ``reason`` is ``"expired"`` are skipped, and that is
    load-bearing rather than a detail. RabbitMQ keeps **one entry per
    (queue, reason) pair**, and the delayed-retry chain dead-letters a
    message twice per round: once out of the main queue (``rejected``)
    and once out of the retry queue when its TTL fires (``expired``).
    Summing every entry therefore advanced the counter by two per retry,
    so a ``max_attempts=3`` policy gave up after two deliveries. An
    expiry is the waiting room emptying itself, not a delivery that
    failed.

    Args:
        message (object): The FastStream message being consumed.

    Returns:
        int: ``1`` on first delivery, ``2`` on the first retry, and so
        on. Falls back to ``1`` when the header is absent or malformed,
        so an unreadable header costs an extra attempt rather than
        dropping the message early.
    """
    headers = getattr(message, "headers", None) or {}
    deaths = headers.get("x-death")
    if not isinstance(deaths, list):
        return 1
    total = 0
    for entry in deaths:
        if not isinstance(entry, dict) or entry.get("reason") == EXPIRED_REASON:
            continue
        count = entry.get("count", 0)
        if isinstance(count, int):
            total += count
    return total + 1


def replay_headers(headers: Mapping[str, Any] | None) -> dict[str, Any]:
    """Copy a dead-lettered message's headers without the death record.

    The record is what :func:`delivery_attempt` counts from. A replayed
    message is a fresh attempt after a fix, so it starts with a fresh
    budget rather than being given up on at its first failure.

    Args:
        headers (Mapping[str, Any] | None): The message headers, or ``None``.

    Returns:
        dict[str, Any]: Every header except :data:`DEATH_HEADERS`.
    """
    return {
        key: value
        for key, value in dict(headers or {}).items()
        if key not in DEATH_HEADERS
    }


def _message_channel(message: object, context: object = None) -> str:
    """Return the channel a message arrived on, for reporting.

    Redis has none of the message attributes: its ``raw_message`` is a
    mapping holding ``channel`` (the pub/sub channel, the list or the
    stream). A pattern subscription reports the subscribed pattern (from
    ``raw_message["pattern"]``), never the concrete channel, which would
    make one metric series per channel.

    RabbitMQ has none of them either, and its ``raw_message.routing_key``
    is the key the publisher chose: behind a ``topic`` or ``headers``
    exchange that is ``orders.created.<id>``, one series per id.
    The queue the subscriber declared (read from ``context`` by
    :func:`_consumed_queue`) is reported instead; the routing key is only
    the fallback when no subscriber queue is known.

    Kafka and NATS are read from the subscriber as well
    (:func:`_logged_channel`).

    Args:
        message (object): The FastStream message.
        context (object): The middleware's FastStream ``ContextRepo``, or
            ``None`` when the caller has none.

    Returns:
        str: The queue/topic/subject name, or ``"unknown"`` when the
        transport does not expose one.
    """
    for attribute in ("queue", "channel", "subject", "topic"):
        value = getattr(message, attribute, None)
        if isinstance(value, str) and value:
            return value
    raw = getattr(message, "raw_message", None)
    if isinstance(raw, Mapping):
        pattern = raw.get("pattern")
        if isinstance(pattern, bytes):
            pattern = pattern.decode(errors="replace")
        routing_key = pattern or raw.get("channel")
    else:
        routing_key = (
            _consumed_queue(context)
            or getattr(raw, "routing_key", None)
            or _logged_channel(message, context)
        )
    return routing_key if isinstance(routing_key, str) and routing_key else "unknown"


def _message_id(message: object) -> str:
    """Return a stable identifier for the message, for reporting.

    The :data:`~tempest_workers.queue.MESSAGE_ID_HEADER` header comes first.
    ``publish`` writes the id there on a transport without the field, and what
    FastStream shows as ``message_id`` of a Kafka record is made of its offset
    and timestamp, which nobody can look up.

    Args:
        message (object): The FastStream message.

    Returns:
        str: The id it was published with, else the broker's message id, or
        ``""`` when absent.
    """
    headers = getattr(message, "headers", None)
    if isinstance(headers, Mapping) and headers.get(MESSAGE_ID_HEADER):
        return str(headers[MESSAGE_ID_HEADER])
    value = getattr(message, "message_id", None)
    return str(value) if value else ""


def _subscriber(context: object) -> object | None:
    """Return the FastStream subscriber the current message is consumed by.

    FastStream enters it into the context as ``handler_`` before any
    middleware runs.

    Args:
        context (object): The middleware's FastStream ``ContextRepo``.

    Returns:
        object | None: The subscriber, or ``None`` outside a consume.
    """
    get_local = getattr(context, "get_local", None)
    if get_local is None:
        return None
    subscriber: object | None = get_local("handler_")
    return subscriber


def _consumed_queue(context: object) -> str | None:
    """Return the name of the queue the current subscriber reads from.

    The queue is read from the consumer itself rather than guessed from
    the routing key — which a fan-out queue bound under the same key
    would share.

    Args:
        context (object): The middleware's FastStream ``ContextRepo``.

    Returns:
        str | None: The queue name, or ``None`` when the transport's
        subscriber has no queue.
    """
    name = getattr(getattr(_subscriber(context), "queue", None), "name", None)
    return name if isinstance(name, str) and name else None


def _log_context(message: object, context: object) -> Mapping[str, object]:
    """Return what FastStream's own log line shows about this consume.

    Args:
        message (object): The FastStream message.
        context (object): The middleware's FastStream ``ContextRepo``.

    Returns:
        Mapping[str, object]: ``topic`` and ``group_id`` on Kafka,
        ``subject``, ``queue`` and ``stream`` on NATS, ``channel`` on Redis.
        Empty when the subscriber describes nothing.
    """
    describe = getattr(_subscriber(context), "get_log_context", None)
    described = describe(message) if callable(describe) else None
    return described if isinstance(described, Mapping) else {}


def _comes_back(message: object, context: object) -> bool:
    """Tell whether a failed message is read again without being republished.

    ``NACK_ON_ERROR`` rewinds a Kafka consumer to the record, and JetStream
    and RabbitMQ deliver the message again. A RabbitMQ message that carries
    ``x-delivery-count`` is on a quorum queue, which discards it once the
    count reaches the delivery limit, so that one may not return. The same
    policy does nothing on core NATS, which has no acknowledgement, and
    leaves an entry of a Redis stream pending until some consumer claims it.

    Args:
        message (object): The FastStream message.
        context (object): The middleware's FastStream ``ContextRepo``.

    Returns:
        bool: ``True`` when the next delivery is on its way.
    """
    policy = getattr(_subscriber(context), "ack_policy", None)
    if getattr(policy, "value", None) != "nack_on_error":
        return False
    if _consumed_queue(context) is not None:
        headers = getattr(message, "headers", None) or {}
        return "x-delivery-count" not in headers
    described = _log_context(message, context)
    return bool(described.get("topic") or described.get("stream"))


def _logged_channel(message: object, context: object) -> str | None:
    """Return the topic or subject FastStream's own log line shows.

    On Kafka it is the topic of the record, or of the first record of a
    batch. On NATS it is the subject as it was subscribed to: a wildcard
    such as ``orders.*`` stays one name, where the concrete subject would
    make one metric series per order.

    Args:
        message (object): The FastStream message.
        context (object): The middleware's FastStream ``ContextRepo``.

    Returns:
        str | None: The name, or ``None`` when the subscriber describes
        neither a topic nor a subject.
    """
    described = _log_context(message, context)
    name = described.get("topic") or described.get("subject")
    return name if isinstance(name, str) else None


def make_dead_letter_middleware(
    sink: DeadLetterSink,
    *,
    max_attempts: int = DEFAULT_MAX_ATTEMPTS,
    route: Callable[[str, StreamMessage[Any]], Awaitable[bool]] | None = None,
    terminal: Callable[[str], bool] | None = None,
) -> type[BaseMiddleware]:
    """Build a FastStream middleware routing terminal failures to ``sink``.

    A failure is terminal on the delivery that exhausts ``max_attempts``,
    or earlier when ``terminal`` reports that the consumed queue never
    delivers a rejected message again. That second case is the common
    one: ``x-death`` only grows when the message comes back to the same
    queue, which only a delayed-retry chain does. On a queue with a plain
    dead-letter queue, or none, the first reject is the last delivery, so
    a budget counted from ``x-death`` is never reached and the sink would
    never run.

    On a terminal failure the middleware hands
    the message to ``route`` first. When ``route`` reports that it
    published the message to a terminal queue, the original is
    **acknowledged** — it is off the retry chain — and only then is the
    sink called, so the sink runs **once** per message. Without that
    step a delayed-retry chain never ends: the reject goes to the main
    queue's dead-letter exchange, which is the retry queue, and the
    message comes back forever.
    :meth:`~tempest_workers.queue.MessageBroker.dead_letter` passes a
    ``route`` that publishes to the chain's ``dead_exchange``.

    When there is no ``route``, or it returns ``False`` (the queue has no known
    chain, or no dead queue took the message), the sink is called on every
    delivery at or past the budget and the exception is re-raised, so the
    broker rejects the message and its own dead-letter setting decides where it
    goes. The handler's exception is re-raised in both cases, so the log,
    tracing and metrics middlewares still see the failure; after an ack the
    broker's reject is a no-op.

    A :class:`~tempest_workers.queue.ConcurrentDeliveryError` is
    re-raised untouched and does **not** consume the budget. It means a
    sibling worker holds the claim on this id, so the copy is rejected to
    be offered again — treating that as a terminal failure would
    dead-letter a message no handler ever ran. FastStream's
    ``AckMessage``/``NackMessage``/``RejectMessage`` pass through as
    well: they are the handler's own instruction, not a failure.

    The record handed over is the same
    :class:`~tempest_workers.tasks.DeadLetter` the task path uses, so
    every existing sink works unchanged and both kinds of failure share
    one admin screen. The mapping is deliberate and worth knowing:
    ``task_name`` carries the **channel**, ``task_id`` the id the message
    was published with, and ``kwargs`` the decoded body under ``"body"``.

    Args:
        sink (DeadLetterSink): Where dead events go.
        max_attempts (int): Deliveries to allow before giving up. Must
            match the :class:`ConsumerRetryPolicy` used to build the
            topology, or the message will keep bouncing.
        route (Callable[[str, StreamMessage[Any]], Awaitable[bool]] | None):
            Called with the consumed queue's name and the message once
            the budget is spent. Returns ``True`` when it moved the
            message to a terminal queue, so the original can be acked.
            When it returns ``False``, or raises, the message is rejected as
            before. The one :class:`~tempest_workers.queue.MessageBroker`
            passes returns ``False`` for a message no queue took, so it is
            never acked without landing somewhere.
        terminal (Callable[[str], bool] | None): Called with the consumed
            queue's name on a failure that has not spent the budget.
            Returns ``True`` when the queue will not deliver the message
            again, so this failure is reported now instead of never. A
            consumer without an AMQP queue (Kafka, NATS, Redis) has no
            ``x-death`` to count from, so there it is not asked: every
            failure is reported. Under ``NACK_ON_ERROR`` on RabbitMQ,
            Kafka and JetStream the message comes back, so it is not asked
            and nothing is reported. ``None`` counts every budget from
            ``x-death``.

    Returns:
        type[BaseMiddleware]: A ``faststream.BaseMiddleware`` subclass to
        add to a broker.

    Raises:
        ImportError: When the ``[queue]`` extra is not installed.
    """
    from tempest_workers.queue._broker_support import _require

    _require("faststream", "queue")
    from faststream import BaseMiddleware
    from faststream.exceptions import HandlerException

    class _DeadLetterMiddleware(BaseMiddleware):
        """Move a terminally-failed consume to the dead queue, then report it."""

        def _is_last_delivery(self, msg: StreamMessage[Any], queue: str | None) -> bool:
            """Tell whether nothing will deliver the failed message again.

            Args:
                msg (StreamMessage[Any]): The message that failed.
                queue (str | None): The AMQP queue it was consumed from, or
                    ``None`` on a transport without one.

            Returns:
                bool: ``True`` to report this failure before the budget is
                spent.
            """
            if terminal is None:
                return False
            if _comes_back(msg, self.context):
                return False
            return True if queue is None else terminal(queue)

        async def consume_scope(
            self,
            call_next: AsyncFuncAny,
            msg: StreamMessage[Any],
        ) -> Any:
            """Run the handler, retiring the message that ends its budget.

            Args:
                call_next (AsyncFuncAny): The next middleware or the handler.
                msg (StreamMessage[Any]): The message being consumed.

            Returns:
                Any: Whatever the handler returned.

            Raises:
                ConcurrentDeliveryError: Re-raised without spending an
                    attempt — a claim held elsewhere is not a failure.
                BaseException: Always re-raised, so the ack policy still
                    settles the message and the broker still routes it.
            """
            try:
                return await call_next(msg)
            except (ConcurrentDeliveryError, HandlerException):
                raise
            except Exception as exc:
                attempt = delivery_attempt(msg)
                queue = _consumed_queue(self.context)
                if attempt < max_attempts and not self._is_last_delivery(msg, queue):
                    raise
                if route is not None and queue is not None and await route(queue, msg):
                    await msg.ack()
                await sink(
                    DeadLetter(
                        task_name=_message_channel(msg, self.context),
                        task_id=_message_id(msg),
                        exception=exc,
                        retries=attempt - 1,
                        kwargs={"body": getattr(msg, "body", None)},
                    ),
                )
                raise

    return _DeadLetterMiddleware


class QueueMetrics:
    """Counters, durations and publish-to-consume lag for consumed messages.

    Mirrors :class:`~tempest_workers.tasks.TaskMetrics` so the event
    path and the task path graph the same way, on the same registry and
    the same ``/metrics`` endpoint:

    * ``queue_messages_total{channel,status}`` — ``status`` is ``ok``,
      ``error``, ``cancelled`` when a shutdown stopped the handler, or
      ``duplicate`` for a delivery
      :meth:`~tempest_workers.queue.MessageBroker.deduplicate` skipped
      after waiting for the one that held the claim, or rejected when the
      store cannot renew one. Its own label keeps a normal dedup outcome
      out of the error rate an alert reads. A copy that arrives when the
      first is already done waits for nothing and counts as ``ok``. A
      timeout is an ``error`` here, and ``timeout`` only in ``sink``.
    * ``queue_message_duration_seconds{channel}`` — handler wall time,
      without the time a copy waited when the metrics are enabled before
      the deduplication.
    * ``queue_message_lag_seconds{channel}`` — with ``measure_lag=True``,
      the time between the publish and the start of the handler, read
      from the :data:`PUBLISHED_AT_HEADER` that
      :meth:`~tempest_workers.queue.MessageBroker.publish` writes. A
      message published by anything else carries no header and records
      no lag. A message that went through a retry queue keeps its header,
      so its lag includes the retry delay.

    Both ends read the wall clock (epoch seconds), because publisher and
    consumer are different processes: clock skew between their machines
    goes into the lag, and a negative difference is recorded as ``0``.

    With ``sink``, every handler run is also recorded under
    ``"queue.<channel>"`` (milliseconds, outcome from the exception; a
    dedup rejection is not recorded there) and every lag under
    ``"queue.lag_ms"`` with label ``channel``.

    Without this, the consumer failure rate is invisible: the message is
    rejected, the broker discards or dead-letters it, and nothing counts.
    """

    def __init__(
        self,
        registry: CollectorRegistry | None = None,
        *,
        sink: MetricSink | None = None,
        prometheus: bool = True,
        measure_lag: bool = False,
        clock: Callable[[], float] = time.time,
    ) -> None:
        """Register the collectors.

        Args:
            registry (CollectorRegistry | None): Registry to register on.
                ``None`` uses ``prometheus_client.REGISTRY``.
            sink (MetricSink | None): Also record each handler run and
                each lag here.
            prometheus (bool): Register the Prometheus collectors.
                ``False`` records into ``sink`` only and does not need the
                ``[prometheus]`` extra.
            measure_lag (bool): Record the publish-to-consume lag.
            clock (Callable[[], float]): Wall clock in epoch seconds, read
                when a message starts being handled. Swap it in tests.

        Raises:
            ValueError: When ``prometheus=False`` and no ``sink`` is given.
            ImportError: When ``prometheus=True`` and the ``[prometheus]``
                extra is missing.
        """
        if not prometheus and sink is None:
            raise ValueError("QueueMetrics(prometheus=False) needs a sink")
        self.sink: MetricSink | None = sink
        self.measure_lag: bool = measure_lag
        self.clock: Callable[[], float] = clock
        self.consumed: Any = None
        self.duration: Any = None
        self.lag: Any = None
        if not prometheus:
            return
        from tempest_workers.queue._broker_support import _require

        prometheus_client = _require("prometheus_client", "prometheus")
        target = registry if registry is not None else prometheus_client.REGISTRY
        self.consumed = prometheus_client.Counter(
            "queue_messages_total",
            "Messages consumed, by channel and outcome.",
            ("channel", "status"),
            registry=target,
        )
        self.duration = prometheus_client.Histogram(
            "queue_message_duration_seconds",
            "Handler wall time per consumed message.",
            ("channel",),
            registry=target,
        )
        if measure_lag:
            self.lag = prometheus_client.Histogram(
                "queue_message_lag_seconds",
                "Time between the publish and the start of the handler.",
                ("channel",),
                registry=target,
            )

    def record_lag(self, channel: str, *, lag_seconds: float) -> None:
        """Record one publish-to-consume lag.

        Args:
            channel (str): The channel the message arrived on.
            lag_seconds (float): Seconds since the publish; negative values
                (clock skew) become ``0``.
        """
        lag_seconds = max(0.0, lag_seconds)
        if self.lag is not None:
            self.lag.labels(channel=channel).observe(lag_seconds)
        sink = self.sink
        if sink is None:
            return
        try:
            sink.record(
                "queue.lag_ms", lag_seconds * 1000.0, labels={"channel": channel}
            )
        except Exception:
            report_sink_failure(sink)

    def record_run(
        self,
        channel: str,
        *,
        status: str,
        duration_seconds: float,
        error: BaseException | None = None,
    ) -> None:
        """Record one handler run.

        Args:
            channel (str): The channel the message arrived on.
            status (str): ``"ok"``, ``"error"``, ``"cancelled"`` or
                ``"duplicate"``.
            duration_seconds (float): Handler wall time.
            error (BaseException | None): What the handler raised, for the
                sink's outcome.
        """
        if self.consumed is not None:
            self.consumed.labels(channel=channel, status=status).inc()
            self.duration.labels(channel=channel).observe(duration_seconds)
        sink = self.sink
        if sink is None or status == "duplicate":
            return
        try:
            sink.record(
                f"queue.{channel}",
                duration_seconds * 1000.0,
                outcome=outcome_for_exception(error).value,
            )
        except Exception:
            report_sink_failure(sink)

    def middleware(self) -> type[BaseMiddleware]:
        """Build the FastStream middleware that feeds these collectors.

        Returns:
            type[BaseMiddleware]: A ``faststream.BaseMiddleware`` subclass.

        Raises:
            ImportError: When the ``[queue]`` extra is not installed.
        """
        from tempest_workers.queue._broker_support import _require

        _require("faststream", "queue")
        from faststream import BaseMiddleware

        metrics = self

        class _MetricsMiddleware(BaseMiddleware):
            """Time each consume, count its outcome, and record its lag."""

            async def consume_scope(
                self,
                call_next: AsyncFuncAny,
                msg: StreamMessage[Any],
            ) -> Any:
                """Record lag, duration and outcome around the handler.

                Args:
                    call_next (AsyncFuncAny): The next middleware or the handler.
                    msg (StreamMessage[Any]): The message being consumed.

                Returns:
                    Any: Whatever the handler returned.

                Raises:
                    BaseException: Re-raised unchanged after counting.
                """
                channel = _message_channel(msg, self.context)
                if metrics.measure_lag:
                    headers = getattr(msg, "headers", None) or {}
                    sent = _label_epoch(headers.get(PUBLISHED_AT_HEADER))
                    if sent is not None:
                        metrics.record_lag(channel, lag_seconds=metrics.clock() - sent)
                note = _DeliveryNote()
                token = _DELIVERY_NOTE.set(note)
                started = time.perf_counter()
                status = "ok"
                error: BaseException | None = None
                try:
                    result = await call_next(msg)
                    if note.duplicate:
                        status = "duplicate"
                    return result
                except ConcurrentDeliveryError:
                    status = "duplicate"
                    raise
                except BaseException as exc:
                    cancelled = isinstance(exc, asyncio.CancelledError)
                    status = "cancelled" if cancelled else "error"
                    error = exc
                    raise
                finally:
                    _DELIVERY_NOTE.reset(token)
                    elapsed = time.perf_counter() - started
                    metrics.record_run(
                        channel,
                        status=status,
                        duration_seconds=max(0.0, elapsed - note.waited_seconds),
                        error=error,
                    )

        return _MetricsMiddleware


__all__: list[str] = [
    "DEAD_SUFFIX",
    "DEATH_HEADERS",
    "DEFAULT_MAX_ATTEMPTS",
    "DEFAULT_REPLAY_LIMIT",
    "DEFAULT_RETRY_DELAY_MS",
    "EXPIRED_REASON",
    "PUBLISHED_AT_HEADER",
    "RETRY_SUFFIX",
    "ConsumerRetryPolicy",
    "QueueMetrics",
    "RetryTopology",
    "delivery_attempt",
    "make_dead_letter_middleware",
    "replay_headers",
    "retry_queues",
]
