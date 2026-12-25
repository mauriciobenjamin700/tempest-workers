"""A label nobody can read costs the message nothing.

Labels arrive from whoever publishes to the broker. TaskIQ's receiver does not
acknowledge a message whose middleware raises, so one of these stayed pending
on RabbitMQ, and ten of them, the default prefetch, stopped the worker even
with a dead-letter sink registered.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from typing import Any

import pytest
from prometheus_client import CollectorRegistry
from taskiq import AckableMessage, AsyncBroker, BrokerMessage, TaskiqMessage
from taskiq.receiver import Receiver

from tempest_workers.tasks import (
    ENQUEUED_AT_LABEL,
    SCHEDULED_FOR_LABEL,
    DeadLetter,
    RetryPolicy,
    TaskMetrics,
    TaskQueue,
)
from tempest_workers.tasks.observability import _is_terminal_failure

UNREADABLE: list[Any] = ["abc", "", None, [], "9" * 5000, float("inf")]
"""Values ``int()`` refuses, each with an exception of its own."""


class _OneMessage(AsyncBroker):
    """A broker with one message to deliver."""

    def __init__(self) -> None:
        """Start with no message and nothing acknowledged."""
        super().__init__()
        self.data: bytes = b""
        self.acked: bool = False

    async def kick(self, message: BrokerMessage) -> None:
        """Keep ``message`` for :meth:`listen`.

        Args:
            message (BrokerMessage): The message a producer sent.
        """
        self.data = message.message

    async def listen(self) -> AsyncGenerator[bytes | AckableMessage, None]:
        """Yield the message, as an acknowledging broker does.

        Yields:
            bytes | AckableMessage: The message.
        """

        async def ack() -> None:
            self.acked = True

        yield AckableMessage(data=self.data, ack=ack)


async def _deliver(tq: TaskQueue, name: str, labels: dict[str, Any]) -> bool:
    """Deliver one call of ``name`` carrying ``labels`` to the receiver.

    Args:
        tq (TaskQueue): The worker, over a :class:`_OneMessage`.
        name (str): The task.
        labels (dict[str, Any]): What the message carries.

    Returns:
        bool: Whether the message was acknowledged.
    """
    broker = tq.broker
    assert isinstance(broker, _OneMessage)
    message = TaskiqMessage(
        task_id="id-1", task_name=name, labels=labels, args=[], kwargs={}
    )
    broker.data = broker.formatter.dumps(message).message
    receiver = Receiver(broker, run_startup=False)
    await asyncio.wait_for(receiver.listen(asyncio.Event()), timeout=5)
    return broker.acked


@pytest.mark.parametrize("label", [ENQUEUED_AT_LABEL, SCHEDULED_FOR_LABEL])
async def test_a_time_too_big_for_a_float_is_ignored(label: str) -> None:
    """``float(10**400)`` is an ``OverflowError``, and not a ``ValueError``."""
    tq = TaskQueue(_OneMessage())
    metrics = TaskMetrics(registry=CollectorRegistry(), measure_wait=True)
    tq.enable_metrics(metrics)
    runs: list[str] = []

    @tq.task(name="mail:send")
    async def send() -> None:
        runs.append("ran")

    assert await _deliver(tq, "mail:send", {label: 10**400}) is True
    assert runs == ["ran"]


@pytest.mark.parametrize("value", UNREADABLE)
async def test_a_dead_letter_with_an_unreadable_count_is_still_delivered(
    value: Any,
) -> None:
    tq = TaskQueue(_OneMessage())
    letters: list[DeadLetter] = []

    async def keep(letter: DeadLetter) -> None:
        letters.append(letter)

    tq.dead_letter(keep)

    @tq.task(name="mail:send")
    async def send() -> None:
        raise ConnectionError("smtp is down")

    assert await _deliver(tq, "mail:send", {"_retries": value}) is True
    assert [letter.retries for letter in letters] == [1]


@pytest.mark.parametrize("value", UNREADABLE)
def test_unreadable_counts_fall_back_to_the_defaults(value: Any) -> None:
    labels = {"retry_on_error": True, "_retries": value, "max_retries": value}
    assert _is_terminal_failure(labels, 1) is True
    assert _is_terminal_failure(labels, 2) is False


@pytest.mark.parametrize("value", UNREADABLE)
async def test_a_retried_task_with_an_unreadable_count_starts_counting_again(
    value: Any,
) -> None:
    """TaskIQ's own retry middleware reads the same labels with ``int()``."""
    broker = _OneMessage()
    tq = TaskQueue(broker)
    tq.enable_retries()

    @tq.task(name="mail:send", retry=RetryPolicy(max_retries=2))
    async def send() -> None:
        raise ConnectionError("smtp is down")

    unreadable = {"_retries": value, "max_retries": value}
    assert await _deliver(tq, "mail:send", unreadable) is True
    retried = broker.formatter.loads(message=broker.data).labels
    assert (int(retried["_retries"]), int(retried["max_retries"])) == (1, 2)
